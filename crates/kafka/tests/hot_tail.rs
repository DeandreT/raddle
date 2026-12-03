//! Ordinary registered listeners on a Kafka fixture with passive Fetch readiness.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::net::SocketAddrV4;
use std::path::PathBuf;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use raddle_host::{Host, HostError, HostHandle, RestartPolicy, ServiceFailure};
use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, Limits, Membership, Publisher,
    Receiver, Settlement, Topic, TopicSpec,
};
use raddle_messaging::{
    BusBuilder, LocalQueue, QueueError, QueueMode, QueueSettings, TrustedOrigin,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(35);

#[derive(Serialize, Deserialize)]
struct Input(u32);

impl WireMessage for Input {
    const NAME: &'static str = "fixtures.kafka-live-tail";
    const VERSION: u32 = 1;
}

type Original = (u32, Uuid, Vec<u8>);

fn config() -> ClientConfig {
    let address: SocketAddrV4 = std::env::var("RADDLE_KAFKA_TEST_BROKERS")
        .unwrap()
        .parse()
        .unwrap();
    assert!(address.ip().is_loopback());
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", address.to_string())
        .set("security.protocol", "plaintext");
    config
}

fn client(config: ClientConfig) -> ClientSettings {
    ClientSettings::try_new(
        config,
        Limits {
            deadline: Duration::from_secs(20),
            ..Limits::default()
        },
    )
    .unwrap()
}

async fn publish(publisher: &Publisher, value: u32) -> Original {
    let envelope = Envelope::encode(&Input(value))
        .unwrap()
        .with_header("source".into(), "fixture".into())
        .unwrap();
    let outcome = publisher
        .publish_keyed("input", &envelope, None)
        .await
        .unwrap();
    assert_eq!((outcome.partition, outcome.offset), (0, i64::from(value)));
    (value, envelope.id(), envelope.to_vec().unwrap())
}

async fn committed(topic: &Topic, group: &str) -> Offset {
    let mut config = config();
    config
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false");
    let topic = topic.clone();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = config.create().unwrap();
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition(topic.as_str(), 0);
        let offsets = consumer
            .committed_offsets(partitions, Duration::from_secs(8))
            .unwrap();
        let entry = offsets.find_partition(topic.as_str(), 0).unwrap();
        entry.error().unwrap();
        entry.offset()
    })
    .await
    .unwrap()
}

async fn wait_for_commit(topic: &Topic, group: &str, next: i64) -> Offset {
    timeout(WAIT, async {
        let mut probes = tokio::time::interval(Duration::from_millis(200));
        loop {
            probes.tick().await;
            let actual = committed(topic, group).await;
            if actual == Offset::Offset(next) {
                return actual;
            }
        }
    })
    .await
    .unwrap()
}

struct Node {
    handle: HostHandle,
    task: JoinHandle<Result<(), HostError>>,
    ready: mpsc::Receiver<(String, String)>,
    handled: mpsc::Receiver<Original>,
}

impl Node {
    fn start(name: &'static str, topic: &Topic, service: &str, durable_group: &str) -> Self {
        let trace =
            PathBuf::from(std::env::var_os("RADDLE_KAFKA_TEST_TAIL_TRACE").unwrap()).join(name);
        let mut config = config();
        config.set("client.id", name).set("group.id", durable_group);
        let (ready_tx, ready) = mpsc::channel(1);
        let (handled_tx, handled) = mpsc::channel(8);
        let (queue, _runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 1,
            parallelism: 1,
        })
        .unwrap();
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("listener", queue).unwrap();
        bus.handle::<Input, _, _>("listener", move |input, context| {
            let handled_tx = handled_tx.clone();
            async move {
                let envelope = context.envelope();
                let bytes = envelope.to_vec().map_err(|_| QueueError::Handler)?;
                handled_tx
                    .try_send((input.0, envelope.id(), bytes))
                    .map_err(|_| QueueError::Handler)
            }
        })
        .unwrap();
        let endpoint = bus
            .build()
            .receiving_endpoint(
                "listener",
                TrustedOrigin::authenticated("fixture-tenant", "listener", None).unwrap(),
            )
            .unwrap();
        let topic = topic.clone();
        let service = service.to_owned();
        let mut host = Host::new(Duration::from_secs(28)).unwrap();
        host.service(name, RestartPolicy::NEVER, move |mut context| {
            let client = client(config.clone());
            let trace = trace.clone();
            let subscription =
                ConsumerSettings::tail_from_latest(&service, topic.clone(), Membership::Classic)
                    .unwrap();
            let group = subscription
                .native_config(&client)
                .unwrap()
                .get("group.id")
                .unwrap()
                .to_owned();
            let endpoint = endpoint.clone();
            let ready_tx = ready_tx.clone();
            async move {
                let mut receiver = Receiver::connect(client, subscription)
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                let mut ready = false;
                loop {
                    let received = tokio::select! {
                        biased;
                        () = context.cancelled() => break,
                        received = receiver.receive() => received.map_err(|_| ServiceFailure::Permanent)?,
                    };
                    // The first actual Fetch proves startup assigned this topic and
                    // chose a concrete offset. Subscribe or group join alone is
                    // too early: a later latest-offset lookup could skip a write.
                    if !ready && let Ok(fetch) = std::fs::read_to_string(&trace) {
                        context.set_ready(true);
                        ready_tx.try_send((group.clone(), fetch)).unwrap();
                        ready = true;
                    }
                    if let Some(record) = received {
                        record.validate().unwrap();
                        let envelope = Envelope::from_slice(
                            record.message().payload().unwrap(),
                            EnvelopeLimits::default(),
                        )
                        .unwrap();
                        endpoint.dispatch(envelope).await.unwrap();
                        assert_eq!(receiver.complete(&record).await.unwrap(), Settlement::Stored);
                    }
                }
                receiver.shutdown().await.map_err(|_| ServiceFailure::Permanent)
            }
        })
        .unwrap();
        let handle = host.handle();
        let task = tokio::spawn(host.run());
        Self {
            handle,
            task,
            ready,
            handled,
        }
    }

    async fn start_offset(&mut self, expected: i64) -> String {
        let (group, fetch) = timeout(WAIT, self.ready.recv()).await.unwrap().unwrap();
        assert!(self.handle.snapshot().ready);
        let mut fields = fetch.split_whitespace();
        assert_eq!(fields.next(), Some("0"));
        assert_eq!(fields.next().unwrap().parse::<i64>().unwrap(), expected);
        println!(
            "group={group} first_fetch_partition_offset_version={}",
            fetch.trim()
        );
        group
    }

    async fn expect(&mut self, original: &Original) {
        let actual = timeout(WAIT, self.handled.recv()).await.unwrap().unwrap();
        assert_eq!(&actual, original);
    }

    async fn stop(mut self) {
        self.handle.shutdown();
        self.task.await.unwrap().unwrap();
        assert!(self.handled.try_recv().is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires owned Kafka 4.1.2 and passive readiness via RADDLE_KAFKA_TEST_TAIL_TRACE"]
async fn registered_live_tail_broadcasts_only_after_each_listeners_start() {
    let topic = Topic::try_new(format!("raddle-tail-{}", Uuid::new_v4())).unwrap();
    let service = format!("raddle-tail-{}", Uuid::new_v4());
    let durable_group = format!("{service}-durable");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&client(config())).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(
        client(config()),
        BTreeMap::from([("input".into(), topic.clone())]),
    )
    .await
    .unwrap();
    publish(&publisher, 0).await;
    publish(&publisher, 1).await;

    let durable = ConsumerSettings::try_new(
        &durable_group,
        vec![topic.clone()],
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap()
    .from_beginning();
    let mut receiver = Receiver::connect(client(config()), durable).await.unwrap();
    let first = timeout(WAIT, async {
        loop {
            if let Some(record) = receiver.receive().await.unwrap() {
                break record;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(first.message().offset(), 0);
    assert_eq!(
        receiver.complete(&first).await.unwrap(),
        Settlement::Committed
    );
    receiver.shutdown().await.unwrap();
    let durable_before = committed(&topic, &durable_group).await;
    assert_eq!(durable_before, Offset::Offset(1));

    let mut a = Node::start("raddle-tail-a", &topic, &service, &durable_group);
    let mut b = Node::start("raddle-tail-b", &topic, &service, &durable_group);
    let (group_a, group_b) = tokio::join!(a.start_offset(2), b.start_offset(2));
    assert_ne!(group_a, group_b);
    for value in [2, 3] {
        let original = publish(&publisher, value).await;
        tokio::join!(a.expect(&original), b.expect(&original));
    }
    // No explicit tail flush: query Kafka while both listeners are still live.
    let (a_commit, b_commit) = tokio::join!(
        wait_for_commit(&topic, &group_a, 4),
        wait_for_commit(&topic, &group_b, 4)
    );
    a.stop().await;

    let mut later = Node::start("raddle-tail-later", &topic, &service, &durable_group);
    let later_group = later.start_offset(4).await;
    assert_ne!(later_group, group_a);
    assert_ne!(later_group, group_b);
    let original = publish(&publisher, 4).await;
    tokio::join!(b.expect(&original), later.expect(&original));
    let (b_final, later_commit) = tokio::join!(
        wait_for_commit(&topic, &group_b, 5),
        wait_for_commit(&topic, &later_group, 5)
    );
    tokio::join!(b.stop(), later.stop());
    let durable_after = committed(&topic, &durable_group).await;
    assert_eq!(durable_before, durable_after);
    println!(
        "backlog=[0,1] both_dispatched=[2,3] surviving_and_later=[4] auto_commits_while_live=({a_commit:?},{b_commit:?},{b_final:?},{later_commit:?}) durable_before={durable_before:?} after={durable_after:?}",
    );

    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
