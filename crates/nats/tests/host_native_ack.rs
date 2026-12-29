//! Database-free Host lanes, confirmed renewals, and native source settlement.
#![cfg(feature = "host-native-ack")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::{self, consumer::Info};
use raddle::grouping::{Dispatch, GroupId};
use raddle::sequencing::SlotSet;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy};
use raddle_nats::{
    Bounds, ConsumerConfig, Core, Error, JetStream, NativeAckSettings, NativeDisposition,
    NativeMessage, Provision, PublishOptions, Route, Source, StorageType, StreamConfig,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{Instant, sleep, timeout};
use uuid::Uuid;

#[path = "host_native_ack/dead_letter_warning.rs"]
mod dead_letter_warning;
#[path = "host_native_ack/socket_loss.rs"]
mod socket_loss;

const WAIT: Duration = Duration::from_secs(12);
const ACK_WAIT: Duration = Duration::from_millis(900);
const CONSUMER: &str = "native";

struct Running(mpsc::Sender<()>);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.try_send(());
    }
}

#[derive(Deserialize, Serialize)]
struct Order(u8);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.nats-host-native-ack";
    const VERSION: u32 = 1;
}

fn source() -> Source {
    Source {
        client: "fixture".into(),
        tenant: "configured-tenant".into(),
        endpoint: "orders".into(),
    }
}

struct Fixture {
    core: Core,
    jet: JetStream,
    observer: jetstream::Context,
    stream: String,
    subject: String,
}

impl Fixture {
    async fn new() -> Self {
        let url = std::env::var("RADDLE_NATS_URL").unwrap();
        assert!(url.starts_with("nats://127.0.0.1:"));
        let stream = format!("t{}", Uuid::new_v4().simple());
        let subject = format!("{stream}.orders");
        let core = Core::connect(
            &url,
            raddle_nats::ConnectOptions::new(),
            vec![
                Route {
                    alias: "orders".into(),
                    subject: subject.clone(),
                },
                Route {
                    alias: "unbound-dlq".into(),
                    subject: format!("{stream}-outside.dead"),
                },
            ],
            Bounds {
                operation_timeout: Duration::from_millis(350),
                prefetch: 8,
                ..Bounds::default()
            },
        )
        .await
        .unwrap();
        let jet = JetStream::new(core.clone(), None).unwrap();
        jet.provision_stream(
            StreamConfig {
                name: stream.clone(),
                subjects: vec![subject.clone()],
                storage: StorageType::File,
                ..StreamConfig::default()
            },
            Provision::Create,
        )
        .await
        .unwrap();
        let observer = jetstream::new(async_nats::connect(&url).await.unwrap());
        Self {
            core,
            jet,
            observer,
            stream,
            subject,
        }
    }

    fn settings(&self, ceiling: Duration) -> NativeAckSettings {
        NativeAckSettings {
            stream: self.stream.clone(),
            consumer: ConsumerConfig {
                durable_name: Some(CONSUMER.into()),
                filter_subject: self.subject.clone(),
                ack_wait: ACK_WAIT,
                ..ConsumerConfig::default()
            },
            provision: Provision::Create,
            source: source(),
            lanes: 2,
            max_extension: ceiling,
            dead_letter: None,
        }
    }

    async fn publish(&self, number: u8, group: &GroupId) -> (Uuid, u64) {
        let envelope = Envelope::encode(&Order(number))
            .unwrap()
            .with_header("tenant-id".into(), "foreign-tenant".into())
            .unwrap()
            .with_dispatch(Dispatch::resolved(Some(group.clone()), None))
            .unwrap();
        let receipt = self
            .jet
            .send("orders", &envelope, PublishOptions::default())
            .await
            .unwrap();
        (envelope.id(), receipt.sequence)
    }

    async fn wait_info(&self, matches: impl Fn(&Info) -> bool) -> Info {
        timeout(WAIT, async {
            loop {
                let found = self
                    .observer
                    .get_consumer_from_stream::<ConsumerConfig, _, _>(CONSUMER, &self.stream)
                    .await;
                if let Ok(mut consumer) = found {
                    let info = consumer.info().await.unwrap();
                    if matches(info) {
                        return info.clone();
                    }
                }
                sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
#[ignore = "requires a disposable real NATS JetStream fixture"]
async fn suppressed_host_does_not_create_native_ack_consumer() {
    let fixture = Fixture::new().await;
    let (original, sequence) = fixture.publish(1, &GroupId::new("startup")).await;
    let (deliver, mut delivered) = mpsc::channel(1);
    let handler = move |input: NativeMessage| {
        let deliver = deliver.clone();
        async move {
            deliver
                .send((input.envelope.id(), input.position.sequence))
                .await
                .unwrap();
            NativeDisposition::Complete
        }
    };
    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    fixture
        .jet
        .native_ack(fixture.settings(Duration::from_secs(9)))
        .unwrap()
        .attach(&mut host, "jetstream", handler.clone())
        .unwrap();
    let (ready, mut local) = mpsc::channel(1);
    host.service("local", RestartPolicy::NEVER, move |mut context| {
        let ready = ready.clone();
        async move {
            context.set_ready(true);
            ready.send(()).await.unwrap();
            context.cancelled().await;
            Ok(())
        }
    })
    .unwrap();
    host.suppress_external_startup();
    let task = tokio::spawn(host.run());
    assert_eq!(timeout(WAIT, local.recv()).await.unwrap(), Some(()));
    let snapshot = handle.snapshot();
    assert!(snapshot.ready);
    assert_eq!(snapshot.services.len(), 1);
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();

    let mut stream = fixture.observer.get_stream(&fixture.stream).await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.consumer_count, 0);
    assert!(matches!(
        delivered.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    fixture
        .jet
        .native_ack(fixture.settings(Duration::from_secs(9)))
        .unwrap()
        .attach(&mut host, "jetstream", handler)
        .unwrap();
    let task = tokio::spawn(host.run());
    assert_eq!(
        timeout(WAIT, delivered.recv()).await.unwrap(),
        Some((original, sequence))
    );
    fixture
        .wait_info(|info| info.ack_floor.stream_sequence == sequence && info.num_ack_pending == 0)
        .await;
    assert_eq!(stream.info().await.unwrap().state.consumer_count, 1);
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    fixture.core.close().await.unwrap();
    println!(
        "suppression kept local readiness and created no pull consumer; normal startup on the same connection settled the original"
    );
}

fn groups() -> (GroupId, GroupId) {
    let slots = SlotSet::new(&source().endpoint, 2).unwrap();
    let left = GroupId::new("customer-a");
    let id = Uuid::nil();
    let right = (0..32)
        .map(|index| GroupId::new(format!("customer-{index}")))
        .find(|group| {
            slots.slot(&source().tenant, Some(group), id)
                != slots.slot(&source().tenant, Some(&left), id)
        })
        .unwrap();
    (left, right)
}

#[tokio::test]
#[ignore = "requires a disposable real NATS JetStream fixture"]
async fn hosted_native_ack_renews_queued_and_running_groups_and_drains() {
    let fixture = Fixture::new().await;
    let (group, separate) = groups();
    let mut under = fixture.settings(Duration::from_secs(9));
    under.consumer.max_ack_pending = 1;
    assert!(matches!(
        fixture.jet.native_ack(under),
        Err(Error::Invalid(_))
    ));
    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    let (send, mut entered) = mpsc::channel(8);
    let gate = Arc::new(Semaphore::new(0));
    fixture
        .jet
        .native_ack(fixture.settings(Duration::from_secs(9)))
        .unwrap()
        .attach(&mut host, "jetstream-native", {
            let gate = Arc::clone(&gate);
            move |input| {
                let send = send.clone();
                let gate = Arc::clone(&gate);
                async move {
                    assert_eq!(input.source, source());
                    let number = input.envelope.decode::<Order>().unwrap().0;
                    send.send((
                        number,
                        input.envelope.id(),
                        input.position.sequence,
                        input.position.attempt,
                    ))
                    .await
                    .unwrap();
                    if number == 1 {
                        gate.acquire_owned().await.unwrap().forget();
                    }
                    NativeDisposition::Complete
                }
            }
        })
        .unwrap();
    let task = tokio::spawn(host.run());
    let limits = fixture
        .wait_info(|info| info.config.max_ack_pending == 4)
        .await;
    assert_eq!(limits.config.ack_wait, ACK_WAIT);
    let (first, seq1) = fixture.publish(1, &group).await;
    assert_eq!(
        timeout(WAIT, entered.recv()).await.unwrap(),
        Some((1, first, seq1, 1))
    );
    let (follower, seq2) = fixture.publish(2, &group).await;
    let (neighbor, seq3) = fixture.publish(3, &separate).await;
    assert_eq!(
        timeout(WAIT, entered.recv()).await.unwrap(),
        Some((3, neighbor, seq3, 1))
    );
    let stats = fixture
        .wait_info(|info| info.num_ack_pending == 2 && info.delivered.stream_sequence == seq3)
        .await;
    assert_eq!(stats.num_redelivered, 0);
    assert!(
        timeout(ACK_WAIT * 2 + Duration::from_millis(80), entered.recv())
            .await
            .is_err()
    );
    let stats = fixture.wait_info(|info| info.num_ack_pending == 2).await;
    assert_eq!(stats.num_redelivered, 0);
    assert_eq!(stats.delivered.stream_sequence, seq3);

    handle.shutdown();
    gate.add_permits(1);
    assert_eq!(
        timeout(WAIT, entered.recv()).await.unwrap(),
        Some((2, follower, seq2, 1))
    );
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    let settled = fixture.wait_info(|info| info.num_ack_pending == 0).await;
    assert_eq!(settled.ack_floor.stream_sequence, seq3);
    assert_eq!(settled.num_redelivered, 0);
    fixture.core.close().await.unwrap();
    println!(
        "JetStream held two same-lane originals beyond two AckWait windows without redelivery, independently committed a second lane and drained both originals on ordinary Host stop"
    );
}

#[tokio::test]
#[ignore = "requires a disposable real NATS JetStream fixture"]
async fn hosted_native_ack_lost_consumer_does_not_start_a_queued_original() {
    let fixture = Fixture::new().await;
    let (group, _) = groups();
    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    let (send, mut entered) = mpsc::channel(4);
    let (finished, mut stopped) = mpsc::channel(1);
    fixture
        .jet
        .native_ack(fixture.settings(Duration::from_secs(3)))
        .unwrap()
        .attach(&mut host, "jetstream-native", move |input| {
            let send = send.clone();
            let finished = finished.clone();
            async move {
                let value = input.envelope.decode::<Order>().unwrap().0;
                send.send((value, input.envelope.id())).await.unwrap();
                if value == 1 {
                    let _running = Running(finished);
                    std::future::pending::<()>().await;
                }
                NativeDisposition::Complete
            }
        })
        .unwrap();
    let task = tokio::spawn(host.run());
    fixture.wait_info(|_| true).await;
    let (first, _) = fixture.publish(1, &group).await;
    assert_eq!(
        timeout(WAIT, entered.recv()).await.unwrap(),
        Some((1, first))
    );
    let (second, _) = fixture.publish(2, &group).await;
    fixture.wait_info(|info| info.num_ack_pending == 2).await;
    assert!(
        fixture
            .observer
            .delete_consumer_from_stream(CONSUMER, &fixture.stream)
            .await
            .unwrap()
            .success
    );
    assert_eq!(timeout(WAIT, stopped.recv()).await.unwrap(), Some(()));
    let observed = timeout(ACK_WAIT + Duration::from_millis(80), entered.recv()).await;
    assert!(
        !matches!(observed, Ok(Some(_))),
        "queued handler started after consumer loss"
    );
    handle.shutdown();
    let _ = timeout(WAIT, task).await.unwrap().unwrap();
    assert_eq!(
        entered.recv().await,
        None,
        "queued handler started after consumer loss"
    );
    assert!(!handle.snapshot().ready);

    let mut replacement = fixture
        .jet
        .receiver(
            &fixture.stream,
            ConsumerConfig {
                max_ack_pending: 4,
                ..fixture.settings(Duration::from_secs(3)).consumer
            },
            Provision::Create,
            source(),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
    for id in [first, second] {
        let mut found = replacement
            .receive(1, Duration::from_secs(2))
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(found.decode().unwrap().id(), id);
        found.complete().await.unwrap();
    }
    fixture.core.close().await.unwrap();
    println!(
        "terminated native consumer: queued original never entered application code; explicit same-name replacement read the two exact retained originals"
    );
}

#[tokio::test]
#[ignore = "requires a disposable real NATS JetStream fixture"]
async fn hosted_native_ack_returns_a_failed_copy_to_the_source_before_terminating() {
    let fixture = Fixture::new().await;
    let (group, _) = groups();
    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    let mut settings = fixture.settings(Duration::from_secs(9));
    settings.dead_letter = Some("unbound-dlq".into());
    let (send, mut entered) = mpsc::channel(4);
    fixture
        .jet
        .native_ack(settings)
        .unwrap()
        .attach(&mut host, "jetstream-native", move |input| {
            let send = send.clone();
            async move {
                send.send((input.envelope.id(), input.position, Instant::now()))
                    .await
                    .unwrap();
                NativeDisposition::DeadLetter
            }
        })
        .unwrap();
    let task = tokio::spawn(host.run());
    fixture.wait_info(|_| true).await;
    let (id, sequence) = fixture.publish(1, &group).await;
    let (first, position, failed_at) = timeout(WAIT, entered.recv()).await.unwrap().unwrap();
    assert_eq!(
        (first, position.sequence, position.attempt),
        (id, sequence, 1)
    );

    // A server-side NAK delays retry past the original AckWait. Keeping the
    // route unbound until then prevents the first attempt from writing a copy.
    assert!(timeout(ACK_WAIT * 2, entered.recv()).await.is_err());
    let pending = fixture.wait_info(|info| info.num_ack_pending == 1).await;
    assert_eq!(pending.ack_floor.stream_sequence, 0);
    let dlq = format!("{}-outside", fixture.stream);
    assert!(fixture.observer.get_stream(&dlq).await.is_err());
    fixture
        .jet
        .provision_stream(
            StreamConfig {
                name: dlq.clone(),
                subjects: vec![format!("{dlq}.dead")],
                storage: StorageType::File,
                ..StreamConfig::default()
            },
            Provision::Create,
        )
        .await
        .unwrap();
    let (retried, position, arrived) = timeout(WAIT, entered.recv()).await.unwrap().unwrap();
    assert_eq!(
        (retried, position.sequence, position.attempt),
        (id, sequence, 2)
    );
    assert!(arrived - failed_at >= Duration::from_millis(4900));
    fixture
        .wait_info(|info| info.num_ack_pending == 0 && info.ack_floor.stream_sequence == sequence)
        .await;
    let mut stream = fixture.observer.get_stream(&dlq).await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, 1);
    let copied = stream.get_raw_message(1).await.unwrap();
    let copy = Envelope::from_slice(&copied.payload, Bounds::default().envelope).unwrap();
    assert_eq!(copy.id(), id);
    assert_eq!(copy.decode::<Order>().unwrap().0, 1);
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    fixture.core.close().await.unwrap();
    println!(
        "unbound dead-letter publish kept the original pending; native delayed redelivery preserved the exact ID and sequence, and the repaired destination received one copy before source termination"
    );
}

#[tokio::test]
#[ignore = "requires a disposable real NATS JetStream fixture"]
async fn hosted_native_ack_stops_renewing_at_the_ceiling() {
    let fixture = Fixture::new().await;
    let (group, _) = groups();
    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    let (send, mut entered) = mpsc::channel(4);
    let (finished, mut stopped) = mpsc::channel(1);
    fixture
        .jet
        .native_ack(fixture.settings(Duration::from_secs(2)))
        .unwrap()
        .attach(&mut host, "jetstream-native", move |input| {
            let send = send.clone();
            let finished = finished.clone();
            async move {
                let attempt = input.position.attempt;
                send.send((input.envelope.id(), input.position, Instant::now()))
                    .await
                    .unwrap();
                if attempt == 1 {
                    let _running = Running(finished);
                    std::future::pending::<()>().await;
                }
                NativeDisposition::DeadLetter
            }
        })
        .unwrap();
    let task = tokio::spawn(host.run());
    fixture.wait_info(|_| true).await;
    let (id, sequence) = fixture.publish(1, &group).await;
    let (first, position, started) = timeout(WAIT, entered.recv()).await.unwrap().unwrap();
    assert_eq!(
        (first, position.sequence, position.attempt),
        (id, sequence, 1)
    );
    assert_eq!(timeout(WAIT, stopped.recv()).await.unwrap(), Some(()));
    let (retried, position, arrived) = timeout(WAIT, entered.recv()).await.unwrap().unwrap();
    assert_eq!(
        (retried, position.sequence, position.attempt),
        (id, sequence, 2)
    );
    assert!(arrived - started >= ACK_WAIT * 2);
    fixture
        .wait_info(|info| info.num_ack_pending == 0 && info.ack_floor.stream_sequence == sequence)
        .await;
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    fixture.core.close().await.unwrap();
    println!(
        "extension ceiling ended the unfinished first attempt and allowed native redelivery of the exact original; the explicit no-route dead-letter disposition terminated the second attempt"
    );
}
