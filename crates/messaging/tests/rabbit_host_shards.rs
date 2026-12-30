//! Hosted native-ack shard dispatch over a fixture-owned RabbitMQ broker.
#![cfg(feature = "rabbitmq-native-ack")]
#![allow(clippy::unwrap_used)]

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::grouping::{DispatchOptions, GroupId};
use raddle::sequencing::SlotSet;
use raddle::transport::TransportError;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, HostHandle};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageBus, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_rabbitmq::{Connection, NativeAckShards};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc};
use uuid::Uuid;

#[cfg(target_os = "linux")]
#[path = "rabbit_host_shards/process_loss.rs"]
mod process_loss;
#[path = "rabbit_host_shards/socket_loss.rs"]
mod socket_loss;

const WAIT: Duration = Duration::from_secs(35);
const TENANT: &str = "shard-fixture";

#[derive(Serialize, Deserialize)]
struct Work(u32);

impl WireMessage for Work {
    const NAME: &'static str = "fixture.rabbit-host-shard";
    const VERSION: u32 = 1;
}

#[derive(Debug)]
struct Entry {
    host: &'static str,
    destination: String,
    group: GroupId,
    number: u32,
    id: Uuid,
}

struct Probe {
    entered: mpsc::Sender<Entry>,
    first: Semaphore,
    handoff: Semaphore,
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated(TENANT, "fixture-broker", None).unwrap()
}

fn handler_host(
    node: &'static str,
    connection: &Connection,
    shards: &NativeAckShards,
    slots: &[usize],
    probe: &Arc<Probe>,
) -> Host {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    for slot in slots {
        let (queue, _) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 2,
            parallelism: 2,
        })
        .unwrap();
        let destination = &shards.queue_names()[*slot];
        builder.local(destination, queue).unwrap();
        let probe = Arc::clone(probe);
        // Record the endpoint bound to the consuming queue, independently of the sender.
        let queue_name = destination.clone();
        builder
            .handle(destination, move |Work(number), context| {
                let probe = Arc::clone(&probe);
                let destination = queue_name.clone();
                async move {
                    assert_eq!(context.origin().tenant(), TENANT);
                    assert_eq!(context.origin().source(), "fixture-broker");
                    let dispatch = context.envelope().dispatch().unwrap();
                    probe
                        .entered
                        .try_send(Entry {
                            host: node,
                            destination,
                            group: dispatch.group().unwrap().clone(),
                            number,
                            id: context.envelope().id(),
                        })
                        .unwrap();
                    if number == 1 {
                        probe.first.acquire().await.unwrap().forget();
                    }
                    if number == 2 {
                        probe.handoff.acquire().await.unwrap().forget();
                    }
                    Ok(())
                }
            })
            .unwrap();
    }
    let bus = builder.build();
    let mut host = Host::new(WAIT).unwrap();
    for slot in slots {
        let destination = &shards.queue_names()[*slot];
        bus.rabbit_shard(destination, origin(), shards.clone(), *slot, 2)
            .unwrap()
            .attach(&mut host, destination, connection.clone())
            .unwrap();
    }
    host
}

async fn next(entries: &mut mpsc::Receiver<Entry>) -> Entry {
    tokio::time::timeout(WAIT, entries.recv())
        .await
        .unwrap()
        .unwrap()
}

async fn publisher(base: &str, connection: &Connection) -> MessageBus {
    let shards = NativeAckShards::new(base, 2).unwrap();
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender
        .remote(
            base,
            shards
                .publisher(connection)
                .await
                .unwrap()
                .for_tenant(TENANT)
                .unwrap(),
        )
        .unwrap();
    sender.route::<Work>(base).unwrap();
    sender.build()
}

async fn send(bus: &MessageBus, number: u32, group: &GroupId) {
    tokio::time::timeout(
        WAIT,
        bus.send_with_options(
            &Work(number),
            origin(),
            DispatchOptions {
                group: Some(group.clone()),
                partition_key: None,
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
}

async fn broker_counts(container: &str, queue: &str, expected: [u32; 3]) {
    let queue = queue.to_owned();
    tokio::time::timeout(WAIT, async {
        let mut interval = tokio::time::interval(Duration::from_millis(500));
        loop {
            interval.tick().await;
            let container = container.to_owned();
            let observed = tokio::task::spawn_blocking(move || {
                let output = Command::new("docker")
                    .args([
                        "exec",
                        &container,
                        "rabbitmqctl",
                        "-q",
                        "list_queues",
                        "--timeout",
                        "8",
                        "name",
                        "messages_ready",
                        "messages_unacknowledged",
                        "consumers",
                    ])
                    .output()
                    .unwrap();
                assert!(output.status.success());
                String::from_utf8(output.stdout).unwrap()
            })
            .await
            .unwrap();
            if observed.lines().any(|line| {
                let mut fields = line.split_whitespace();
                fields.next() == Some(queue.as_str())
                    && fields
                        .map(|field| field.parse::<u32>().unwrap())
                        .eq(expected)
            }) {
                break;
            }
        }
    })
    .await
    .unwrap();
}

async fn join(
    handle: &HostHandle,
    task: tokio::task::JoinHandle<Result<(), raddle_host::HostError>>,
) {
    handle.shutdown();
    tokio::time::timeout(WAIT, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
#[ignore = "requires RADDLE_RABBITMQ_TEST_URI and the task-owned RADDLE_RABBITMQ_FIXTURE_ID"]
async fn registered_shard_handlers_exclude_one_group_and_drain_before_clean_handoff() {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let container = std::env::var("RADDLE_RABBITMQ_FIXTURE_ID").unwrap();
    let connection = Connection::connect(&uri).await.unwrap();
    let standby_connection = Connection::connect(&uri).await.unwrap();
    let publisher_connection = Connection::connect(&uri).await.unwrap();
    let peer_connection = Connection::connect(&uri).await.unwrap();
    let base = format!("host-shard-{}-", Uuid::new_v4().simple());
    let shards = NativeAckShards::new(&base, 2).unwrap();
    shards.declare(&connection).await.unwrap();
    let first_key = GroupId::new("first");
    let stub = Envelope::encode(&Work(0)).unwrap();
    let slot = shards.slot_for(TENANT, &first_key, &stub);
    let selected = &shards.queue_names()[slot];
    let alternate = &shards.queue_names()[1 - slot];
    let lanes = SlotSet::new(selected, 2).unwrap();
    let first_lane = lanes.slot(TENANT, Some(&first_key), stub.id());
    let mut keys = (0..256).map(|n| GroupId::new(format!("other-{n}")));
    let same_queue = keys
        .find(|key| {
            shards.slot_for(TENANT, key, &stub) == slot
                && lanes.slot(TENANT, Some(key), stub.id()) != first_lane
        })
        .unwrap();
    let other_queue = keys
        .find(|key| shards.slot_for(TENANT, key, &stub) != slot)
        .unwrap();

    let bus = publisher(&base, &publisher_connection).await;
    let peer = publisher(&base, &peer_connection).await;
    assert!(matches!(
        bus.send_with_options(
            &Work(0),
            TrustedOrigin::authenticated("other-tenant", "fixture-broker", None).unwrap(),
            DispatchOptions {
                group: Some(first_key.clone()),
                partition_key: None
            },
        )
        .await,
        Err(BusError::Transport(TransportError::Rejected))
    ));

    let (entered, mut entries) = mpsc::channel(12);
    let probe = Arc::new(Probe {
        entered,
        first: Semaphore::new(0),
        handoff: Semaphore::new(0),
    });
    let old = handler_host("old", &connection, &shards, &[slot, 1 - slot], &probe);
    let stop_old = old.handle();
    let mut old_task = tokio::spawn(old.run());
    send(&bus, 1, &first_key).await;
    let first = next(&mut entries).await;
    assert_eq!((first.host, first.number), ("old", 1));
    assert_eq!((&first.group, &first.destination), (&first_key, selected));
    broker_counts(&container, selected, [0, 1, 1]).await;

    broker_counts(&container, alternate, [0, 0, 1]).await;
    let successor = handler_host(
        "successor",
        &standby_connection,
        &shards,
        &[slot, 1 - slot],
        &probe,
    );
    let stop_successor = successor.handle();
    let successor_task = tokio::spawn(successor.run());
    broker_counts(&container, selected, [0, 1, 2]).await;
    broker_counts(&container, alternate, [0, 0, 2]).await;
    send(&peer, 2, &first_key).await;
    send(&bus, 3, &same_queue).await;
    send(&bus, 4, &other_queue).await;
    let a = next(&mut entries).await;
    let b = next(&mut entries).await;
    assert_eq!(a.host, "old");
    assert_eq!(b.host, "old");
    assert!(matches!((a.number, b.number), (3, 4) | (4, 3)));
    let (same, other) = if a.number == 3 { (a, b) } else { (b, a) };
    assert_eq!((&same.group, &same.destination), (&same_queue, selected));
    assert_eq!(
        (&other.group, &other.destination),
        (&other_queue, alternate)
    );
    assert!(entries.try_recv().is_err());
    broker_counts(&container, selected, [0, 2, 2]).await;
    println!(
        "same-group follower held unacked; independent lanes on the same and another shard ran"
    );

    probe.first.add_permits(1);
    let second = next(&mut entries).await;
    assert_eq!((second.host, second.number), ("old", 2));
    assert_eq!((&second.group, &second.destination), (&first_key, selected));
    assert_ne!(second.id, first.id);
    stop_old.shutdown();
    broker_counts(&container, selected, [0, 1, 2]).await;
    assert!(futures_util::poll!(&mut old_task).is_pending());
    assert!(entries.try_recv().is_err());
    probe.handoff.add_permits(1);
    join(&stop_old, old_task).await;

    broker_counts(&container, selected, [0, 0, 1]).await;
    broker_counts(&container, alternate, [0, 0, 1]).await;
    let mut ids = std::collections::HashSet::from([first.id, second.id, same.id, other.id]);
    assert_eq!(ids.len(), 4);
    for (sender, number, group, queue) in [
        (&bus, 5, &first_key, selected),
        (&peer, 6, &first_key, selected),
        (&peer, 7, &same_queue, selected),
        (&peer, 8, &other_queue, alternate),
    ] {
        send(sender, number, group).await;
        let resumed = next(&mut entries).await;
        assert_eq!((resumed.host, resumed.number), ("successor", number));
        assert_eq!((&resumed.group, &resumed.destination), (group, queue));
        assert!(ids.insert(resumed.id));
    }
    broker_counts(&container, selected, [0, 0, 1]).await;
    broker_counts(&container, alternate, [0, 0, 1]).await;
    println!(
        "both publishers preserved group destinations {selected} and {alternate} across handoff"
    );
    println!(
        "old owner kept custody through in-flight shutdown; successor handled fresh same-group work after drain"
    );
    join(&stop_successor, successor_task).await;
    assert!(entries.try_recv().is_err());
    connection.close().await.unwrap();
    standby_connection.close().await.unwrap();
    publisher_connection.close().await.unwrap();
    peer_connection.close().await.unwrap();
}
