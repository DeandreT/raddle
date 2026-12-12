//! Host NativeAck against an owned Redis Streams broker, with opt-in durable fallback coverage.
#![cfg(feature = "host-native-ack")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use raddle::grouping::{Dispatch, GroupId};
use raddle::sequencing::SlotSet;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy};
use raddle_redis::{
    Broker, Config, GroupStart, NativeAckSettings, NativeDisposition, Ownership, Receiver, Route,
    Source,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

#[path = "host_native_ack/inbox.rs"]
mod inbox;
#[path = "host_native_ack/socket_loss.rs"]
mod socket_loss;

const WAIT: Duration = Duration::from_secs(12);
const RECLAIM: Duration = Duration::from_millis(1800);
const TENANT: &str = "configured-tenant";
const STREAM: &str = "orders";
const GROUP: &str = "processors";
const PREFETCH: u16 = 4;

#[derive(Deserialize, Serialize)]
struct Order(u8);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.redis-host-native-ack";
    const VERSION: u32 = 1;
}

fn binding() -> Source {
    Source {
        client: "fixture".into(),
        tenant: TENANT.into(),
        endpoint: STREAM.into(),
    }
}

fn settings() -> NativeAckSettings {
    NativeAckSettings {
        stream: STREAM.into(),
        consumer_group: GROUP.into(),
        source: binding(),
        ownership: Ownership::External,
        start: GroupStart::Beginning,
        lanes: 2,
        reclaim_after: RECLAIM,
    }
}

async fn fixture() -> (Broker, Broker, Receiver) {
    let url = std::env::var("RADDLE_REDIS_TEST_URL").unwrap();
    assert!(url.starts_with("redis://127.0.0.1:"));
    let stream = format!("raddle-redis-native-ack-{}", Uuid::new_v4().simple());
    let config = Config {
        timeout: Duration::from_millis(500),
        prefetch: PREFETCH,
        ..Default::default()
    };
    let routes = vec![Route {
        alias: STREAM.into(),
        stream,
    }];
    let publishing = Broker::connect(&url, config.clone(), routes.clone())
        .await
        .unwrap();
    let listening = Broker::connect(&url, config, routes).await.unwrap();
    let observer = publishing
        .receiver(
            STREAM,
            GROUP,
            binding(),
            Ownership::Owned,
            GroupStart::Beginning,
        )
        .await
        .unwrap();
    (publishing, listening, observer)
}

fn envelope(number: u8, key: GroupId) -> Envelope {
    Envelope::encode(&Order(number))
        .unwrap()
        .with_header("tenant-id".into(), "spoofed".into())
        .unwrap()
        .with_dispatch(Dispatch::resolved(Some(key), None))
        .unwrap()
}

#[tokio::test]
#[ignore = "requires a disposable local Redis Streams broker"]
async fn suppressed_host_does_not_create_native_ack_group() {
    let url = std::env::var("RADDLE_REDIS_TEST_URL").unwrap();
    assert!(url.starts_with("redis://127.0.0.1:"));
    let stream = format!("raddle-suppressed-native-ack-{}", Uuid::new_v4().simple());
    let broker = Broker::connect(
        &url,
        Config {
            timeout: Duration::from_millis(500),
            prefetch: PREFETCH,
            ..Config::default()
        },
        vec![Route {
            alias: STREAM.into(),
            stream: stream.clone(),
        }],
    )
    .await
    .unwrap();
    let seed = broker
        .send(STREAM, &envelope(1, GroupId::new("control")))
        .await
        .unwrap()
        .id;
    let mut observer = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let mut groups = redis::cmd("XINFO");
    groups.arg("GROUPS").arg(&stream);
    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    let (entered, mut messages) = mpsc::channel(1);
    let attach = |host: &mut Host| {
        let mut settings = settings();
        settings.ownership = Ownership::Owned;
        let entered = entered.clone();
        broker
            .native_ack(settings)
            .unwrap()
            .attach(host, "redis", move |message| {
                let entered = entered.clone();
                async move {
                    entered.send(message.entry_id).await.unwrap();
                    NativeDisposition::Complete
                }
            })
            .unwrap();
    };
    attach(&mut host);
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
    assert!(messages.try_recv().is_err());
    assert!(
        groups
            .query_async::<Vec<redis::Value>>(&mut observer)
            .await
            .unwrap()
            .is_empty()
    );

    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    attach(&mut host);
    let task = tokio::spawn(host.run());
    assert_eq!(timeout(WAIT, messages.recv()).await.unwrap(), Some(seed));
    assert_eq!(
        groups
            .query_async::<Vec<redis::Value>>(&mut observer)
            .await
            .unwrap()
            .len(),
        1
    );
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
}

async fn wait_pending(receiver: &Receiver, expected: &[String]) {
    timeout(WAIT, async {
        loop {
            let pending = receiver.pending(usize::from(PREFETCH)).await.unwrap();
            let ids: Vec<_> = pending.into_iter().map(|entry| entry.id).collect();
            if ids == expected {
                break;
            }
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable local Redis Streams broker"]
async fn hosted_group_lanes_renew_queued_and_active_entries_and_join_on_stop() {
    let (publisher, listener, mut observer) = fixture().await;
    let mut host = Host::new(WAIT).unwrap();
    let (entered, mut entries) = mpsc::channel(4);
    let head_gate = Arc::new(Semaphore::new(0));
    let follower_gate = Arc::new(Semaphore::new(0));
    let head = Arc::clone(&head_gate);
    let follower = Arc::clone(&follower_gate);
    listener
        .native_ack(settings())
        .unwrap()
        .attach(&mut host, "orders-native-ack", move |message| {
            let entered = entered.clone();
            let head = Arc::clone(&head);
            let follower = Arc::clone(&follower);
            async move {
                assert_eq!(message.source, binding());
                assert_eq!(message.attempt, 1);
                let Order(number) = message.envelope.decode().unwrap();
                entered.try_send((number, message.entry_id)).unwrap();
                match number {
                    1 => head.acquire().await.unwrap().forget(),
                    2 => follower.acquire().await.unwrap().forget(),
                    _ => {}
                }
                NativeDisposition::Complete
            }
        })
        .unwrap();
    let stop = host.handle();
    let mut task = tokio::spawn(host.run());

    let key = GroupId::new("same");
    let first = envelope(1, key.clone());
    let slots = SlotSet::new(STREAM, 2).unwrap();
    let target = slots.slot(TENANT, Some(&key), first.id());
    let distinct = (0..128)
        .map(|i| GroupId::new(format!("other-{i}")))
        .find(|group| slots.slot(TENANT, Some(group), first.id()) != target)
        .unwrap();
    let first = publisher.send(STREAM, &first).await.unwrap().id;
    assert_eq!(
        timeout(WAIT, entries.recv()).await.unwrap().unwrap(),
        (1, first.clone())
    );
    let second = publisher.send(STREAM, &envelope(2, key)).await.unwrap().id;
    let other = publisher
        .send(STREAM, &envelope(3, distinct))
        .await
        .unwrap()
        .id;
    assert_eq!(
        timeout(WAIT, entries.recv()).await.unwrap().unwrap(),
        (3, other)
    );
    wait_pending(&observer, &[first.clone(), second.clone()]).await;

    // Longer than minIdle: neither the running entry nor the queued follower
    // can be taken by an independent XAUTOCLAIM consumer.
    sleep(RECLAIM + Duration::from_millis(200)).await;
    assert!(
        observer
            .receive(4, Duration::from_millis(150), RECLAIM)
            .await
            .unwrap()
            .is_empty()
    );
    let pending = observer.pending(usize::from(PREFETCH)).await.unwrap();
    assert_eq!(pending.len(), 2);
    assert!(
        pending
            .iter()
            .all(|p| p.deliveries == 1 && p.idle_ms < 1800)
    );
    assert!(entries.try_recv().is_err());

    stop.shutdown();
    assert!(
        timeout(Duration::from_millis(200), &mut task)
            .await
            .is_err()
    );
    head_gate.add_permits(1);
    assert_eq!(
        timeout(WAIT, entries.recv()).await.unwrap().unwrap(),
        (2, second.clone())
    );
    wait_pending(&observer, &[second]).await;
    assert!(!task.is_finished());
    follower_gate.add_permits(1);
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    wait_pending(&observer, &[]).await;
    println!(
        "running and queued originals stayed pending beyond minIdle while an independent group completed; shutdown joined both before the final PEL cleared"
    );
}

#[tokio::test]
#[ignore = "requires a disposable local Redis Streams broker"]
async fn hosted_stale_handler_cannot_acknowledge_an_original_claimed_by_another_consumer() {
    let (publisher, listener, mut observer) = fixture().await;
    let mut host = Host::new(WAIT).unwrap();
    let (entered, mut entries) = mpsc::channel(1);
    let gate = Arc::new(Semaphore::new(0));
    let handler_gate = Arc::clone(&gate);
    listener
        .native_ack(settings())
        .unwrap()
        .attach(&mut host, "orders-native-ack", move |message| {
            let entered = entered.clone();
            let gate = Arc::clone(&handler_gate);
            async move {
                entered.try_send(message.entry_id).unwrap();
                gate.acquire().await.unwrap().forget();
                NativeDisposition::Complete
            }
        })
        .unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let original = publisher
        .send(STREAM, &envelope(1, GroupId::new("same")))
        .await
        .unwrap()
        .id;
    assert_eq!(
        timeout(WAIT, entries.recv()).await.unwrap().unwrap(),
        original
    );

    // Deliberately use a conflicting lower idle policy to force reclamation
    // while the original handler is still awaiting its completion gate.
    sleep(Duration::from_millis(30)).await;
    let mut reclaimed = observer
        .receive(1, Duration::from_millis(300), Duration::from_millis(1))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(reclaimed.id(), original);
    assert_eq!(reclaimed.attempt(), 2);
    stop.shutdown();
    gate.add_permits(1);
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    let pending = observer.pending(usize::from(PREFETCH)).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, original);
    assert_eq!(pending[0].owner, observer.consumer_id());
    assert_eq!(pending[0].deliveries, 2);
    reclaimed.complete().await.unwrap();
    wait_pending(&observer, &[]).await;
    println!(
        "a conflicting short-idle claim took the exact original; the former hosted handler returned without settling its new owner's generation"
    );
}

#[tokio::test]
#[ignore = "requires a disposable local Redis Streams broker"]
async fn hosted_queued_entry_loses_fence_without_invocation_or_republish() {
    let (publisher, listener, observer) = fixture().await;
    let mut host = Host::new(WAIT).unwrap();
    let (entered, mut entries) = mpsc::channel(2);
    let head_gate = Arc::new(Semaphore::new(0));
    listener
        .native_ack(settings())
        .unwrap()
        .attach(&mut host, "orders-native-ack", {
            let head_gate = head_gate.clone();
            move |message| {
                let entered = entered.clone();
                let head_gate = head_gate.clone();
                async move {
                    assert_eq!(message.source, binding());
                    let Order(number) = message.envelope.decode().unwrap();
                    entered.send(number).await.unwrap();
                    if number == 1 {
                        head_gate.acquire().await.unwrap().forget();
                    }
                    NativeDisposition::Complete
                }
            }
        })
        .unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());

    let group = GroupId::new("same");
    let first = publisher
        .send(STREAM, &envelope(1, group.clone()))
        .await
        .unwrap();
    assert_eq!(timeout(WAIT, entries.recv()).await.unwrap(), Some(1));
    let follower = envelope(2, group);
    let second = publisher.send(STREAM, &follower).await.unwrap();
    wait_pending(&observer, &[first.id.clone(), second.id.clone()]).await;
    assert!(entries.try_recv().is_err());
    // XREADGROUP alone creates a pending row. Require renewal behind the held head.
    sleep(RECLAIM + Duration::from_millis(200)).await;
    let before = observer.pending(usize::from(PREFETCH)).await.unwrap();
    assert_eq!(before.len(), 2);
    assert_eq!(before[0].id, first.id);
    assert_eq!(before[1].id, second.id);
    assert_eq!(before[0].owner, before[1].owner);
    assert!(
        before
            .iter()
            .all(|p| p.deliveries == 1 && p.idle_ms < 1800)
    );
    assert_ne!(before[1].owner, observer.consumer_id());

    let url = std::env::var("RADDLE_REDIS_TEST_URL").unwrap();
    let mut operator = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    // Take only the queued original while the same-group head still holds the slot.
    let claimed: redis::streams::StreamClaimReply = redis::cmd("XCLAIM")
        .arg(&second.stream)
        .arg(GROUP)
        .arg(observer.consumer_id())
        .arg(0)
        .arg(&second.id)
        .query_async(&mut operator)
        .await
        .unwrap();
    assert_eq!(claimed.ids.len(), 1);
    assert_eq!(claimed.ids[0].id, second.id);
    assert_eq!(
        claimed.ids[0].get::<Vec<u8>>("body").unwrap(),
        follower.to_vec().unwrap()
    );

    // Keep intake and its socket live until the head actually settles.
    head_gate.add_permits(1);
    wait_pending(&observer, std::slice::from_ref(&second.id)).await;
    assert!(!task.is_finished());
    stop.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    assert!(entries.try_recv().is_err());
    let pending = observer.pending(usize::from(PREFETCH)).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, second.id);
    assert_eq!(pending[0].owner, observer.consumer_id());
    assert_eq!(pending[0].deliveries, 2);
    let stream: redis::streams::StreamInfoStreamReply = redis::cmd("XINFO")
        .arg("STREAM")
        .arg(&second.stream)
        .query_async(&mut operator)
        .await
        .unwrap();
    assert_eq!(stream.length, 2);
    assert_eq!(stream.last_generated_id, second.id);
    let recovered = Envelope::from_slice(
        &claimed.ids[0].get::<Vec<u8>>("body").unwrap(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(recovered.id(), follower.id());
    assert_eq!(recovered.decode::<Order>().unwrap().0, 2);
    let acknowledged: i64 = redis::cmd("XACK")
        .arg(&second.stream)
        .arg(GROUP)
        .arg(&second.id)
        .query_async(&mut operator)
        .await
        .unwrap();
    assert_eq!(acknowledged, 1);
    wait_pending(&observer, &[]).await;
    println!(
        "queued_follower_entered=false original_entry_retained=true generation=2 stream_entries=2 republished=false"
    );
}
