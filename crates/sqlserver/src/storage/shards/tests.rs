#![allow(clippy::unwrap_used)]

use std::time::Duration;

use futures_util::io::Cursor;
use raddle::grouping::{Dispatch, DispatchOptions, GroupId};
use raddle::wire::WireMessage;
use serde::{Deserialize, Serialize};

use super::*;

#[derive(Serialize, Deserialize)]
struct Letter {
    format: String,
}

impl WireMessage for Letter {
    const NAME: &'static str = "test.letter";
    const VERSION: u32 = 1;
}

type Inert = std::future::Ready<Result<Client<Cursor<Vec<u8>>>, Error>>;

fn store() -> Store<fn() -> Inert> {
    fn unreachable() -> Inert {
        panic!("routing must not open a connection")
    }
    Store::new(
        unreachable as fn() -> Inert,
        "offline",
        "dbo",
        Duration::from_secs(1),
    )
    .unwrap()
}

fn letter(format: &str) -> Envelope {
    Envelope::encode(&Letter {
        format: format.into(),
    })
    .unwrap()
}

fn grouped(group: &str, key: Option<&str>) -> Envelope {
    letter("plain")
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new(group)),
            key.map(str::to_owned),
        ))
        .unwrap()
}

#[tokio::test]
async fn receiver_matches_numbered_routes_and_passes_the_original_envelope() {
    let publisher = store()
        .into_sharded_queue_publisher("north", "sender", "orders", 4)
        .unwrap();
    for (slot, group) in [(0, ""), (1, "f"), (2, "b"), (3, "a"), (2, "東京")] {
        let receiver = ShardedQueueReceiver::new("north", "orders", 4, slot).unwrap();
        assert_eq!(receiver.queue(), publisher.queues()[slot]);
        assert_eq!(receiver.target("north").unwrap(), receiver.queue());
        for key in [None, Some("independent")] {
            let original = grouped(group, key);
            let bytes = original.to_vec().unwrap();
            assert_eq!(publisher.queue_for(&original).unwrap(), receiver.queue());
            let result = receiver
                .dispatch(original, |received| {
                    assert_eq!(received.to_vec().unwrap(), bytes);
                    Box::pin(async { Ok(Disposition::Complete) })
                })
                .await;
            assert!(matches!(result, Ok(Disposition::Complete)));
        }
    }
}

#[tokio::test]
async fn receiver_rejects_bad_bindings_and_never_calls_work_for_misrouted_rows() {
    for (tenant, base, count, slot) in [
        ("", "orders", 4, 0),
        ("north", "bad/path", 4, 0),
        ("north", "orders", 0, 0),
        ("north", "orders", 257, 0),
        ("north", "orders", 4, 4),
    ] {
        assert!(ShardedQueueReceiver::new(tenant, base, count, slot).is_err());
    }
    let receiver = ShardedQueueReceiver::new("north", "orders", 4, 0).unwrap();
    assert_eq!(receiver.queue(), "orders1");
    assert!(receiver.target("North").is_err());
    assert!(receiver.target("south").is_err());
    for invalid in [
        grouped("b", None),
        letter("plain"),
        letter("plain")
            .with_dispatch(Dispatch::explicit(DispatchOptions {
                group: Some(GroupId::new("")),
                partition_key: None,
            }))
            .unwrap(),
        letter("plain")
            .with_dispatch(Dispatch::resolved(None, Some("key".into())))
            .unwrap(),
        letter("raddle-aes")
            .with_dispatch(Dispatch::resolved(Some(GroupId::new("")), None))
            .unwrap(),
    ] {
        let result = receiver
            .dispatch(invalid, |_| panic!("refused row reached handler"))
            .await;
        assert!(matches!(result, Err(Error::Invalid("queue dispatch"))));
    }
}

#[test]
fn stable_numbered_routes_preserve_resolved_dispatch() {
    fn remote<T: Transport + 'static>(transport: T) -> T {
        transport
    }
    let publisher = |tenant| {
        remote(
            store()
                .into_sharded_queue_publisher(tenant, "sender", "orders", 4)
                .unwrap(),
        )
    };
    let first = publisher("north");
    let second = publisher("north");
    assert_eq!(first.queues(), ["orders1", "orders2", "orders3", "orders4"]);
    assert_eq!(first.preflight_publish("orders", Some("north")), Ok(()));
    for (group, expected) in [
        ("", "orders1"),
        ("f", "orders2"),
        ("b", "orders3"),
        ("a", "orders4"),
        ("東京", "orders3"),
    ] {
        let original = grouped(group, Some("another-key"));
        let bytes = original.to_vec().unwrap();
        assert_eq!(first.preflight_dispatch("orders", &original), Ok(()));
        assert_eq!(first.queue_for(&original), Ok(expected));
        assert_eq!(second.queue_for(&grouped(group, None)), Ok(expected));
        assert_eq!(original.to_vec().unwrap(), bytes);
    }
    assert_eq!(
        publisher("south").queue_for(&grouped("b", None)),
        Ok("orders1")
    );
}

#[tokio::test]
async fn invalid_routes_never_call_the_connector() {
    for (tenant, source, base, count) in [
        ("", "sender", "orders", 4),
        ("north", "bad\nsource", "orders", 4),
        ("north", "sender", "bad/path", 4),
        ("north", "sender", "orders", 0),
        ("north", "sender", "orders", 257),
        ("north", "sender", &"a".repeat(127), 10),
    ] {
        assert!(
            store()
                .into_sharded_queue_publisher(tenant, source, base, count)
                .is_err()
        );
    }
    let publisher = store()
        .into_sharded_queue_publisher("north", "sender", "orders", 4)
        .unwrap();
    let valid = grouped("a", None);
    let refused = Err(TransportError::Rejected);
    assert_eq!(publisher.publish("orders", &valid).await, refused);
    for (name, tenant) in [
        ("orders4", Some("north")),
        ("orders", Some("North")),
        ("orders", None),
    ] {
        assert_eq!(
            publisher.publish_scoped(name, tenant, &valid).await,
            refused
        );
    }
    let unresolved = DispatchOptions {
        group: Some(GroupId::new("a")),
        partition_key: None,
    };
    for invalid in [
        letter("plain"),
        letter("plain")
            .with_dispatch(Dispatch::explicit(unresolved))
            .unwrap(),
        letter("plain")
            .with_dispatch(Dispatch::resolved(None, Some("key".into())))
            .unwrap(),
        letter("raddle-aes")
            .with_dispatch(Dispatch::resolved(Some(GroupId::new("a")), None))
            .unwrap(),
    ] {
        assert_eq!(publisher.preflight_dispatch("orders", &invalid), refused);
        assert_eq!(
            publisher
                .publish_scoped("orders", Some("north"), &invalid)
                .await,
            refused
        );
    }
    let legacy = store();
    let single = legacy.queue_publisher("north", "sender", "orders").unwrap();
    assert_eq!(
        single.publish_scoped("orders", Some("north"), &valid).await,
        refused
    );
}
