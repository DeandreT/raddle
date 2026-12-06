//! A redis-rs producer and consumer on opposite sides of explicit raw mapping.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, EnvelopeLimits, WireError, WireMessage};
use raddle_redis::{Broker, Config, Durability, GroupStart, Ownership, Route, Source};
use redis::streams::StreamRangeReply;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(1);
const RECLAIM: Duration = Duration::from_millis(10);

#[derive(Deserialize, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.local-order";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires an independently controlled Redis fixture"]
async fn raw_fields_round_trip_and_failed_dlq_copy_keeps_the_original() {
    let endpoint = std::env::var("RADDLE_REDIS_URL").unwrap();
    let mut independent = redis::Client::open(endpoint.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let prefix = format!("{{mapper-{}}}", Uuid::new_v4().simple());
    let inbound = format!("{prefix}:in");
    let outbound = format!("{prefix}:out");
    let dead = format!("{prefix}:dead");
    let bus = Broker::connect(
        &endpoint,
        Config {
            envelope: EnvelopeLimits {
                max_bytes: 4096,
                ..EnvelopeLimits::default()
            },
            durability: Durability::Volatile,
            ..Config::default()
        },
        [
            ("inbound", inbound.clone()),
            ("outbound", outbound.clone()),
            ("dead", dead.clone()),
        ]
        .map(|(alias, stream)| Route {
            alias: alias.into(),
            stream,
        })
        .into(),
    )
    .await
    .unwrap();
    let source = Source {
        tenant: "configured".into(),
        client: "regional".into(),
        endpoint: "inbound".into(),
    };
    let mut receiver = bus
        .receiver(
            "inbound",
            "workers",
            source.clone(),
            Ownership::Owned,
            GroupStart::Beginning,
        )
        .await
        .unwrap();
    let raw_json = format!("7{:>2999}", "");
    let native_id: String = redis::cmd("XADD")
        .arg(&inbound)
        .arg("*")
        .arg("data")
        .arg(raw_json.as_bytes())
        .arg("content-type")
        .arg("application/json")
        .arg("type")
        .arg("foreign.order")
        .arg("tenant-id")
        .arg("publisher-claim")
        .query_async(&mut independent)
        .await
        .unwrap();
    let mut held = receiver
        .receive(1, WAIT, RECLAIM)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(held.source(), &source);
    assert_eq!(held.id(), native_id);
    assert!(held.body().is_err(), "default body mapper is unchanged");
    let identity = Uuid::new_v4();
    let envelope = held
        .decode_native_with("data", |fields| {
            assert_eq!(
                fields.get("content-type"),
                Some(b"application/json".as_slice())
            );
            assert_eq!(fields.get("type"), Some(b"foreign.order".as_slice()));
            assert_eq!(fields.get("tenant-id"), Some(b"publisher-claim".as_slice()));
            let raw = fields
                .get("data")
                .ok_or(WireError::Invalid("missing order"))?;
            let order: u32 = serde_json::from_slice(raw)
                .map_err(|_| WireError::Invalid("invalid foreign order"))?;
            Envelope::with_identity(identity, Utc::now(), &Order(order))
        })
        .unwrap();
    assert_eq!(envelope.id(), identity);
    assert_eq!(envelope.decode::<Order>().unwrap().0, 7);
    assert!(envelope.headers().is_empty());
    held.complete().await.unwrap();

    let outgoing_id = identity.to_string();
    let outbound_fields = [
        ("data", raw_json.as_bytes()),
        ("content-type", b"application/json".as_slice()),
        ("type", b"foreign.order".as_slice()),
        ("message-id", outgoing_id.as_bytes()),
    ];
    assert!(
        bus.send_native("outbound", "missing", &outbound_fields)
            .await
            .is_err()
    );
    assert!(
        bus.send_native("outbound", "data", &[("data", b"0"), ("data", b"1")])
            .await
            .is_err()
    );
    assert!(
        bus.send_native(
            "outbound",
            "data",
            &[("data", b"0"), ("type", &[b'x'; 2049])]
        )
        .await
        .is_err()
    );
    let accepted = bus
        .send_native("outbound", "data", &outbound_fields)
        .await
        .unwrap();
    let received: StreamRangeReply = redis::cmd("XRANGE")
        .arg(&outbound)
        .arg("-")
        .arg("+")
        .query_async(&mut independent)
        .await
        .unwrap();
    assert_eq!(received.ids.len(), 1);
    assert_eq!(received.ids[0].id, accepted.id);
    for (key, bytes) in outbound_fields {
        assert_eq!(received.ids[0].get::<Vec<u8>>(key).unwrap(), bytes);
    }

    let malformed: String = redis::cmd("XADD")
        .arg(&inbound)
        .arg("*")
        .arg("data")
        .arg(b"{".as_slice())
        .arg("reason")
        .arg("publisher-claim")
        .query_async(&mut independent)
        .await
        .unwrap();
    let _: () = redis::cmd("SET")
        .arg(&dead)
        .arg("blocked")
        .query_async(&mut independent)
        .await
        .unwrap();
    let mut held = receiver
        .receive(1, WAIT, RECLAIM)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(held.id(), malformed);
    assert!(
        held.decode_native_with("data", |fields| {
            let bytes = fields
                .get("data")
                .ok_or(WireError::Invalid("missing order"))?;
            serde_json::from_slice::<u32>(bytes)
                .map_err(|_| WireError::Invalid("invalid foreign order"))
                .and_then(|order| Envelope::encode(&Order(order)))
        })
        .is_err()
    );
    assert!(
        held.dead_letter_native("dead", "invalid-json", "data")
            .await
            .is_err()
    );
    drop(held);
    assert_eq!(receiver.pending(1).await.unwrap()[0].id, malformed);
    let _: usize = redis::cmd("DEL")
        .arg(&dead)
        .query_async(&mut independent)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    let mut retry = receiver
        .receive(1, WAIT, RECLAIM)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(retry.id(), malformed);
    assert!(retry.attempt() > 1);
    let copy_id = retry
        .dead_letter_native("dead", "invalid-json", "data")
        .await
        .unwrap();
    assert!(receiver.pending(1).await.unwrap().is_empty());
    let copies: StreamRangeReply = redis::cmd("XRANGE")
        .arg(&dead)
        .arg("-")
        .arg("+")
        .query_async(&mut independent)
        .await
        .unwrap();
    assert_eq!(copies.ids.len(), 1);
    let copy = &copies.ids[0];
    assert_eq!(copy.id, copy_id);
    assert_eq!(copy.get::<String>("source-id").unwrap(), malformed);
    assert_eq!(copy.get::<String>("source-stream").unwrap(), inbound);
    assert_eq!(copy.get::<String>("reason").unwrap(), "invalid-json");
    assert_eq!(
        copy.get::<String>("original:reason").unwrap(),
        "publisher-claim"
    );
    assert_eq!(copy.get::<String>("original:data").unwrap(), "{");
    println!(
        "independent XADD/XRANGE: aliases, trusted source, bound validation, original DLQ fields and corrected retry"
    );
}
