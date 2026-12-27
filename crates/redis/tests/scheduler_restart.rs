//! The fixture runs this test in separate Rust processes before and after Redis restarts.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeZone, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_redis::{Broker, Config, Durability, GroupStart, Ownership, Route, Source};
use serde::{Deserialize, Serialize};
use uuid::uuid;

const NAMESPACE: &str = "{raddle-restart-test}:schedule";
const STREAM: &str = "{raddle-restart-test}:orders";
const DUE: u64 = 1_800_000_000_000;

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.order";
    const VERSION: u32 = 1;
}

async fn broker() -> Broker {
    Broker::connect(
        &std::env::var("RADDLE_REDIS_URL").unwrap(),
        Config {
            durability: Durability::FsyncAlways,
            ..Config::default()
        },
        vec![Route {
            alias: "orders".into(),
            stream: STREAM.into(),
        }],
    )
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a fresh disposable AOF Redis fixture restarted between seed and resume phases"]
async fn scheduled_originals_survive_restart_and_competing_release() {
    let bus = broker().await;
    let created = Utc.timestamp_millis_opt(DUE as i64 - 60_000).unwrap();
    let first = Envelope::with_identity(
        uuid!("ac7d72d5-d6d9-43ac-a279-953cacf7de7e"),
        created,
        &Order(1),
    )
    .unwrap();
    let second = Envelope::with_identity(
        uuid!("fa04b2d4-cc2f-4205-b0e5-3e0a3ecc2c85"),
        created,
        &Order(2),
    )
    .unwrap();
    match std::env::var("RADDLE_REDIS_RESTART_PHASE").as_deref() {
        Ok("seed") => {
            for original in [&first, &second] {
                bus.schedule(NAMESPACE, "orders", original, DUE)
                    .await
                    .unwrap();
            }
            let early = bus.release_due(NAMESPACE, DUE - 1, 2).await.unwrap();
            assert_eq!((early.released, early.failed), (0, 0));
            println!("seed: booked two originals; neither released before due");
            return;
        }
        Ok("resume") => {}
        _ => panic!("RADDLE_REDIS_RESTART_PHASE must be seed or resume"),
    }
    let other = broker().await;
    let (first_pass, second_pass) = tokio::join!(
        bus.release_due(NAMESPACE, DUE, 2),
        other.release_due(NAMESPACE, DUE, 2)
    );
    let first_pass = first_pass.unwrap();
    let second_pass = second_pass.unwrap();
    assert_eq!(first_pass.released + second_pass.released, 2);
    assert_eq!(first_pass.failed + second_pass.failed, 0);
    for original in [&first, &second] {
        bus.schedule(NAMESPACE, "orders", original, DUE)
            .await
            .unwrap();
    }
    let repeated = bus.release_due(NAMESPACE, DUE + 1, 2).await.unwrap();
    assert_eq!((repeated.released, repeated.failed), (0, 0));

    let mut receiver = bus
        .receiver(
            "orders",
            "workers",
            Source {
                client: "fixture".into(),
                tenant: "trusted".into(),
                endpoint: "orders".into(),
            },
            Ownership::Owned,
            GroupStart::Beginning,
        )
        .await
        .unwrap();
    let mut delivered = receiver
        .receive(3, Duration::from_secs(1), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(delivered.len(), 2);
    let originals = [first.to_vec().unwrap(), second.to_vec().unwrap()];
    let mut bodies = Vec::new();
    for held in &mut delivered {
        bodies.push(held.decode().unwrap().to_vec().unwrap());
        held.complete().await.unwrap();
    }
    assert_eq!(bodies, originals);
    assert!(receiver.pending(2).await.unwrap().is_empty());
    println!(
        "resume: two schedulers released exactly two persisted originals, repeat was a no-op, \
         both stream receipts settled"
    );
}
