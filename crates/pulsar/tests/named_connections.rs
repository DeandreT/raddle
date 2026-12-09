//! Ordinary MessageBus routes pinned to separately configured Pulsar brokers.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::WireMessage;
use raddle_messaging::{BusBuilder, TrustedOrigin};
use raddle_pulsar::{Clients, Connection, Error, InitialPosition, Receiver, Topic};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Order {
    number: u32,
    claimed_broker: String,
}

impl WireMessage for Order {
    const NAME: &'static str = "fixture.pulsar-named";
    const VERSION: u32 = 1;
}

async fn read(receiver: &mut Receiver, number: u32, claimed_broker: &str) {
    let held = receiver.receive(WAIT).await.unwrap().unwrap();
    let order = held.decode().unwrap().decode::<Order>().unwrap();
    assert_eq!(order.number, number);
    assert_eq!(order.claimed_broker, claimed_broker);
    held.complete().await.unwrap();
}

#[tokio::test]
#[ignore = "requires two independently owned loopback Pulsar brokers"]
async fn named_message_bus_routes_pin_the_connection_despite_identical_topic_paths() {
    let left = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    let right = std::env::var("RADDLE_PULSAR_TEST_PEER_URI").unwrap();
    assert!(left.starts_with("pulsar://127.0.0.1:"));
    assert!(right.starts_with("pulsar://127.0.0.1:"));
    assert_ne!(left, right);
    let clients = Clients::new(vec![
        ("left".into(), Connection::connect(&left).await.unwrap()),
        ("right".into(), Connection::connect(&right).await.unwrap()),
    ])
    .unwrap();
    assert!(matches!(
        clients.get("unknown"),
        Err(Error::Invalid("unknown connection name"))
    ));

    let suffix = Uuid::new_v4().simple();
    let topic = Topic::try_new(&format!("persistent://public/default/orders-{suffix}")).unwrap();
    let subscription = format!("processor-{suffix}");
    let left = clients.get("left").unwrap();
    let right = clients.get("right").unwrap();
    let mut left_receiver = left
        .receiver(&topic, &subscription, InitialPosition::Earliest)
        .await
        .unwrap();
    let mut right_receiver = right
        .receiver(&topic, &subscription, InitialPosition::Earliest)
        .await
        .unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.remote(
        "left-orders",
        left.publisher("left-orders", &topic).await.unwrap(),
    )
    .unwrap();
    bus.remote(
        "right-orders",
        right.publisher("right-orders", &topic).await.unwrap(),
    )
    .unwrap();
    let bus = bus.build();
    let tenant = TrustedOrigin::authenticated("trusted", "named-orders", None).unwrap();
    bus.send_to(
        "left-orders",
        &Order {
            number: 1,
            claimed_broker: "right".into(),
        },
        tenant.clone(),
    )
    .await
    .unwrap();
    read(&mut left_receiver, 1, "right").await;
    assert!(
        right_receiver
            .receive(Duration::from_millis(250))
            .await
            .unwrap()
            .is_none()
    );
    bus.send_to(
        "right-orders",
        &Order {
            number: 2,
            claimed_broker: "left".into(),
        },
        tenant,
    )
    .await
    .unwrap();
    read(&mut right_receiver, 2, "left").await;
    assert!(
        left_receiver
            .receive(Duration::from_millis(250))
            .await
            .unwrap()
            .is_none()
    );
    left_receiver.close().await.unwrap();
    right_receiver.close().await.unwrap();
    println!(
        "ordinary MessageBus sends reached only the chosen Pulsar broker using identical topic and subscription names"
    );
}
