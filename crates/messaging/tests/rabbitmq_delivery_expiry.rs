//! A direct MessageBus send passes its deadline to the configured RabbitMQ publisher.
#![allow(clippy::unwrap_used)]

use std::time::{Duration, SystemTime};

use lapin::types::AMQPValue;
use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{BusBuilder, BusError, TrustedOrigin};
use raddle_rabbitmq::{
    Binding, Connection, DeadLetter, Exchange, ExchangeKind, Queue, QueueOptions, Route, Topology,
    TopologyOptions,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Notice(u32);

impl WireMessage for Notice {
    const NAME: &'static str = "test.direct-bus-delivery-expiry";
    const VERSION: u32 = 1;
}

struct Unexpiring;

impl Transport for Unexpiring {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("unsupported expiration must not fall back to an unexpiring send");
    }
}

#[tokio::test]
#[ignore = "requires disposable RabbitMQ via RADDLE_RABBITMQ_TEST_URI"]
async fn configured_remote_alias_send_preserves_per_message_expiration() {
    let connection = Connection::connect(&std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap())
        .await
        .unwrap()
        .with_identifier_prefix(&format!("bus-ttl-{}", Uuid::new_v4().simple()))
        .unwrap();
    let mut options = TopologyOptions::default();
    options.queues.insert(
        "source".into(),
        QueueOptions {
            dead_letter: Some(DeadLetter {
                exchange: "expiry".into(),
                routing_key: Some("expired".into()),
            }),
            ..QueueOptions::default()
        },
    );
    let topology = Topology::new_with_options(
        [Exchange {
            name: "expiry".into(),
            kind: ExchangeKind::Direct,
            durable: true,
        }],
        ["source", "expired"].map(|name| Queue {
            name: name.into(),
            durable: true,
        }),
        [Binding {
            queue: "expired".into(),
            exchange: "expiry".into(),
            routing_key: "expired".into(),
        }],
        options,
    )
    .unwrap();
    connection.declare_topology(&topology).await.unwrap();
    let publisher = connection
        .publisher([Route {
            alias: "rabbit".into(),
            exchange: String::new(),
            routing_key: "source".into(),
        }])
        .await
        .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("rabbit", publisher).unwrap();
    builder.remote("other", Unexpiring).unwrap();
    let bus = builder.build();

    let past = SystemTime::now() - Duration::from_secs(1);
    assert!(matches!(
        bus.send_to_expiring("other", &Notice(0), past).await,
        Err(BusError::Invalid(
            "destination does not support direct delivery expiration"
        ))
    ));
    bus.send_to_expiring("rabbit", &Notice(0), past)
        .await
        .unwrap();
    bus.send_to_expiring(
        "rabbit",
        &Notice(1),
        SystemTime::now() + Duration::from_secs(2),
    )
    .await
    .unwrap();
    let origin = TrustedOrigin::authenticated("orders", "application", None).unwrap();
    bus.send_to("rabbit", &Notice(2), origin).await.unwrap();

    // RabbitMQ must perform the expiry before any source consumer attaches.
    let mut dead = connection.receiver("expired", 1).await.unwrap();
    let mut expired = dead
        .receive(Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();
    let (body, properties) = expired.native().unwrap();
    let envelope = Envelope::from_slice(body, Default::default()).unwrap();
    assert_eq!(envelope.decode::<Notice>().unwrap().0, 1);
    let headers = properties.headers().as_ref().unwrap();
    let Some(AMQPValue::FieldArray(deaths)) = headers.inner().get("x-death") else {
        panic!("RabbitMQ did not record expiry");
    };
    let Some(AMQPValue::FieldTable(first)) = deaths.as_slice().first() else {
        panic!("RabbitMQ did not describe the dead-lettered delivery");
    };
    assert!(matches!(
        first.inner().get("reason"),
        Some(AMQPValue::LongString(reason)) if reason.as_bytes() == b"expired"
    ));
    expired.complete().await.unwrap();

    let mut source = connection.receiver("source", 1).await.unwrap();
    let mut live = source
        .receive(Duration::from_secs(4))
        .await
        .unwrap()
        .unwrap();
    let (body, properties) = live.native().unwrap();
    assert!(properties.expiration().is_none());
    let envelope = Envelope::from_slice(body, Default::default()).unwrap();
    assert_eq!(envelope.decode::<Notice>().unwrap().0, 2);
    live.complete().await.unwrap();
    assert!(
        source
            .receive(Duration::from_millis(100))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        dead.receive(Duration::from_millis(100))
            .await
            .unwrap()
            .is_none()
    );
    source.close().await.unwrap();
    dead.close().await.unwrap();
    drop(bus);
    connection.close().await.unwrap();
    println!(
        "the direct MessageBus deadline expired at RabbitMQ, and the undated neighbor remained available"
    );
}
