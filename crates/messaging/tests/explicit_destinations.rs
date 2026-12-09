//! Public endpoint URI dispatch and configured topic publication.
#![allow(clippy::unwrap_used)]

use std::time::{Duration, SystemTime};

use raddle::RuntimeBuilder;
use raddle::grouping::{DispatchOptions, GroupId};
use raddle::routing::EndpointAlias;
use raddle::transport::{Topic, TopicError, Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, BusError, EndpointUriError, TopicDeliveryOptions, TrustedOrigin,
};
use raddle_rabbitmq::{
    Binding, Connection, Exchange, ExchangeKind, ManagedResource, Queue, Route, Topology,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Notice(u32);

impl WireMessage for Notice {
    const NAME: &'static str = "test.explicit-destination";
    const VERSION: u32 = 1;
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("orders", "application", None).unwrap()
}

struct Recorder(mpsc::UnboundedSender<(String, u32)>);

struct TopicRecorder(Recorder);

impl Transport for TopicRecorder {
    fn preflight_topic(
        &self,
        _: &str,
        _: &Topic,
        _: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> Result<(), TopicError> {
        if expires_at.is_some() {
            return Err(TopicError::UnsupportedDeliveryOverrides);
        }
        Ok(())
    }

    fn preflight_publish(&self, _: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        if tenant != Some("orders") {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    async fn publish_topic(
        &self,
        alias: &str,
        topic: &Topic,
        tenant: &str,
        envelope: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> Result<(), TransportError> {
        assert_eq!((alias, tenant, expires_at), ("topic", "orders", None));
        self.0.publish(topic.as_str(), envelope).await
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("topic dispatch cannot fall back to ordinary publication")
    }
}

impl Transport for Recorder {
    async fn publish(&self, alias: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0
            .send((alias.to_owned(), envelope.decode::<Notice>().unwrap().0))
            .unwrap();
        Ok(())
    }
}

#[tokio::test]
async fn registered_uri_resolves_into_the_bus_and_refuses_invalid_addresses() {
    let (sent, mut received) = mpsc::unbounded_channel();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("selected", Recorder(sent.clone())).unwrap();
    builder.remote("default", Recorder(sent)).unwrap();
    builder.route::<Notice>("default").unwrap();
    builder
        .register_uri_scheme("app+notice", |uri| {
            let alias = match (uri.host_str(), uri.path(), uri.query(), uri.fragment()) {
                (Some("queue"), "/primary", None, None) => "selected",
                (Some("queue"), "/unconfigured", None, None) => "absent",
                _ => return None,
            };
            EndpointAlias::try_new(alias).ok()
        })
        .unwrap();
    assert!(builder.register_uri_scheme("APP+NOTICE", |_| None).is_err());
    assert!(builder.register_uri_scheme("9invalid", |_| None).is_err());
    let bus = builder.build();
    let address = "APP+NOTICE://queue/primary";
    assert_eq!(
        bus.resolve_endpoint_uri(address).unwrap().as_str(),
        "selected"
    );
    bus.send_to_uri(address, &Notice(1), origin())
        .await
        .unwrap();
    assert_eq!(received.try_recv().unwrap(), ("selected".to_owned(), 1));

    for (address, expected) in [
        ("selected", EndpointUriError::Malformed),
        ("app+notice://[broken/primary", EndpointUriError::Malformed),
        ("app+notice://queue/%zz", EndpointUriError::Malformed),
        (
            "app+notice://name:secret@queue/primary",
            EndpointUriError::Malformed,
        ),
        ("amqp://broker/primary", EndpointUriError::UnknownScheme),
        (
            "app+notice://neighbor/primary",
            EndpointUriError::UnresolvedEndpoint,
        ),
        (
            "app+notice://queue/unconfigured",
            EndpointUriError::UnresolvedEndpoint,
        ),
    ] {
        assert!(
            matches!(
                bus.send_to_uri(address, &Notice(2), origin()).await,
                Err(BusError::EndpointUri(actual)) if actual == expected
            ),
            "{address}: expected {expected:?}"
        );
    }
    assert!(received.try_recv().is_err());
}

#[tokio::test]
async fn topic_dispatch_checks_capabilities_and_trusted_origin_without_fallback() {
    let (sent, mut received) = mpsc::unbounded_channel();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("ordinary", Recorder(sent.clone())).unwrap();
    builder
        .remote("topic", TopicRecorder(Recorder(sent)))
        .unwrap();
    builder.route::<Notice>("ordinary").unwrap();
    let bus = builder.build();
    assert!(matches!(
        bus.broadcast_to_topic(
            "ordinary",
            "color.blue",
            &Notice(1),
            origin(),
            Default::default()
        )
        .await,
        Err(BusError::Topic(TopicError::Unsupported))
    ));
    assert!(matches!(
        bus.broadcast_to_topic(
            "topic",
            "color.blue",
            &Notice(0),
            origin(),
            TopicDeliveryOptions {
                expires_at: Some(SystemTime::now() + Duration::from_secs(30)),
                ..Default::default()
            }
        )
        .await,
        Err(BusError::Topic(TopicError::UnsupportedDeliveryOverrides))
    ));
    let other = TrustedOrigin::authenticated("other", "application", None).unwrap();
    assert!(matches!(
        bus.broadcast_to_topic("topic", "color.blue", &Notice(0), other, Default::default())
            .await,
        Err(BusError::Transport(TransportError::Rejected))
    ));
    bus.broadcast_to_topic(
        "topic",
        "color.blue",
        &Notice(1),
        origin(),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(received.try_recv().unwrap(), ("color.blue".to_owned(), 1));
    assert!(received.try_recv().is_err());
}

#[tokio::test]
#[ignore = "requires disposable RabbitMQ via RADDLE_RABBITMQ_TEST_URI"]
async fn configured_topic_dispatch_fans_out_and_projects_explicit_delivery_options() {
    let connection = Connection::connect(&std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap())
        .await
        .unwrap()
        .with_identifier_prefix(&format!("bus-topic-{}", Uuid::new_v4().simple()))
        .unwrap();
    let topology = Topology::new(
        [Exchange {
            name: "colors".into(),
            kind: ExchangeKind::Topic,
            durable: true,
        }],
        ["blue", "green", "all"].map(|name| Queue {
            name: name.into(),
            durable: true,
        }),
        [
            ("blue", "color.blue"),
            ("green", "color.green"),
            ("all", "color.*"),
        ]
        .map(|(queue, key)| Binding {
            queue: queue.into(),
            exchange: "colors".into(),
            routing_key: key.into(),
        }),
    )
    .unwrap();
    connection.declare_topology(&topology).await.unwrap();
    let publisher = connection
        .topic_publisher(
            &topology,
            Route {
                alias: "palette".into(),
                exchange: "colors".into(),
                routing_key: "color.green".into(),
            },
        )
        .await
        .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("palette", publisher).unwrap();
    builder
        .register_uri_scheme("warehouse", |uri| {
            if uri.host_str() == Some("queue") && uri.path() == "/default" {
                EndpointAlias::try_new("palette").ok()
            } else {
                None
            }
        })
        .unwrap();
    let bus = builder.build();

    for topic in ["color.*", "color..green", "amqp://broker/color.green"] {
        assert!(matches!(
            bus.broadcast_to_topic("palette", topic, &Notice(0), origin(), Default::default())
                .await,
            Err(BusError::Topic(TopicError::InvalidTopic))
        ));
    }
    assert!(matches!(
        bus.broadcast_to_topic(
            "palette",
            "color.blue",
            &Notice(0),
            origin(),
            TopicDeliveryOptions {
                dispatch: DispatchOptions {
                    group: Some(GroupId::new("unsupported")),
                    partition_key: None,
                },
                ..Default::default()
            },
        )
        .await,
        Err(BusError::Topic(TopicError::UnsupportedDeliveryOverrides))
    ));
    bus.broadcast_to_topic(
        "palette",
        "color.blue",
        &Notice(0),
        origin(),
        TopicDeliveryOptions {
            expires_at: Some(SystemTime::now() - Duration::from_secs(1)),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let correlation = (Uuid::new_v4(), Uuid::new_v4());
    bus.broadcast_to_topic(
        "palette",
        "color.blue",
        &Notice(1),
        origin(),
        TopicDeliveryOptions {
            expires_at: Some(SystemTime::now() + Duration::from_secs(60)),
            correlation: Some(correlation),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    bus.send_to_uri("warehouse://queue/default", &Notice(2), origin())
        .await
        .unwrap();

    let mut blue = connection.receiver("blue", 1).await.unwrap();
    let mut green = connection.receiver("green", 1).await.unwrap();
    let mut all = connection.receiver("all", 1).await.unwrap();
    let wait = Duration::from_secs(10);
    let mut topic_message = blue.receive(wait).await.unwrap().unwrap();
    let mut topic_copy = all.receive(wait).await.unwrap().unwrap();
    let envelope = topic_message.decode().unwrap();
    assert_eq!(envelope.decode::<Notice>().unwrap().0, 1);
    assert_eq!(envelope.correlation_id(), Some(correlation.0));
    assert_eq!(envelope.causation_id(), Some(correlation.1));
    assert_eq!(topic_copy.decode().unwrap().id(), envelope.id());
    let expiration = topic_message
        .native()
        .unwrap()
        .1
        .expiration()
        .as_ref()
        .unwrap();
    assert!((1..=60_000).contains(&expiration.as_str().parse::<u64>().unwrap()));
    assert_eq!(
        topic_copy.native().unwrap().1.expiration().as_ref(),
        Some(expiration)
    );
    topic_message.complete().await.unwrap();
    topic_copy.complete().await.unwrap();

    let mut default_message = green.receive(wait).await.unwrap().unwrap();
    let mut default_copy = all.receive(wait).await.unwrap().unwrap();
    let envelope = default_message.decode().unwrap();
    assert_eq!(envelope.decode::<Notice>().unwrap().0, 2);
    assert!(envelope.correlation_id().is_none());
    assert!(default_message.native().unwrap().1.expiration().is_none());
    assert_eq!(default_copy.decode().unwrap().id(), envelope.id());
    default_message.complete().await.unwrap();
    default_copy.complete().await.unwrap();
    for receiver in [&mut blue, &mut green, &mut all] {
        assert!(
            receiver
                .receive(Duration::from_millis(150))
                .await
                .unwrap()
                .is_none()
        );
    }
    blue.close().await.unwrap();
    green.close().await.unwrap();
    all.close().await.unwrap();
    drop(bus);
    for queue in ["blue", "green", "all"] {
        connection
            .remove_idle(&topology, ManagedResource::Queue(queue))
            .await
            .unwrap();
    }
    connection
        .remove_idle(&topology, ManagedResource::Exchange("colors"))
        .await
        .unwrap();
    connection.close().await.unwrap();
}
