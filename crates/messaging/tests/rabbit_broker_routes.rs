//! Ordinary MessageBus topic dispatch through two explicitly configured RabbitMQ brokers.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

use raddle::RuntimeBuilder;
use raddle::transport::{Topic, TopicError, Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{BusBuilder, BusError, TrustedOrigin};
use raddle_rabbitmq::{
    Binding, Connection, Exchange, ExchangeKind, Publisher, Queue, Receiver, Route, Topology,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const ALIAS: &str = "orders";
const REGULAR: &str = "orders.regular";
const PRIORITY: &str = "orders.priority";

#[derive(Deserialize, Serialize)]
struct Order {
    number: u32,
    claimed_tenant: String,
}

impl WireMessage for Order {
    const NAME: &'static str = "fixture.rabbit-broker-routes";
    const VERSION: u32 = 1;
}

// Application configuration, not a broker tenant-discovery mechanism. The
// public bus gives this adapter the authenticated origin separately from the
// application payload.
struct ConfiguredBrokers(BTreeMap<&'static str, Publisher>);

impl ConfiguredBrokers {
    fn binding(&self, tenant: Option<&str>) -> Result<&Publisher, TransportError> {
        tenant
            .and_then(|tenant| self.0.get(tenant))
            .ok_or(TransportError::Rejected)
    }
}

impl Transport for ConfiguredBrokers {
    fn preflight_publish(&self, alias: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        if alias != ALIAS {
            return Err(TransportError::Rejected);
        }
        self.binding(tenant).map(|_| ())
    }

    fn preflight_topic(
        &self,
        alias: &str,
        topic: &Topic,
        envelope: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> Result<(), TopicError> {
        // The configured brokers have identical local topology and capability.
        self.0["east"].preflight_topic(alias, topic, envelope, expires_at)
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    async fn publish_scoped(
        &self,
        alias: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.preflight_publish(alias, tenant)?;
        self.binding(tenant)?.publish(alias, envelope).await
    }

    async fn publish_topic(
        &self,
        alias: &str,
        topic: &Topic,
        tenant: &str,
        envelope: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> Result<(), TransportError> {
        self.preflight_publish(alias, Some(tenant))?;
        self.binding(Some(tenant))?
            .publish_topic(alias, topic, tenant, envelope, expires_at)
            .await
    }
}

fn topology() -> Topology {
    Topology::new(
        [Exchange {
            name: ALIAS.into(),
            kind: ExchangeKind::Topic,
            durable: true,
        }],
        ["regular", "priority", "audit"].map(|name| Queue {
            name: name.into(),
            durable: true,
        }),
        [
            ("regular", REGULAR),
            ("priority", PRIORITY),
            ("audit", "orders.*"),
        ]
        .map(|(queue, key)| Binding {
            queue: queue.into(),
            exchange: ALIAS.into(),
            routing_key: key.into(),
        }),
    )
    .unwrap()
}

struct Readback {
    regular: Receiver,
    priority: Receiver,
    audit: Receiver,
}

impl Readback {
    async fn new(peer: &Connection) -> Self {
        Self {
            regular: peer.receiver("regular", 4).await.unwrap(),
            priority: peer.receiver("priority", 4).await.unwrap(),
            audit: peer.receiver("audit", 4).await.unwrap(),
        }
    }

    async fn finish(self) {
        for mut queue in [self.regular, self.priority, self.audit] {
            assert!(
                queue
                    .receive(Duration::from_millis(150))
                    .await
                    .unwrap()
                    .is_none()
            );
            queue.close().await.unwrap();
        }
    }
}

async fn take(receiver: &mut Receiver, number: u32, claimed_tenant: &str) -> Uuid {
    let mut delivery = receiver.receive(WAIT).await.unwrap().unwrap();
    let envelope = delivery.decode().unwrap();
    let order = envelope.decode::<Order>().unwrap();
    assert_eq!(order.number, number);
    assert_eq!(order.claimed_tenant, claimed_tenant);
    assert_eq!(
        delivery
            .native()
            .unwrap()
            .1
            .message_id()
            .as_ref()
            .unwrap()
            .as_str(),
        envelope.id().to_string(),
    );
    delivery.complete().await.unwrap();
    envelope.id()
}

fn origin(tenant: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated(tenant, "configured-fixture", None).unwrap()
}

#[tokio::test]
#[ignore = "requires two independently owned, disposable loopback RabbitMQ brokers"]
async fn trusted_configured_brokers_isolate_identical_topologies_and_dynamic_topics() {
    let east_id = std::env::var("RADDLE_RABBITMQ_EAST_FIXTURE").unwrap();
    let west_id = std::env::var("RADDLE_RABBITMQ_WEST_FIXTURE").unwrap();
    let east_uri = std::env::var("RADDLE_RABBITMQ_EAST_URI").unwrap();
    let west_uri = std::env::var("RADDLE_RABBITMQ_WEST_URI").unwrap();
    assert_ne!(east_id, west_id);
    assert_ne!(east_uri, west_uri);

    let topology = topology();
    for variable in ["RADDLE_RABBITMQ_EAST_ADMIN", "RADDLE_RABBITMQ_WEST_ADMIN"] {
        let admin = Connection::connect(&std::env::var(variable).unwrap())
            .await
            .unwrap();
        admin.declare_topology(&topology).await.unwrap();
        admin.close().await.unwrap();
    }
    let mut bindings = BTreeMap::new();
    let mut peers = Vec::new();
    let mut senders = Vec::new();
    for (tenant, uri) in [("east", &east_uri), ("west", &west_uri)] {
        let connection = Connection::connect(uri).await.unwrap();
        let peer = Connection::connect(uri).await.unwrap();
        let readback = Readback::new(&peer).await;
        let publisher = connection
            .topic_publisher(
                &topology,
                Route {
                    alias: ALIAS.into(),
                    exchange: ALIAS.into(),
                    routing_key: REGULAR.into(),
                },
            )
            .await
            .unwrap();
        bindings.insert(tenant, publisher);
        peers.push((peer, readback));
        senders.push(connection);
    }
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote(ALIAS, ConfiguredBrokers(bindings)).unwrap();
    builder.route::<Order>(ALIAS).unwrap();
    let bus = builder.build();

    let contrary = Order {
        number: 1,
        claimed_tenant: "west".into(),
    };
    bus.publish(&contrary, origin("east")).await.unwrap();
    let east_default = take(&mut peers[0].1.regular, 1, "west").await;
    assert_eq!(take(&mut peers[0].1.audit, 1, "west").await, east_default);

    let mut identities = Vec::new();
    for (index, tenant, claimed) in [(0, "east", "west"), (1, "west", "east")] {
        let number = u32::try_from(index).unwrap() + 2;
        let order = Order {
            number,
            claimed_tenant: claimed.into(),
        };
        bus.broadcast_to_topic(ALIAS, PRIORITY, &order, origin(tenant), Default::default())
            .await
            .unwrap();
        let observed = take(&mut peers[index].1.priority, number, claimed).await;
        assert_eq!(
            take(&mut peers[index].1.audit, number, claimed).await,
            observed
        );
        identities.push(observed);
    }
    assert_ne!(identities[0], identities[1]);
    assert!(matches!(
        bus.broadcast_to_topic(
            ALIAS,
            PRIORITY,
            &contrary,
            origin("unknown"),
            Default::default()
        )
        .await,
        Err(BusError::Transport(TransportError::Rejected))
    ));
    assert!(matches!(
        bus.broadcast_to_topic(
            ALIAS,
            "orders.*",
            &contrary,
            origin("east"),
            Default::default()
        )
        .await,
        Err(BusError::Topic(TopicError::InvalidTopic))
    ));
    assert!(matches!(
        bus.broadcast_to_topic(
            ALIAS,
            "elsewhere.unbound",
            &contrary,
            origin("east"),
            Default::default()
        )
        .await,
        Err(BusError::Transport(TransportError::Rejected))
    ));

    senders.remove(0).close().await.unwrap();
    bus.broadcast_to_topic(
        ALIAS,
        PRIORITY,
        &Order {
            number: 4,
            claimed_tenant: "east".into(),
        },
        origin("west"),
        Default::default(),
    )
    .await
    .unwrap();
    let remaining = take(&mut peers[1].1.priority, 4, "east").await;
    assert_eq!(take(&mut peers[1].1.audit, 4, "east").await, remaining);
    drop(bus);
    for (peer, reader) in peers {
        reader.finish().await;
        peer.close().await.unwrap();
    }
    senders.pop().unwrap().close().await.unwrap();
    println!(
        "trusted routes and dynamic topics selected two independent RabbitMQ brokers; exact fanout, refusal and surviving sibling verified"
    );
}
