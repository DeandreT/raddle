//! The harness must supply separate disposable servers, not two vhosts or
//! forwarded ports on one server. Both use identical exchange and queue names.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::transport::{Topic, Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, BusError, DeliveryOptions, LocalQueue, QueueMode, QueueSettings, ReceivingEndpoint,
    TrustedOrigin,
};
use raddle_rabbitmq::{
    Binding, BrokerRegistry, BrokerScope, Connection, Exchange, ExchangeKind, Queue, Receiver,
    Route, Topology,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use uuid::Uuid;

const ALIAS: &str = "orders";
const KEYS: [&str; 2] = ["orders.regular", "orders.priority"];

#[derive(Debug, Deserialize, Serialize, PartialEq)]
struct Order {
    number: u32,
    claim: String,
}

impl WireMessage for Order {
    const NAME: &'static str = "fixture.rabbit-bindings";
    const VERSION: u32 = 1;
}

fn origin(tenant: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated(tenant, "configured", None).unwrap()
}

fn route() -> Route {
    Route {
        alias: ALIAS.into(),
        exchange: ALIAS.into(),
        routing_key: KEYS[0].into(),
    }
}

fn address(uri: &str) -> (std::net::Ipv4Addr, u16) {
    let parsed = url::Url::parse(uri).unwrap();
    assert_eq!(parsed.scheme(), "amqp");
    let Some(url::Host::Ipv4(ip)) = parsed.host() else {
        panic!("numeric IPv4 required")
    };
    assert!(ip.is_loopback());
    (ip, parsed.port().unwrap_or(5672))
}

#[derive(Debug, PartialEq)]
struct Effect {
    id: Uuid,
    order: Order,
    tenant: String,
    header: Option<String>,
}

fn handler(builder: &mut BusBuilder, name: &str) -> mpsc::UnboundedReceiver<Effect> {
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    builder.local(name, queue).unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    builder
        .handle::<Order, _, _>(name, move |order, ctx| {
            tx.send(Effect {
                id: ctx.envelope().id(),
                order,
                tenant: ctx.origin().tenant().into(),
                header: ctx.envelope().headers().get("tenant").cloned(),
            })
            .unwrap();
            async { Ok(()) }
        })
        .unwrap();
    rx
}

struct Peer {
    connection: Connection,
    queues: [Receiver; 2],
    endpoint: ReceivingEndpoint,
}

impl Peer {
    async fn new(uri: &str, endpoint: ReceivingEndpoint) -> Self {
        let connection = Connection::connect(uri).await.unwrap();
        let queues = [
            connection.receiver(KEYS[0], 1).await.unwrap(),
            connection.receiver(KEYS[1], 1).await.unwrap(),
        ];
        Self {
            connection,
            queues,
            endpoint,
        }
    }

    async fn deliver(&mut self, key: usize) -> Uuid {
        let mut held = self.queues[key]
            .receive(Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        let envelope = held.decode().unwrap();
        let id = envelope.id();
        assert_eq!(
            held.native()
                .unwrap()
                .1
                .message_id()
                .as_ref()
                .unwrap()
                .as_str(),
            id.to_string()
        );
        self.endpoint.dispatch(envelope).await.unwrap();
        held.complete().await.unwrap();
        id
    }

    async fn finish(self) {
        for mut queue in self.queues {
            assert!(
                queue
                    .receive(Duration::from_millis(200))
                    .await
                    .unwrap()
                    .is_none()
            );
            queue.close().await.unwrap();
        }
        self.connection.close().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires independent disposable RADDLE_RABBITMQ_TEST_URI and RADDLE_RABBITMQ_TEST_URI_B"]
async fn named_brokers_join_dynamic_publication_with_local_handling() {
    let first = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let second = std::env::var("RADDLE_RABBITMQ_TEST_URI_B").unwrap();
    assert_ne!(address(&first), address(&second));
    let east = Connection::connect(&first).await.unwrap();
    let west = Connection::connect(&second).await.unwrap();
    let topology = Topology::new(
        [Exchange {
            name: ALIAS.into(),
            durable: true,
            kind: ExchangeKind::Topic,
        }],
        KEYS.map(|name| Queue {
            name: name.into(),
            durable: true,
        }),
        KEYS.map(|key| Binding {
            queue: key.into(),
            exchange: ALIAS.into(),
            routing_key: key.into(),
        }),
    )
    .unwrap();
    for connection in [&east, &west] {
        connection.declare_topology(&topology).await.unwrap();
    }
    assert!(BrokerRegistry::new([("one", &east), ("one", &west)]).is_err());
    let registry = BrokerRegistry::new([("one", &east), ("two", &west)]).unwrap();
    assert!(
        registry
            .topic_publisher(BrokerScope::Named("missing"), &topology, route())
            .await
            .is_err()
    );
    let bindings = [("A", "one"), ("B", "two")];
    let scoped = registry
        .topic_publisher(
            BrokerScope::Tenants {
                bindings: &bindings,
                default: None,
            },
            &topology,
            route(),
        )
        .await
        .unwrap()
        .with_topic::<Order>(|order| {
            Topic::try_new(if order.number >= 10 { KEYS[1] } else { KEYS[0] }).unwrap()
        });
    let shared = registry
        .topic_publisher(
            BrokerScope::Tenants {
                bindings: &bindings,
                default: Some("two"),
            },
            &topology,
            route(),
        )
        .await
        .unwrap();
    let named = registry
        .topic_publisher(BrokerScope::Named("one"), &topology, route())
        .await
        .unwrap();
    drop(registry);
    assert_eq!(
        scoped.preflight_publish("one", Some("A")),
        Err(TransportError::Rejected)
    );
    assert_eq!(
        scoped.preflight_publish(ALIAS, None),
        Err(TransportError::Rejected)
    );

    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let mut local = handler(&mut builder, "local-orders");
    let mut remote = handler(&mut builder, "received-orders");
    builder.remote(ALIAS, scoped).unwrap();
    builder.route::<Order>("local-orders").unwrap();
    builder.route::<Order>(ALIAS).unwrap();
    let bus = builder.build();
    let mut a = Peer::new(
        &first,
        bus.receiving_endpoint("received-orders", origin("A"))
            .unwrap(),
    )
    .await;
    let mut b = Peer::new(
        &second,
        bus.receiving_endpoint("received-orders", origin("B"))
            .unwrap(),
    )
    .await;

    let order = Order {
        number: 11,
        claim: "B".into(),
    };
    assert!(matches!(
        bus.publish(&order, origin("one")).await,
        Err(BusError::Transport(TransportError::Rejected))
    ));
    assert!(local.try_recv().is_err());
    for (tenant, forged, number, key, peer) in [("A", "B", 11, 1, &mut a), ("B", "A", 2, 0, &mut b)]
    {
        let message = Order {
            number,
            claim: forged.into(),
        };
        let mut options = DeliveryOptions::default();
        options.headers.insert("tenant".into(), Some(forged.into()));
        bus.publish_with_delivery_options(&message, origin(tenant), &options)
            .await
            .unwrap();
        let id = peer.deliver(key).await;
        let expected = Effect {
            id,
            order: message,
            tenant: tenant.into(),
            header: Some(forged.into()),
        };
        assert_eq!(local.try_recv().unwrap(), expected);
        assert_eq!(remote.try_recv().unwrap(), expected);
    }

    // Explicit keys bypass both the typed selector and local fanout.
    bus.broadcast_to_topic(ALIAS, KEYS[0], &order, origin("A"), Default::default())
        .await
        .unwrap();
    let id = a.deliver(0).await;
    assert_eq!(remote.try_recv().unwrap().id, id);
    assert!(local.try_recv().is_err());
    for (publisher, tenant, peer) in [
        (&named, Some("B"), &mut a),
        (&shared, Some("unknown"), &mut b),
    ] {
        let envelope = Envelope::encode(&order).unwrap();
        publisher
            .publish_scoped(ALIAS, tenant, &envelope)
            .await
            .unwrap();
        assert_eq!(peer.deliver(0).await, envelope.id());
        assert_eq!(remote.try_recv().unwrap().id, envelope.id());
    }
    let plain = Envelope::encode(&order).unwrap();
    shared.publish(ALIAS, &plain).await.unwrap();
    assert_eq!(b.deliver(0).await, plain.id());
    assert_eq!(remote.try_recv().unwrap().id, plain.id());
    east.close().await.unwrap();
    assert!(
        shared
            .publish_scoped(ALIAS, Some("A"), &plain)
            .await
            .is_err()
    );
    bus.publish(&order, origin("B")).await.unwrap();
    let id = b.deliver(1).await;
    let last = local.try_recv().unwrap();
    assert_eq!(last.id, id);
    assert_eq!(last.tenant, "B");
    assert_eq!(remote.try_recv().unwrap(), last);
    assert!(local.try_recv().is_err() && remote.try_recv().is_err());
    a.finish().await;
    b.finish().await;
    west.close().await.unwrap();
}
