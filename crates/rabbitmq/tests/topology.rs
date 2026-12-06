//! Explicit topology validation and disposable local-broker routing regressions.
#![allow(clippy::unwrap_used)]

use std::error::Error;
use std::time::Duration;

use lapin::options::{
    ExchangeDeclareOptions, ExchangeDeleteOptions, QueueBindOptions, QueueDeclareOptions,
    QueueDeleteOptions,
};
use lapin::types::FieldTable;
use lapin::{Connection as AmqpConnection, ConnectionProperties};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_rabbitmq::{
    Binding, Connection, DeadLetter, Exchange, ExchangeBinding, ExchangeKind, ManagedResource,
    Queue, QueueKind, QueueOptions, Requeue, Route, Topology, TopologyOptions,
};
use serde::{Deserialize, Serialize};

fn exchange(name: &str, kind: ExchangeKind) -> Exchange {
    Exchange {
        name: name.into(),
        kind,
        durable: true,
    }
}
fn queue(name: &str) -> Queue {
    Queue {
        name: name.into(),
        durable: true,
    }
}
fn binding(exchange: &str, queue: &str, key: &str) -> Binding {
    Binding {
        exchange: exchange.into(),
        queue: queue.into(),
        routing_key: key.into(),
    }
}

#[tokio::test]
#[ignore = "requires a disposable same-vhost RabbitMQ fixture"]
async fn identifier_prefix_scopes_routes_bindings_dead_letters_and_idle_removal()
-> Result<(), Box<dyn Error>> {
    let admin = Connection::connect(&std::env::var("RADDLE_RABBITMQ_TEST_URI")?).await?;
    let application = Connection::connect(&std::env::var("RADDLE_RABBITMQ_APP_URI")?).await?;
    let left = application.with_identifier_prefix("raddle-owned-left")?;
    let right = application.with_identifier_prefix("raddle-owned-right")?;
    let external = Topology::new(
        [exchange("operator-dlx", ExchangeKind::Direct)],
        [queue("incoming"), queue("operator-dead")],
        [binding("operator-dlx", "operator-dead", "terminal")],
    )?;
    admin.declare_topology(&external).await?;
    let plan = Topology::new_with_options(
        [
            exchange("orders", ExchangeKind::Topic),
            exchange("work", ExchangeKind::Direct),
            exchange("local-dlx", ExchangeKind::Direct),
        ],
        [
            queue("incoming"),
            queue("dead"),
            queue("external-source"),
            queue("default-source"),
        ],
        [
            binding("work", "incoming", "order.created"),
            binding("local-dlx", "dead", "terminal"),
        ],
        TopologyOptions {
            exchange_bindings: vec![ExchangeBinding {
                source: "orders".into(),
                destination: "work".into(),
                routing_key: "order.*".into(),
            }],
            queues: [
                (
                    "incoming".into(),
                    QueueOptions {
                        dead_letter: Some(DeadLetter {
                            exchange: "local-dlx".into(),
                            routing_key: Some("terminal".into()),
                        }),
                        ..Default::default()
                    },
                ),
                (
                    "external-source".into(),
                    QueueOptions {
                        dead_letter: Some(DeadLetter {
                            exchange: "operator-dlx".into(),
                            routing_key: Some("terminal".into()),
                        }),
                        ..Default::default()
                    },
                ),
                (
                    "default-source".into(),
                    QueueOptions {
                        dead_letter: Some(DeadLetter {
                            exchange: "".into(),
                            routing_key: Some("dead".into()),
                        }),
                        ..Default::default()
                    },
                ),
            ]
            .into(),
            external_exchanges: vec!["operator-dlx".into()],
            ..Default::default()
        },
    )?;
    let collision = Topology::new_with_options(
        [],
        [queue("incoming")],
        [],
        TopologyOptions {
            external_queues: vec!["raddle-owned-left-incoming".into()],
            ..Default::default()
        },
    )?;
    assert!(matches!(
        left.declare_topology(&collision).await,
        Err(raddle_rabbitmq::Error::Invalid(_))
    ));
    assert!(matches!(
        left.remove_idle(&collision, ManagedResource::Queue("incoming"))
            .await,
        Err(raddle_rabbitmq::Error::Invalid(_))
    ));
    left.declare_topology(&plan).await?;
    left.declare_topology(&plan).await?;
    right.declare_topology(&plan).await?;
    let routes = || {
        [
            Route {
                alias: "event".into(),
                exchange: "orders".into(),
                routing_key: "order.created".into(),
            },
            Route {
                alias: "direct".into(),
                exchange: "".into(),
                routing_key: "incoming".into(),
            },
            Route {
                alias: "external".into(),
                exchange: "".into(),
                routing_key: "external-source".into(),
            },
            Route {
                alias: "default".into(),
                exchange: "".into(),
                routing_key: "default-source".into(),
            },
        ]
    };
    let left_sender = left.publisher(routes()).await?;
    let right_sender = right.publisher(routes()).await?;
    let mut left_listener = left.receiver("incoming", 1).await?;
    let mut right_listener = right.receiver("incoming", 1).await?;
    let mut left_dead = left.receiver("dead", 1).await?;
    let mut external_source = left.receiver("external-source", 1).await?;
    let mut default_source = left.receiver("default-source", 1).await?;
    let mut operator_dead = admin.receiver("operator-dead", 1).await?;
    let mut sentinel = admin.receiver("incoming", 1).await?;
    let [this_order, external_order, sibling_order, default_order] =
        [(); 4].map(|()| Envelope::encode(&Probe).unwrap());
    let wait = Duration::from_secs(5);
    let quiet = Duration::from_millis(250);

    left_sender.publish("event", &this_order).await?;
    let mut held = left_listener
        .receive(wait)
        .await?
        .ok_or("prefixed binding missed")?;
    assert_eq!(held.decode()?.id(), this_order.id());
    held.reject(Requeue::No).await?;
    let mut moved = left_dead
        .receive(wait)
        .await?
        .ok_or("prefixed DLX missed")?;
    assert_eq!(moved.decode()?.id(), this_order.id());
    moved.complete().await?;
    assert!(right_listener.receive(quiet).await?.is_none());
    assert!(sentinel.receive(quiet).await?.is_none());

    left_sender.publish("default", &default_order).await?;
    let mut held = default_source
        .receive(wait)
        .await?
        .ok_or("default DLX source missed")?;
    held.reject(Requeue::No).await?;
    let mut moved = left_dead
        .receive(wait)
        .await?
        .ok_or("default DLX queue name missed")?;
    assert_eq!(moved.decode()?.id(), default_order.id());
    moved.complete().await?;

    left_sender.publish("external", &external_order).await?;
    let mut held = external_source
        .receive(wait)
        .await?
        .ok_or("prefixed default route missed")?;
    held.reject(Requeue::No).await?;
    let mut moved = operator_dead
        .receive(wait)
        .await?
        .ok_or("literal external DLX missed")?;
    assert_eq!(moved.decode()?.id(), external_order.id());
    moved.complete().await?;
    assert!(matches!(
        left.remove_idle(&plan, ManagedResource::Exchange("operator-dlx"))
            .await,
        Err(raddle_rabbitmq::Error::Invalid(_))
    ));

    left_listener.close().await?;
    left.remove_idle(&plan, ManagedResource::Queue("incoming"))
        .await?;
    assert!(matches!(
        left_sender.publish("direct", &this_order).await,
        Err(TransportError::Rejected)
    ));
    right_sender.publish("direct", &sibling_order).await?;
    let mut remaining = right_listener
        .receive(wait)
        .await?
        .ok_or("sibling queue removed")?;
    assert_eq!(remaining.decode()?.id(), sibling_order.id());
    remaining.complete().await?;
    assert!(sentinel.receive(quiet).await?.is_none());
    right_listener.close().await?;
    left_dead.close().await?;
    external_source.close().await?;
    default_source.close().await?;
    operator_dead.close().await?;
    sentinel.close().await?;
    left_sender.close().await?;
    right_sender.close().await?;
    application.close().await?;
    admin.close().await?;
    println!(
        "same logical plan in two prefixes routed, dead-lettered and removed only within the selected prefix; literal operator resources survived"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires one disposable RabbitMQ with two separately authorized loopback vhosts"]
async fn same_names_in_two_vhosts_keep_delivery_and_reopen_isolated() -> Result<(), Box<dyn Error>>
{
    let left_uri = std::env::var("RADDLE_RABBITMQ_LEFT_VHOST_URI")?;
    let right_uri = std::env::var("RADDLE_RABBITMQ_RIGHT_VHOST_URI")?;
    let mut left_on_right = url::Url::parse(&left_uri)?;
    let right_url = url::Url::parse(&right_uri)?;
    assert_eq!(left_on_right.scheme(), "amqp");
    assert_eq!(left_on_right.host_str(), Some("127.0.0.1"));
    assert_eq!(left_on_right.host(), right_url.host());
    assert_eq!(left_on_right.port(), right_url.port());
    assert_ne!(left_on_right.path(), right_url.path());
    assert_ne!(left_on_right.username(), right_url.username());
    left_on_right.set_path(right_url.path());
    assert!(matches!(
        Connection::connect(left_on_right.as_str()).await,
        Err(raddle_rabbitmq::Error::Broker)
    ));

    let left = Connection::connect(&left_uri).await?;
    let right = Connection::connect(&right_uri).await?;
    let id = uuid::Uuid::new_v4().simple();
    let source = format!("raddle-owned-source-{id}");
    let topic = format!("raddle-owned-topic-{id}");
    let topology = Topology::new(
        vec![exchange(&topic, ExchangeKind::Direct)],
        vec![queue(&source)],
        vec![binding(&topic, &source, "work")],
    )?;
    left.declare_topology(&topology).await?;
    right.declare_topology(&topology).await?;
    let route = || {
        [Route {
            alias: "input".into(),
            exchange: topic.clone(),
            routing_key: "work".into(),
        }]
    };
    let left_sender = left.publisher(route()).await?;
    let right_sender = right.publisher(route()).await?;
    let left_input = Envelope::encode(&Probe)?.with_header("tenant".into(), "right".into())?;
    let right_input = Envelope::encode(&Probe)?;
    let mut left_listener = left.receiver(&source, 1).await?;
    let mut right_listener = right.receiver(&source, 1).await?;
    left_sender.publish("input", &left_input).await?;
    assert!(
        right_listener
            .receive(Duration::from_millis(250))
            .await?
            .is_none()
    );
    let held = left_listener
        .receive(Duration::from_secs(5))
        .await?
        .ok_or("left original missing")?;
    assert_eq!(held.decode()?.id(), left_input.id());
    drop(held);
    left_listener.close().await?;
    left_sender.close().await?;
    left.close().await?;

    right_sender.publish("input", &right_input).await?;
    let mut neighbor = right_listener
        .receive(Duration::from_secs(5))
        .await?
        .ok_or("right original missing")?;
    assert_eq!(neighbor.decode()?.id(), right_input.id());
    neighbor.complete().await?;
    let reopened = Connection::connect(&left_uri).await?;
    let mut successor = reopened.receiver(&source, 1).await?;
    let mut original = successor
        .receive(Duration::from_secs(5))
        .await?
        .ok_or("left original lost after reopen")?;
    assert_eq!(original.decode()?.id(), left_input.id());
    original.complete().await?;
    assert!(
        right_listener
            .receive(Duration::from_millis(250))
            .await?
            .is_none()
    );
    successor.close().await?;
    reopened.close().await?;
    right_listener.close().await?;
    right_sender.close().await?;
    right.close().await?;
    println!(
        "identically named routes stayed vhost-local; broker refused cross-vhost credentials; held original reopened only in its configured vhost"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable RabbitMQ with separate application and fixture-admin users"]
async fn idle_removal_only_affects_the_explicit_owned_resources() -> Result<(), Box<dyn Error>> {
    let admin = AmqpConnection::connect(
        &std::env::var("RADDLE_RABBITMQ_TEST_URI")?,
        ConnectionProperties::default(),
    )
    .await?;
    let operator = admin.create_channel().await?;
    let application = Connection::connect(&std::env::var("RADDLE_RABBITMQ_APP_URI")?).await?;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let first_queue = format!("raddle-owned-first-queue-{suffix}");
    let first_exchange = format!("raddle-owned-first-exchange-{suffix}");
    let second_queue = format!("raddle-owned-second-queue-{suffix}");
    let second_exchange = format!("raddle-owned-second-exchange-{suffix}");
    let external_queue = format!("raddle-external-queue-{suffix}");
    let external_exchange = format!("raddle-external-exchange-{suffix}");
    operator
        .queue_declare(
            external_queue.clone().into(),
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    operator
        .exchange_declare(
            external_exchange.clone().into(),
            lapin::ExchangeKind::Direct,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    operator
        .queue_bind(
            external_queue.clone().into(),
            external_exchange.clone().into(),
            "work".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;

    let first = Topology::new_with_options(
        vec![exchange(&first_exchange, ExchangeKind::Direct)],
        vec![queue(&first_queue)],
        vec![binding(&first_exchange, &first_queue, "work")],
        TopologyOptions {
            external_queues: vec![external_queue.clone()],
            external_exchanges: vec![external_exchange.clone()],
            ..Default::default()
        },
    )?;
    let second = Topology::new(
        vec![exchange(&second_exchange, ExchangeKind::Direct)],
        vec![queue(&second_queue)],
        vec![binding(&second_exchange, &second_queue, "work")],
    )?;
    application.declare_topology(&first).await?;
    application.declare_topology(&second).await?;
    for resource in [
        ManagedResource::Queue(&external_queue),
        ManagedResource::Exchange(&external_exchange),
        ManagedResource::Queue(&second_queue),
        ManagedResource::Exchange(&second_exchange),
    ] {
        assert!(matches!(
            application.remove_idle(&first, resource).await,
            Err(raddle_rabbitmq::Error::Invalid(_))
        ));
    }
    let publisher = application
        .publisher([
            Route {
                alias: "first".into(),
                exchange: first_exchange.clone(),
                routing_key: "work".into(),
            },
            Route {
                alias: "second".into(),
                exchange: second_exchange.clone(),
                routing_key: "work".into(),
            },
            Route {
                alias: "external".into(),
                exchange: external_exchange.clone(),
                routing_key: "work".into(),
            },
        ])
        .await?;
    let original = Envelope::encode(&Probe)?;
    publisher.publish("first", &original).await?;
    assert!(matches!(
        application
            .remove_idle(&first, ManagedResource::Queue(&first_queue))
            .await,
        Err(raddle_rabbitmq::Error::Broker)
    ));
    assert!(matches!(
        application
            .remove_idle(&first, ManagedResource::Exchange(&first_exchange))
            .await,
        Err(raddle_rabbitmq::Error::Broker)
    ));
    let mut worker = application.receiver(&first_queue, 1).await?;
    let mut held = worker
        .receive(Duration::from_secs(5))
        .await?
        .ok_or("missing original")?;
    assert_eq!(held.decode()?.id(), original.id());
    held.complete().await?;
    assert!(matches!(
        application
            .remove_idle(&first, ManagedResource::Queue(&first_queue))
            .await,
        Err(raddle_rabbitmq::Error::Broker)
    ));
    worker.close().await?;
    application
        .remove_idle(&first, ManagedResource::Queue(&first_queue))
        .await?;
    application
        .remove_idle(&first, ManagedResource::Exchange(&first_exchange))
        .await?;

    let absent_queue = admin.create_channel().await?;
    assert!(
        absent_queue
            .queue_declare(
                first_queue.into(),
                QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
                FieldTable::default()
            )
            .await
            .is_err()
    );
    let absent_exchange = admin.create_channel().await?;
    assert!(
        absent_exchange
            .exchange_declare(
                first_exchange.into(),
                lapin::ExchangeKind::Direct,
                ExchangeDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
                FieldTable::default()
            )
            .await
            .is_err()
    );
    for (route, queue) in [("second", second_queue), ("external", external_queue)] {
        publisher.publish(route, &original).await?;
        let remaining = operator
            .basic_get(queue.into(), Default::default())
            .await?
            .ok_or("neighbor lost")?;
        assert_eq!(
            Envelope::from_slice(&remaining.delivery.data, Default::default())?.id(),
            original.id()
        );
        remaining.ack(Default::default()).await?;
    }
    publisher.close().await?;
    application.close().await?;
    admin.close(200, "done".into()).await?;
    println!(
        "scoped application removed only its idle queue and exchange; populated, active, bound, other-prefix and external controls retained custody"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable RabbitMQ fixture with separately scoped application and fixture-admin users"]
async fn typed_queue_arguments_exchange_chain_and_externally_owned_objects()
-> Result<(), Box<dyn Error>> {
    let admin = AmqpConnection::connect(
        &std::env::var("RADDLE_RABBITMQ_TEST_URI")?,
        ConnectionProperties::default(),
    )
    .await?;
    let operator = admin.create_channel().await?;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let operator_exchange = format!("raddle-external-dead-{suffix}");
    let operator_queue = format!("raddle-external-audit-{suffix}");
    operator
        .exchange_declare(
            operator_exchange.clone().into(),
            lapin::ExchangeKind::Direct,
            ExchangeDeclareOptions::default(),
            FieldTable::default(),
        )
        .await?;
    operator
        .queue_declare(
            operator_queue.clone().into(),
            QueueDeclareOptions {
                durable: true,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await?;
    operator
        .queue_bind(
            operator_queue.clone().into(),
            operator_exchange.clone().into(),
            "terminal".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;
    let owned = |kind: &str| format!("raddle-owned-{kind}-{suffix}");
    let ingress = owned("ingress");
    let routing = owned("routing");
    let orders = owned("quorum");
    let stream = owned("stream");
    let control = owned("classic");
    let plan = |limit| {
        Topology::new_with_options(
            [
                exchange(&ingress, ExchangeKind::Topic),
                exchange(&routing, ExchangeKind::Direct),
            ],
            [queue(&orders), queue(&stream), queue(&control)],
            [
                binding(&routing, &orders, "market.order"),
                binding(&routing, &stream, "retain"),
            ],
            TopologyOptions {
                default_queue_kind: Some(QueueKind::Quorum),
                queues: [
                    (
                        orders.clone(),
                        QueueOptions {
                            delivery_limit: Some(limit),
                            dead_letter: Some(DeadLetter {
                                exchange: operator_exchange.clone(),
                                routing_key: Some("terminal".into()),
                            }),
                            ..QueueOptions::default()
                        },
                    ),
                    (
                        stream.clone(),
                        QueueOptions {
                            kind: Some(QueueKind::Stream),
                            ..QueueOptions::default()
                        },
                    ),
                    (
                        control.clone(),
                        QueueOptions {
                            kind: Some(QueueKind::Classic),
                            ..QueueOptions::default()
                        },
                    ),
                ]
                .into(),
                exchange_bindings: vec![ExchangeBinding {
                    source: ingress.clone(),
                    destination: routing.clone(),
                    routing_key: "market.*".into(),
                }],
                external_queues: vec![
                    operator_queue.clone(),
                    format!("raddle-external-missing-{suffix}"),
                ],
                external_exchanges: vec![operator_exchange.clone()],
            },
        )
    };
    let connection = Connection::connect(&std::env::var("RADDLE_RABBITMQ_APP_URI")?).await?;
    let configured = plan(25)?;
    connection.declare_topology(&configured).await?;
    connection.declare_topology(&configured).await?;
    assert!(connection.declare_topology(&plan(26)?).await.is_err());
    let publisher = connection
        .publisher([
            Route {
                alias: "orders".into(),
                exchange: ingress.clone(),
                routing_key: "market.order".into(),
            },
            Route {
                alias: "wrong".into(),
                exchange: ingress,
                routing_key: "other.order".into(),
            },
            Route {
                alias: "archive".into(),
                exchange: routing,
                routing_key: "retain".into(),
            },
        ])
        .await?;
    let mut source = connection.receiver(&orders, 1).await?;
    let mut control = connection.receiver(&operator_queue, 1).await?;
    let original = Envelope::encode(&Probe)?;
    assert_eq!(
        publisher.publish("wrong", &original).await,
        Err(TransportError::Rejected)
    );
    publisher.publish("orders", &original).await?;
    let mut delivery = source.receive(Duration::from_secs(5)).await?.unwrap();
    assert_eq!(delivery.decode()?.id(), original.id());
    delivery.reject(Requeue::No).await?;
    let mut terminal = control.receive(Duration::from_secs(5)).await?.unwrap();
    assert_eq!(terminal.decode()?.id(), original.id());
    terminal.complete().await?;
    publisher.publish("archive", &original).await?;
    source.close().await?;
    control.close().await?;
    publisher.close().await?;
    connection.close().await?;
    operator.close(200, "complete".into()).await?;
    admin.close(200, "complete".into()).await?;
    println!(
        "topology_suffix={suffix}: managed E2E routing, confirmed stream publish, external DLX/queue received the original, identical redeclare accepted and quorum drift refused"
    );
    Ok(())
}

#[test]
fn validation_rejects_invalid_names_duplicates_references_and_keys() {
    for name in [
        "",
        "amq.reserved",
        "contains space",
        "bad\nname",
        "ü",
        &"a".repeat(256),
    ] {
        assert!(Topology::new([exchange(name, ExchangeKind::Direct)], [], []).is_err());
        assert!(Topology::new([], [queue(name)], []).is_err());
    }
    assert!(Topology::new([], [], []).is_err());
    assert!(
        Topology::new(
            [
                exchange("same", ExchangeKind::Direct),
                exchange("same", ExchangeKind::Topic)
            ],
            [],
            []
        )
        .is_err()
    );
    assert!(Topology::new([], [queue("same"), queue("same")], []).is_err());
    assert!(
        Topology::new(
            [exchange("e", ExchangeKind::Direct)],
            [queue("q")],
            [binding("absent", "q", "key")]
        )
        .is_err()
    );
    assert!(
        Topology::new(
            [exchange("e", ExchangeKind::Direct)],
            [queue("q")],
            [binding("e", "absent", "key")]
        )
        .is_err()
    );
    assert!(
        Topology::new(
            [exchange("e", ExchangeKind::Direct)],
            [queue("q")],
            [binding("e", "q", "key"), binding("e", "q", "key")]
        )
        .is_err()
    );
    for (kind, bad_keys) in [
        (ExchangeKind::Direct, vec!["*", "#", "bad space"]),
        (ExchangeKind::Fanout, vec!["ignored-but-misleading"]),
        (ExchangeKind::Topic, vec!["", "a..b", "foo*", "a.#b", "a."]),
    ] {
        for key in bad_keys {
            assert!(
                Topology::new(
                    [exchange("e", kind)],
                    [queue("q")],
                    [binding("e", "q", key)]
                )
                .is_err()
            );
        }
    }
    assert!(
        Topology::new(
            [exchange("e", ExchangeKind::Topic)],
            [queue("q")],
            [binding("e", "q", &"a".repeat(256))]
        )
        .is_err()
    );
    for (kind, key) in [
        (ExchangeKind::Direct, ""),
        (ExchangeKind::Fanout, ""),
        (ExchangeKind::Topic, "orders.*.#"),
    ] {
        assert!(
            Topology::new(
                [exchange("e", kind)],
                [queue("q")],
                [binding("e", "q", key)]
            )
            .is_ok()
        );
    }
}

#[test]
fn declaration_bound_is_global_and_unbounded_input_is_cut_off() {
    assert!(Topology::new([], (0..256).map(|i| queue(&format!("q-{i}"))), []).is_ok());
    assert!(
        Topology::new(
            [exchange("e", ExchangeKind::Direct)],
            (0..256).map(|i| queue(&format!("q-{i}"))),
            []
        )
        .is_err()
    );
    assert!(Topology::new([], (0..).map(|i| queue(&format!("q-{i}"))), []).is_err());
}

#[derive(Serialize, Deserialize)]
struct Probe;
impl WireMessage for Probe {
    const NAME: &'static str = "test.topology";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires RADDLE_RABBITMQ_TEST_URI for a disposable loopback broker"]
async fn declares_idempotently_routes_all_kinds_and_returns_unroutable()
-> Result<(), Box<dyn Error>> {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI")?;
    let connection = Connection::connect(&uri).await?;
    let admin = AmqpConnection::connect(&uri, ConnectionProperties::default()).await?;
    let channel = admin.create_channel().await?;
    let prefix = format!("raddle-topology-{}", uuid::Uuid::new_v4());
    let kinds = [
        ExchangeKind::Direct,
        ExchangeKind::Fanout,
        ExchangeKind::Topic,
    ];
    let exchanges: Vec<_> = kinds
        .into_iter()
        .enumerate()
        .map(|(i, kind)| exchange(&format!("{prefix}-e{i}"), kind))
        .collect();
    let queues: Vec<_> = (0..3).map(|i| queue(&format!("{prefix}-q{i}"))).collect();
    let keys = ["orders.created", "", "orders.*"];
    let bindings: Vec<_> = (0..3)
        .map(|i| binding(&exchanges[i].name, &queues[i].name, keys[i]))
        .collect();
    let topology = Topology::new(exchanges.clone(), queues.clone(), bindings)?;
    let result = async {
        connection.declare_topology(&topology).await?;
        connection.declare_topology(&topology).await?;
        let incompatible_exchange = Topology::new(
            [Exchange {
                durable: false,
                ..exchanges[0].clone()
            }],
            [],
            [],
        )?;
        if connection
            .declare_topology(&incompatible_exchange)
            .await
            .is_ok()
        {
            return Err("incompatible exchange durability was silently accepted".into());
        }
        let incompatible_queue = Topology::new(
            [],
            [Queue {
                durable: false,
                ..queues[0].clone()
            }],
            [],
        )?;
        if connection
            .declare_topology(&incompatible_queue)
            .await
            .is_ok()
        {
            return Err("incompatible queue durability was silently accepted".into());
        }
        connection.declare_topology(&topology).await?;
        for i in 0..3 {
            let publisher = connection
                .publisher([
                    Route {
                        alias: "matching".into(),
                        exchange: exchanges[i].name.clone(),
                        routing_key: "orders.created".into(),
                    },
                    Route {
                        alias: "other".into(),
                        exchange: exchanges[i].name.clone(),
                        routing_key: "inventory.created".into(),
                    },
                ])
                .await?;
            let message = Envelope::encode(&Probe)?;
            publisher.publish("matching", &message).await?;
            let mut receiver = connection.receiver(&queues[i].name, 1).await?;
            let mut delivery = receiver
                .receive(Duration::from_secs(5))
                .await?
                .ok_or("missing matched delivery")?;
            if delivery.decode()?.id() != message.id() {
                return Err("wrong routed message".into());
            }
            delivery.complete().await?;
            let other = publisher.publish("other", &message).await;
            if i == 1 {
                other?;
                let mut delivery = receiver
                    .receive(Duration::from_secs(5))
                    .await?
                    .ok_or("fanout did not route arbitrary key")?;
                delivery.complete().await?;
            } else if other != Err(TransportError::Rejected) {
                return Err("mandatory unroutable publication was not rejected".into());
            }
            if receiver.receive(Duration::from_millis(20)).await?.is_some() {
                return Err("duplicate declaration duplicated routing".into());
            }
            receiver.close().await?;
            publisher.close().await?;
        }
        Ok::<_, Box<dyn Error>>(())
    }
    .await;
    let mut cleanup_error = None;
    for queue in queues {
        if let Err(error) = channel
            .queue_delete(queue.name.into(), QueueDeleteOptions::default())
            .await
        {
            cleanup_error = Some(error);
        }
    }
    for exchange in exchanges {
        if let Err(error) = channel
            .exchange_delete(exchange.name.into(), ExchangeDeleteOptions::default())
            .await
        {
            cleanup_error = Some(error);
        }
    }
    let adapter_close = connection.close().await;
    let admin_close = admin.close(200, "finished".into()).await;
    result?;
    if let Some(error) = cleanup_error {
        return Err(error.into());
    }
    adapter_close?;
    admin_close?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires RADDLE_RABBITMQ_TEST_URI for a disposable loopback broker"]
async fn invalid_plan_has_no_broker_side_effects() -> Result<(), Box<dyn Error>> {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI")?;
    let name = format!("raddle-invalid-plan-{}", uuid::Uuid::new_v4());
    // An invalid late binding rejects the whole plan, not just that binding.
    assert!(
        Topology::new(
            [exchange(&name, ExchangeKind::Direct)],
            [],
            [binding(&name, "undeclared", "key")]
        )
        .is_err()
    );
    let admin = AmqpConnection::connect(&uri, ConnectionProperties::default()).await?;
    let channel = admin.create_channel().await?;
    let exists = channel
        .exchange_declare(
            name.clone().into(),
            lapin::ExchangeKind::Direct,
            ExchangeDeclareOptions {
                passive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await;
    if exists.is_ok() {
        channel
            .exchange_delete(name.into(), ExchangeDeleteOptions::default())
            .await?;
    }
    admin.close(200, "finished".into()).await?;
    if exists.is_ok() {
        return Err("invalid topology created an exchange".into());
    }
    Ok(())
}
