//! Offline public API checks and separately gated SQL Server custody execution.
#![allow(clippy::unwrap_used)]

use std::{net::SocketAddr, time::Duration};

use chrono::{TimeDelta, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_sqlserver::storage::{Delivery, Disposition, Error, Lane, Layout, Store};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);
const DATABASE: &str = "raddle_native_storage_test";

#[derive(Serialize, Deserialize)]
struct Recorded(u32);

impl WireMessage for Recorded {
    const NAME: &'static str = "storage.recorded";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn queue_publication_requires_the_bound_destination_and_trusted_tenant() {
    async fn no_connection() -> Result<Client<Compat<TcpStream>>, Error> {
        panic!("unauthorized publication opened a connection")
    }
    let store = Store::new(no_connection, DATABASE, "storage", WAIT).unwrap();
    let publisher = store.queue_publisher("north", "sender", "orders").unwrap();
    let envelope = Envelope::encode(&Recorded(1)).unwrap();
    assert_eq!(publisher.preflight_publish("orders", Some("north")), Ok(()));
    for (target, tenant) in [
        ("orders", None),
        ("orders", Some("south")),
        ("orders", Some("North")),
        ("unregistered", Some("north")),
    ] {
        assert_eq!(
            publisher.preflight_publish(target, tenant),
            Err(TransportError::Rejected)
        );
        assert_eq!(
            publisher.publish_scoped(target, tenant, &envelope).await,
            Err(TransportError::Rejected)
        );
    }
    assert_eq!(
        publisher.publish("orders", &envelope).await,
        Err(TransportError::Rejected)
    );

    let offline = Store::new(
        || async { Err::<Client<Compat<TcpStream>>, _>(Error::Timeout) },
        DATABASE,
        "storage",
        WAIT,
    )
    .unwrap();
    assert_eq!(
        offline
            .queue_publisher("north", "sender", "orders")
            .unwrap()
            .publish_scoped("orders", Some("north"), &envelope)
            .await,
        Err(TransportError::Transient)
    );
}

#[tokio::test]
async fn invalid_configuration_is_local_and_unavailable_store_confirms_no_transaction() {
    async fn unreachable() -> Result<Client<Compat<TcpStream>>, Error> {
        panic!("invalid configuration attempted to connect")
    }
    assert!(matches!(
        Store::new(unreachable, "unexpected.database", "storage", WAIT),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        Store::new(unreachable, DATABASE, "bad]schema", WAIT),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        Store::new(unreachable, DATABASE, "storage", Duration::ZERO),
        Err(Error::Invalid(_))
    ));
    let guarded = Store::new(unreachable, DATABASE, "storage", WAIT).unwrap();
    let publisher = guarded
        .queue_publisher("north", "sender", "orders")
        .unwrap();
    assert_eq!(
        publisher
            .publish("unregistered", &Envelope::encode(&Recorded(1)).unwrap())
            .await,
        Err(TransportError::Rejected)
    );
    assert!(matches!(
        guarded
            .transaction("", |_| Box::pin(async { Ok(()) }))
            .await,
        Err(Error::Invalid(_))
    ));
    let offline = Store::new(
        || async { Err::<Client<Compat<TcpStream>>, _>(Error::WrongSession) },
        DATABASE,
        "storage",
        WAIT,
    )
    .unwrap();
    assert!(matches!(
        offline.provision(Layout::Sequential).await,
        Err(Error::WrongSession)
    ));
    assert!(matches!(
        offline
            .transaction::<()>("north", |_| Box::pin(async {
                panic!("failed connection attempted to run business work")
            }))
            .await,
        Err(Error::WrongSession)
    ));
}

#[tokio::test]
#[ignore = "requires explicitly approved SQL Server 2025 loopback fixture and disposable database"]
async fn storage_upgrades_live_backlog_and_keeps_transactions_queue_saga_and_events_isolated() {
    let config =
        Config::from_ado_string(&std::env::var("RADDLE_NATIVE_SQLSERVER_TEST_CONNECTION").unwrap())
            .unwrap();
    let address: SocketAddr = config.get_addr().parse().unwrap();
    assert!(address.ip().is_loopback());
    let connect = || {
        let config = config.clone();
        async move {
            let tcp = TcpStream::connect(address)
                .await
                .map_err(|_| Error::WrongSession)?;
            Client::connect(config, tcp.compat_write())
                .await
                .map_err(Error::from)
        }
    };
    let mut check = connect().await.unwrap();
    let product = check
        .simple_query("SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int), DB_NAME()")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(product.get::<i32, _>(0), Some(17));
    assert_eq!(product.get::<&str, _>(1), Some(DATABASE));
    drop(check);
    let schema = format!("storage_{}", Uuid::new_v4().simple());
    let store = Store::new(connect, DATABASE, &schema, WAIT).unwrap();
    store.provision(Layout::Compatibility).await.unwrap();
    {
        let (ready, entered) = tokio::sync::oneshot::channel();
        let abandoned = store.transaction::<()>("north", move |mut scope| {
            Box::pin(async move {
                scope
                    .save_document("orders", "uncommitted", None, &json!({"state": "pending"}))
                    .await?;
                ready.send(()).unwrap();
                std::future::pending().await
            })
        });
        tokio::pin!(abandoned);
        tokio::select! {
            ready = entered => ready.unwrap(),
            result = &mut abandoned => panic!("transaction finished before disconnection: {result:?}"),
        }
    }
    store
        .transaction("north", |mut scope| {
            Box::pin(async move {
                assert!(
                    scope
                        .load_document::<serde_json::Value>("orders", "uncommitted")
                        .await?
                        .is_none()
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    let now = Utc::now();
    let due = now + TimeDelta::minutes(1);
    let m1 = Envelope::encode(&Recorded(1)).unwrap();
    let m2 = Envelope::encode(&Recorded(2)).unwrap();
    let ids = [m1.id(), m2.id()];
    let stream = Uuid::new_v4();
    let backlog = m1.clone();
    let state = store
        .transaction("north", move |mut scope| {
            Box::pin(async move {
                let booked = Delivery::new("app", Lane::Outbox, "orders", due)?;
                scope.stage(&booked, &m1).await?;
                scope.stage(&booked, &m2).await?;
                scope.append_events(stream, 0, &[backlog]).await?;
                scope
                    .save_document("orders", "order", None, &json!({"state": "booked"}))
                    .await?;
                scope
                    .save_saga("checkout", "String-Saga", None, &json!({"step": 1}))
                    .await
            })
        })
        .await
        .unwrap();
    store.provision(Layout::Sequential).await.unwrap();
    store.provision(Layout::Compatibility).await.unwrap();
    let neighbor = store
        .transaction("south", move |mut scope| {
            Box::pin(async move {
                assert!(scope.events(stream, 0, 8).await?.is_empty());
                scope
                    .process_one(Lane::Outbox, "orders", Layout::Sequential, due, |_, _| {
                        Box::pin(async { panic!("neighbor selected another tenant's delivery") })
                    })
                    .await
            })
        })
        .await
        .unwrap();
    assert!(neighbor.is_none());
    let early = store
        .transaction("north", move |mut scope| {
            Box::pin(async move {
                scope
                    .process_one(Lane::Outbox, "orders", Layout::Sequential, now, |_, _| {
                        Box::pin(async { panic!("not-due schedule became eligible") })
                    })
                    .await
            })
        })
        .await
        .unwrap();
    assert!(early.is_none());
    let rejected = store
        .transaction("north", move |mut scope| {
            Box::pin(async move {
                scope
                    .process_one(
                        Lane::Outbox,
                        "orders",
                        Layout::Sequential,
                        due,
                        |envelope, scope| {
                            Box::pin(async move {
                                let queue =
                                    Delivery::new("producer", Lane::Queue, "shipments", due)?;
                                scope.stage(&queue, &envelope).await?;
                                scope
                                    .complete_saga("checkout", "String-Saga", state)
                                    .await?;
                                Ok(Disposition::Dead("business-rejected".into()))
                            })
                        },
                    )
                    .await
            })
        })
        .await
        .unwrap();
    assert_eq!(rejected, Some(ids[0]));
    let second = store
        .transaction("north", move |mut scope| {
            Box::pin(async move {
                let queue = Delivery::new("producer", Lane::Queue, "shipments", due)?;
                let booked = Delivery::new("app", Lane::Outbox, "orders", due)?;
                let failed = scope.dead_letter(&booked, ids[0]).await?.unwrap();
                assert_eq!(failed.failure_code, "business-rejected");
                assert_eq!(failed.envelope.id(), ids[0]);
                assert_eq!(
                    scope
                        .load_saga::<serde_json::Value>("checkout", "String-Saga")
                        .await?
                        .unwrap()
                        .version,
                    state
                );
                assert!(
                    scope
                        .process_one(Lane::Queue, "shipments", Layout::Sequential, due, |_, _| {
                            Box::pin(async { panic!("failed output should have rolled back") })
                        })
                        .await?
                        .is_none()
                );
                assert_eq!(scope.events(stream, 0, 8).await?[0].envelope.id(), ids[0]);
                scope
                    .process_one(
                        Lane::Outbox,
                        "orders",
                        Layout::Sequential,
                        due,
                        move |envelope, scope| {
                            Box::pin(async move {
                                scope.stage(&queue, &envelope).await?;
                                Ok(Disposition::Complete)
                            })
                        },
                    )
                    .await
            })
        })
        .await
        .unwrap();
    assert_eq!(second, Some(ids[1]));
    let relayed = store
        .transaction("north", move |mut scope| {
            Box::pin(async move {
                let inbox = Delivery::new("wire", Lane::Inbox, "handler", due)?;
                scope
                    .process_one(
                        Lane::Queue,
                        "shipments",
                        Layout::Sequential,
                        due,
                        move |envelope, scope| {
                            Box::pin(async move {
                                scope.stage(&inbox, &envelope).await?;
                                Ok(Disposition::Complete)
                            })
                        },
                    )
                    .await
            })
        })
        .await
        .unwrap();
    assert_eq!(relayed, Some(ids[1]));
    let settled = store
        .transaction("north", move |mut scope| {
            Box::pin(async move {
                scope
                    .process_one(Lane::Inbox, "handler", Layout::Sequential, due, |_, _| {
                        Box::pin(async { Ok(Disposition::Complete) })
                    })
                    .await
            })
        })
        .await
        .unwrap();
    assert_eq!(settled, Some(ids[1]));
    store
        .transaction("north", move |mut scope| {
            Box::pin(async move {
                let first = scope
                    .project_events("audit", stream, 8, |event, scope| {
                        Box::pin(async move {
                            let outgoing =
                                Delivery::new("audit", Lane::Outbox, "event-audit", now)?;
                            scope.stage(&outgoing, &event.envelope).await?;
                            Ok(())
                        })
                    })
                    .await?;
                assert_eq!((first.before, first.through, first.applied), (0, 1, 1));
                let repeated = scope
                    .project_events("audit", stream, 8, |_, _| {
                        Box::pin(async { panic!("committed projection replayed its side effects") })
                    })
                    .await?;
                assert_eq!(repeated.applied, 0);
                Ok(())
            })
        })
        .await
        .unwrap();
    // Fixture scopes own these generated tables and schema only.
    let mut client = connect().await.unwrap();
    client.simple_query(format!(
        "DROP TABLE [{schema}].[raddle_event_checkpoints], [{schema}].[raddle_events], [{schema}].[raddle_event_streams], [{schema}].[raddle_sagas],
             [{schema}].[raddle_documents], [{schema}].[raddle_custody], [{schema}].[raddle_storage_migrations];
         DROP SCHEMA [{schema}];"
    )).await.unwrap().into_results().await.unwrap();
}

#[tokio::test]
#[ignore = "requires explicitly approved SQL Server 2025 loopback fixture and disposable database"]
async fn handler_rollback_survives_nested_refusal_and_replay_is_episode_fenced() {
    let config =
        Config::from_ado_string(&std::env::var("RADDLE_NATIVE_SQLSERVER_TEST_CONNECTION").unwrap())
            .unwrap();
    let address: SocketAddr = config.get_addr().parse().unwrap();
    assert!(address.ip().is_loopback());
    let connect = || {
        let config = config.clone();
        async move {
            let tcp = TcpStream::connect(address)
                .await
                .map_err(|_| Error::WrongSession)?;
            Client::connect(config, tcp.compat_write())
                .await
                .map_err(Error::from)
        }
    };
    let mut check = connect().await.unwrap();
    let product = check
        .simple_query("SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int), DB_NAME()")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(product.get::<i32, _>(0), Some(17));
    assert_eq!(product.get::<&str, _>(1), Some(DATABASE));
    drop(check);
    let schema = format!("handler_{}", Uuid::new_v4().simple());
    let store = Store::new(connect, DATABASE, &schema, WAIT).unwrap();
    store.provision(Layout::Sequential).await.unwrap();
    let now = chrono::DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let retry = now + TimeDelta::minutes(1);
    let message = Envelope::encode(&Recorded(1)).unwrap();
    let id = message.id();
    store
        .transaction("north", move |mut scope| {
            Box::pin(async move {
                let original = Delivery::new("app", Lane::Queue, "orders", now)?;
                scope.stage(&original, &message).await?;
                for (at, decision) in [
                    (now, Disposition::RetryAt(retry)),
                    (retry, Disposition::Dead("rejected".into())),
                ] {
                    let processed = scope
                        .process_one(
                            Lane::Queue,
                            "orders",
                            Layout::Sequential,
                            at,
                            move |envelope, scope| {
                                Box::pin(async move {
                                    scope
                                        .save_document(
                                            "orders",
                                            "tentative",
                                            None,
                                            &json!({"value": 1}),
                                        )
                                        .await?;
                                    let staged = Delivery::new("app", Lane::Inbox, "side", at)?;
                                    assert!(scope.stage(&staged, &envelope).await?);
                                    let nested = scope
                                        .process_one(
                                            Lane::Inbox,
                                            "side",
                                            Layout::Sequential,
                                            at,
                                            |_, _| Box::pin(async { panic!("nested handler ran") }),
                                        )
                                        .await;
                                    assert!(matches!(
                                        nested,
                                        Err(Error::Invalid("nested or unfinished delivery"))
                                    ));
                                    Ok(decision)
                                })
                            },
                        )
                        .await?;
                    assert_eq!(processed, Some(id));
                    assert!(
                        scope
                            .load_document::<serde_json::Value>("orders", "tentative")
                            .await?
                            .is_none()
                    );
                    assert!(
                        scope
                            .process_one(Lane::Inbox, "side", Layout::Sequential, at, |_, _| {
                                Box::pin(async { panic!("handler staging survived rollback") })
                            })
                            .await?
                            .is_none()
                    );
                }
                let episode = scope.dead_letter(&original, id).await?.unwrap().episode;
                assert!(
                    !scope
                        .replay_dead_letter(&original, id, episode + 1, retry)
                        .await?
                );
                assert!(
                    scope
                        .replay_dead_letter(&original, id, episode, retry)
                        .await?
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    let replayed = store
        .transaction("north", move |mut scope| {
            Box::pin(async move {
                scope
                    .process_one(Lane::Queue, "orders", Layout::Sequential, retry, |_, _| {
                        Box::pin(async { Ok(Disposition::Complete) })
                    })
                    .await
            })
        })
        .await
        .unwrap();
    assert_eq!(replayed, Some(id));
    let mut client = connect().await.unwrap();
    client.simple_query(format!(
        "DROP TABLE [{schema}].[raddle_event_checkpoints], [{schema}].[raddle_events], [{schema}].[raddle_event_streams], [{schema}].[raddle_sagas],
             [{schema}].[raddle_documents], [{schema}].[raddle_custody], [{schema}].[raddle_storage_migrations];
         DROP SCHEMA [{schema}];"
    )).await.unwrap().into_results().await.unwrap();
}
