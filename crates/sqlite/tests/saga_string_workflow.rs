//! String saga identity, terminal refusal, and completion through the durable worker.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{
    Delivery, DeliveryKind, Error, FailureDisposition, SagaState, Scope, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::migrate::Migrate;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const ORDERS: &str = "string-orders";
const ID: &str = "order/east-42";
const A: &str = "tenant-a";
const B: &str = "tenant-b";

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Order {
    name: String,
    payload_updates: u32,
    explicit_member: bool,
    packed: bool,
    packed_follow_up: bool,
}

impl SagaState for Order {
    const NAME: &'static str = "workflow.order";
}

#[derive(Deserialize, Serialize)]
struct OpenOrder {
    id: String,
    name: String,
}
impl WireMessage for OpenOrder {
    const NAME: &'static str = "workflow.open-order";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct ImportOrder {
    order_key: String,
    name: String,
}
impl WireMessage for ImportOrder {
    const NAME: &'static str = "workflow.import-order";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct UpdateOrder {
    saga_id: Option<String>,
}
impl WireMessage for UpdateOrder {
    const NAME: &'static str = "workflow.update-order";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct ApproveOrder {
    external_order_key: String,
}
impl WireMessage for ApproveOrder {
    const NAME: &'static str = "workflow.approve-order";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct PackOrder;
impl WireMessage for PackOrder {
    const NAME: &'static str = "workflow.pack-order";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct OrderPacked;
impl WireMessage for OrderPacked {
    const NAME: &'static str = "workflow.order-packed";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct CloseOrder {
    refuse: bool,
}
impl WireMessage for CloseOrder {
    const NAME: &'static str = "workflow.close-order";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct OrderClosed(String);
impl WireMessage for OrderClosed {
    const NAME: &'static str = "workflow.order-closed";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct StartOrTouch {
    id: Option<String>,
    refuse: bool,
}

impl WireMessage for StartOrTouch {
    const NAME: &'static str = "workflow.start-or-touch";
    const VERSION: u32 = 1;
}

fn with_start_or_handle(store: &Store) -> Worker {
    let mut worker = worker(store);
    worker
        .handle_saga_start_or_handle::<StartOrTouch, Order, _, _>(
            ORDERS,
            Codecs::default(),
            |message| message.id.as_deref(),
            Order::default,
            |message, saga, _| {
                Box::pin(async move {
                    saga.state_mut().payload_updates += 1;
                    if message.refuse {
                        return Err(FailureDisposition::Reject);
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
}

#[tokio::test]
async fn start_or_handle_keeps_missing_failed_and_existing_states_distinct() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("create-or-handle.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let peer = Store::open(&path).await.unwrap();
    let owner = with_start_or_handle(&store);
    let other = with_start_or_handle(&peer);
    let selected = |refuse| StartOrTouch {
        id: Some(ID.to_owned()),
        refuse,
    };
    let header_only = StartOrTouch {
        id: None,
        refuse: false,
    };

    run(&store, &owner, A, &header_only, None, "dead").await;
    run(&store, &owner, A, &selected(true), None, "dead").await;
    assert!(store.load_saga::<Order>(A, ID).await.unwrap().is_none());
    run(
        &store,
        &owner,
        A,
        &selected(false),
        Some("wrong"),
        "completed",
    )
    .await;
    run(&store, &other, A, &header_only, Some(ID), "completed").await;
    run(&store, &other, B, &header_only, Some(ID), "completed").await;
    let duplicate = OpenOrder {
        id: ID.into(),
        name: "must-not-replace".into(),
    };
    run(&store, &owner, A, &duplicate, None, "dead").await;
    assert_eq!(
        peer.load_saga::<Order>(A, ID)
            .await
            .unwrap()
            .unwrap()
            .state()
            .payload_updates,
        2
    );
    assert_eq!(
        peer.load_saga::<Order>(B, ID)
            .await
            .unwrap()
            .unwrap()
            .state()
            .payload_updates,
        1
    );
    run(
        &store,
        &owner,
        A,
        &CloseOrder { refuse: false },
        Some(ID),
        "completed",
    )
    .await;
    run(
        &store,
        &other,
        A,
        &UpdateOrder {
            saga_id: Some(ID.into()),
        },
        None,
        "dead",
    )
    .await;
    assert!(peer.load_saga::<Order>(A, ID).await.unwrap().is_none());
    assert!(peer.load_saga::<Order>(B, ID).await.unwrap().is_some());
}

fn worker(store: &Store) -> Worker {
    let mut worker = Worker::try_new(store.clone(), WAIT).unwrap();
    worker
        .handle_saga_start::<OpenOrder, Order, _, _>(
            ORDERS,
            Codecs::default(),
            |message| Ok(message.id.clone()),
            |message, _, _| {
                Box::pin(async move {
                    Ok(Order {
                        name: message.name,
                        ..Order::default()
                    })
                })
            },
        )
        .unwrap();
    worker
        .handle_saga_start::<ImportOrder, Order, _, _>(
            ORDERS,
            Codecs::default(),
            |message| Ok(message.order_key.clone()),
            |message, _, _| {
                Box::pin(async move {
                    Ok(Order {
                        name: message.name,
                        ..Order::default()
                    })
                })
            },
        )
        .unwrap();
    worker
        .handle_existing_saga::<UpdateOrder, Order, _, _>(
            ORDERS,
            Codecs::default(),
            |message| message.saga_id.as_deref(),
            |_, saga, _| {
                Box::pin(async move {
                    saga.state_mut().payload_updates += 1;
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
        .handle_existing_saga::<ApproveOrder, Order, _, _>(
            ORDERS,
            Codecs::default(),
            |message| Some(&message.external_order_key),
            |_, saga, _| {
                Box::pin(async move {
                    saga.state_mut().explicit_member = true;
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
        .handle_existing_saga::<PackOrder, Order, _, _>(
            ORDERS,
            Codecs::default(),
            |_| None,
            |_, saga, scope| {
                Box::pin(async move {
                    saga.state_mut().packed = true;
                    emit(scope, &OrderPacked, DeliveryKind::Local, ORDERS).await;
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
        .handle_existing_saga::<OrderPacked, Order, _, _>(
            ORDERS,
            Codecs::default(),
            |_| None,
            |_, saga, scope| {
                Box::pin(async move {
                    assert_eq!(scope.envelope().unwrap().unwrap().headers()["saga-id"], ID);
                    assert!(saga.state().packed);
                    saga.state_mut().packed_follow_up = true;
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
        .handle_existing_saga::<CloseOrder, Order, _, _>(
            ORDERS,
            Codecs::default(),
            |_| None,
            |message, saga, scope| {
                Box::pin(async move {
                    let audit = OrderClosed(saga.state().name.clone());
                    emit(scope, &audit, DeliveryKind::Remote, "audit").await;
                    saga.mark_completed();
                    if message.refuse {
                        return Err(FailureDisposition::Reject);
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
}

async fn emit(scope: &mut Scope<'_>, message: &impl WireMessage, kind: DeliveryKind, route: &str) {
    let tenant = scope.tenant().unwrap().to_owned();
    scope
        .stage(
            "workflow",
            &tenant,
            &Envelope::encode(message).unwrap(),
            &[Delivery::new(kind, route, Utc::now())],
        )
        .await
        .unwrap();
}

async fn run(
    store: &Store,
    worker: &Worker,
    tenant: &str,
    message: &impl WireMessage,
    saga_header: Option<&str>,
    expected_status: &str,
) {
    let mut envelope = Envelope::encode(message)
        .unwrap()
        .correlated(Uuid::new_v4(), Uuid::new_v4())
        .unwrap()
        .with_header("tenant".into(), "not-authoritative".into())
        .unwrap();
    if let Some(value) = saga_header {
        envelope = envelope
            .with_header("saga-id".into(), value.into())
            .unwrap();
    }
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let jobs = scope
        .stage(
            "fixture",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, ORDERS, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    assert!(worker.run_once().await.unwrap());
    assert_eq!(
        store
            .inspect(tenant, jobs[0])
            .await
            .unwrap()
            .unwrap()
            .status,
        expected_status
    );
}

#[tokio::test]
async fn string_workflow_resolves_updates_refuses_missing_state_and_removes_only_completed_saga() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("string-orders.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let dispatch = worker(&store);
    run(
        &store,
        &dispatch,
        A,
        &OpenOrder {
            id: ID.into(),
            name: "forward order".into(),
        },
        Some("forged-id"),
        "completed",
    )
    .await;
    run(
        &store,
        &dispatch,
        B,
        &ImportOrder {
            order_key: ID.into(),
            name: "neighbor".into(),
        },
        None,
        "completed",
    )
    .await;

    for (member, header, status) in [
        (Some(ID), Some("wrong-id"), "completed"),
        (None, Some(ID), "completed"),
        (None, None, "dead"),
        (Some(""), Some(ID), "dead"),
        (Some("unknown"), None, "dead"),
    ] {
        run(
            &store,
            &dispatch,
            A,
            &UpdateOrder {
                saga_id: member.map(str::to_owned),
            },
            header,
            status,
        )
        .await;
    }
    run(
        &store,
        &dispatch,
        A,
        &ApproveOrder {
            external_order_key: ID.into(),
        },
        Some("wrong-id"),
        "completed",
    )
    .await;
    run(&store, &dispatch, A, &PackOrder, None, "dead").await;
    run(&store, &dispatch, A, &PackOrder, Some(ID), "completed").await;
    assert!(dispatch.run_once().await.unwrap());
    run(
        &store,
        &dispatch,
        A,
        &CloseOrder { refuse: true },
        Some(ID),
        "dead",
    )
    .await;
    assert!(!dispatch.run_once().await.unwrap());
    store.close().await;

    let reopened = Store::open(&path).await.unwrap();
    let saga = reopened.load_saga::<Order>(A, ID).await.unwrap().unwrap();
    assert_eq!((saga.tenant(), saga.id(), saga.revision()), (A, ID, 6));
    assert_eq!(
        *saga.state(),
        Order {
            name: "forward order".into(),
            payload_updates: 2,
            explicit_member: true,
            packed: true,
            packed_follow_up: true,
        }
    );
    assert!(
        reopened
            .load_saga::<Order>(A, "unknown")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .claim(DeliveryKind::Remote, 10, WAIT, Utc::now())
            .await
            .unwrap()
            .is_empty()
    );

    let dispatch = worker(&reopened);
    run(
        &reopened,
        &dispatch,
        A,
        &CloseOrder { refuse: false },
        Some(ID),
        "completed",
    )
    .await;
    run(&reopened, &dispatch, A, &PackOrder, Some(ID), "dead").await;
    run(
        &reopened,
        &dispatch,
        B,
        &UpdateOrder {
            saga_id: Some(ID.into()),
        },
        None,
        "completed",
    )
    .await;
    reopened.close().await;

    let final_store = Store::open(path).await.unwrap();
    assert!(
        final_store
            .load_saga::<Order>(A, ID)
            .await
            .unwrap()
            .is_none()
    );
    let neighbor = final_store
        .load_saga::<Order>(B, ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (neighbor.tenant(), neighbor.id(), neighbor.revision()),
        (B, ID, 2)
    );
    assert_eq!(
        *neighbor.state(),
        Order {
            name: "neighbor".into(),
            payload_updates: 1,
            ..Order::default()
        }
    );
    let audit = final_store
        .claim(DeliveryKind::Remote, 10, WAIT, Utc::now())
        .await
        .unwrap();
    let [audit] = audit.as_slice() else {
        panic!("only the successful close may publish");
    };
    assert_eq!((audit.tenant(), audit.destination()), (A, "audit"));
    let envelope = audit.envelope().unwrap();
    assert_eq!(envelope.headers()["saga-id"], ID);
    assert_eq!(envelope.decode::<OrderClosed>().unwrap().0, "forward order");
    final_store.close().await;
}

#[tokio::test]
async fn migrated_saga_snapshot_cannot_modify_a_recreated_key_at_the_same_revision() {
    const UPGRADES: [i64; 3] = [202612030002, 202612300003, 202612300004];
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("legacy-orders.sqlite");
    let store = Store::open(&path).await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let migrations = sqlx::migrate!("./migrations");
    let connection = scope.connection();
    connection.ensure_migrations_table().await.unwrap();
    for migration in migrations
        .iter()
        .filter(|migration| !UPGRADES.contains(&migration.version))
    {
        connection.apply(migration).await.unwrap();
    }
    let legacy = Order {
        name: "pre-upgrade".into(),
        ..Order::default()
    };
    sqlx::query(
        "INSERT INTO raddle_sagas(tenant, kind, id, revision, state) VALUES(?, ?, ?, 1, ?)",
    )
    .bind(A)
    .bind(Order::NAME)
    .bind(ID)
    .bind(serde_json::to_string(&legacy).unwrap())
    .execute(&mut *connection)
    .await
    .unwrap();
    let installed: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as("SELECT version,success,checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(connection)
            .await
            .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let mut upgraded: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as("SELECT version,success,checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(scope.connection())
            .await
            .unwrap();
    for version in UPGRADES {
        let migration = migrations.iter().find(|m| m.version == version).unwrap();
        let added = upgraded
            .iter()
            .position(|entry| entry.0 == version)
            .unwrap();
        assert_eq!(
            upgraded.remove(added),
            (version, true, migration.checksum.to_vec())
        );
    }
    assert_eq!(upgraded, installed);
    scope.commit(Utc::now()).await.unwrap();
    let old = store.load_saga::<Order>(A, ID).await.unwrap().unwrap();
    assert_eq!(old.revision(), 1);
    assert_eq!(old.last_modified(), None);
    assert_eq!(*old.state(), legacy);

    let mut dispatch = worker(&store);
    run(
        &store,
        &dispatch,
        A,
        &CloseOrder { refuse: false },
        Some(ID),
        "completed",
    )
    .await;
    assert!(store.load_saga::<Order>(A, ID).await.unwrap().is_none());
    run(
        &store,
        &dispatch,
        A,
        &OpenOrder {
            id: ID.into(),
            name: "replacement".into(),
        },
        None,
        "completed",
    )
    .await;
    let created = store
        .load_saga::<Order>(A, ID)
        .await
        .unwrap()
        .unwrap()
        .last_modified()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    dispatch
        .handle::<OrderClosed, _>(ORDERS, Codecs::default(), move |message, scope| {
            let mut old = old.clone();
            Box::pin(async move {
                emit(scope, &message, DeliveryKind::Remote, "stale-write").await;
                old.state_mut().name = message.0;
                assert!(matches!(
                    scope.save_saga(&mut old).await,
                    Err(Error::SagaConflict)
                ));
                Ok(())
            })
        })
        .unwrap();
    run(
        &store,
        &dispatch,
        A,
        &OrderClosed("stale".into()),
        None,
        "ready",
    )
    .await;
    store.close().await;

    let reopened = Store::open(path).await.unwrap();
    let replacement = reopened.load_saga::<Order>(A, ID).await.unwrap().unwrap();
    assert_eq!(replacement.revision(), 1);
    assert_eq!(replacement.last_modified(), Some(created));
    assert_eq!(replacement.state().name, "replacement");
    let audit = reopened
        .claim(DeliveryKind::Remote, 10, WAIT, Utc::now())
        .await
        .unwrap();
    assert_eq!(audit.len(), 1);
    assert_eq!(audit[0].destination(), "audit");
    reopened.close().await;
}
