//! Explicit typed-ID and parsed-string start commands through the SQLite worker.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{Delivery, DeliveryKind, FailureDisposition, SagaState, Scope, Store, Worker};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const TENANT_A: &str = "tenant-a";
const TENANT_B: &str = "tenant-b";
const ID: Uuid = Uuid::from_u128(0xfeedbeef);
const FAILED_ID: Uuid = Uuid::from_u128(0xabad1dea);

#[derive(Deserialize, Serialize)]
struct Order {
    name: String,
    confirmed: bool,
}

impl SagaState for Order {
    const NAME: &'static str = "start.order";
}

#[derive(Deserialize, Serialize)]
struct TypedStart {
    id: Uuid,
    name: String,
}

impl WireMessage for TypedStart {
    const NAME: &'static str = "start.typed";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct StringStart {
    id: String,
    name: String,
    refuse: bool,
}

impl WireMessage for StringStart {
    const NAME: &'static str = "start.string";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Started(String);

impl WireMessage for Started {
    const NAME: &'static str = "start.started";
    const VERSION: u32 = 1;
}

async fn initialize(scope: &mut Scope<'_>, name: String) -> Order {
    let tenant = scope.tenant().unwrap().to_owned();
    let outgoing = Envelope::encode(&Started(name.clone())).unwrap();
    let now = Utc::now();
    scope
        .stage(
            "start",
            &tenant,
            &outgoing,
            &[
                Delivery::new(DeliveryKind::Local, "started", now),
                Delivery::new(DeliveryKind::Remote, "audit", now),
            ],
        )
        .await
        .unwrap();
    Order {
        name,
        confirmed: false,
    }
}

async fn run_start(
    store: &Store,
    worker: &Worker,
    tenant: &str,
    command: &impl WireMessage,
    expected_status: &str,
) {
    let envelope = Envelope::encode(command)
        .unwrap()
        .with_header("tenant".into(), "forged-tenant".into())
        .unwrap()
        .with_header("saga-id".into(), "forged-saga-id".into())
        .unwrap();
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let jobs = scope
        .stage(
            "fixture",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, "orders", now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    assert!(worker.run_once().await.unwrap());
    let job = store.inspect(tenant, jobs[0]).await.unwrap().unwrap();
    assert_eq!(job.status, expected_status);
}

#[tokio::test]
async fn both_start_commands_persist_initial_state_and_stage_work_atomically() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("starts.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let mut worker = Worker::try_new(store.clone(), WAIT).unwrap();
    worker
        .handle_saga_start::<TypedStart, Order, _, _>(
            "orders",
            Codecs::default(),
            |message| Ok(message.id.to_string()),
            |message, id, scope| {
                Box::pin(async move {
                    assert_eq!(id, message.id.to_string());
                    assert_eq!(scope.tenant(), Some(TENANT_A));
                    Ok(initialize(scope, message.name).await)
                })
            },
        )
        .unwrap();
    worker
        .handle_saga_start::<StringStart, Order, _, _>(
            "orders",
            Codecs::default(),
            |message| {
                Uuid::parse_str(&message.id)
                    .map(|id| id.to_string())
                    .map_err(|_| FailureDisposition::Reject)
            },
            |message, id, scope| {
                Box::pin(async move {
                    assert_ne!(id, message.id);
                    assert_eq!(scope.tenant(), Some(TENANT_B));
                    let state = initialize(scope, message.name).await;
                    if message.refuse {
                        return Err(FailureDisposition::Reject);
                    }
                    Ok(state)
                })
            },
        )
        .unwrap();

    for (name, status) in [("typed order", "completed"), ("duplicate", "dead")] {
        let command = TypedStart {
            id: ID,
            name: name.into(),
        };
        run_start(&store, &worker, TENANT_A, &command, status).await;
    }
    for (id, name, refuse, status) in [
        (ID.simple().to_string(), "parsed order", false, "completed"),
        (FAILED_ID.simple().to_string(), "refused", true, "dead"),
        ("not-a-uuid".into(), "invalid", false, "dead"),
    ] {
        let command = StringStart {
            id,
            name: name.into(),
            refuse,
        };
        run_start(&store, &worker, TENANT_B, &command, status).await;
    }
    store.close().await;

    let reopened = Store::open(path).await.unwrap();
    let id = ID.to_string();
    let mut follow_up = Worker::try_new(reopened.clone(), WAIT).unwrap();
    follow_up
        .handle_existing_saga::<Started, Order, _, _>(
            "started",
            Codecs::default(),
            |_| None,
            |message, saga, scope| {
                Box::pin(async move {
                    assert_eq!(scope.tenant(), Some(saga.tenant()));
                    assert_eq!(saga.id(), ID.to_string());
                    assert_eq!(saga.state().name, message.0);
                    assert!(!saga.state().confirmed);
                    saga.state_mut().confirmed = true;
                    Ok(())
                })
            },
        )
        .unwrap();

    let expected = [(TENANT_A, "typed order"), (TENANT_B, "parsed order")];
    for (tenant, name) in expected {
        let saga = reopened
            .load_saga::<Order>(tenant, &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (saga.tenant(), saga.id(), saga.revision()),
            (tenant, id.as_str(), 1)
        );
        assert_eq!(saga.state().name, name);
        assert!(!saga.state().confirmed);
        assert!(
            reopened
                .load_saga::<Order>(tenant, "forged-saga-id")
                .await
                .unwrap()
                .is_none()
        );
    }
    assert!(
        reopened
            .load_saga::<Order>(TENANT_B, &FAILED_ID.to_string())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .load_saga::<Order>("forged-tenant", &id)
            .await
            .unwrap()
            .is_none()
    );

    assert!(follow_up.run_once().await.unwrap());
    assert!(follow_up.run_once().await.unwrap());
    assert!(!follow_up.run_once().await.unwrap());
    let remote = reopened
        .claim(DeliveryKind::Remote, 10, WAIT, Utc::now())
        .await
        .unwrap();
    assert_eq!(remote.len(), expected.len());
    for (tenant, name) in expected {
        let saga = reopened
            .load_saga::<Order>(tenant, &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saga.revision(), 2);
        assert!(saga.state().confirmed);
        let claim = remote
            .iter()
            .find(|claim| claim.tenant() == tenant)
            .unwrap();
        assert_eq!(claim.destination(), "audit");
        let envelope = claim.envelope().unwrap();
        assert_eq!(envelope.headers()["saga-id"], id);
        assert_eq!(envelope.decode::<Started>().unwrap().0, name);
    }
    reopened.close().await;
}
