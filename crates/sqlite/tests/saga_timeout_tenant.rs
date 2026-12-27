//! Durable local saga timeout in one SQLite file with conjoined tenant custody.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{Delivery, DeliveryKind, FailureDisposition, SagaState, Scope, Store, Worker};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const DELAY: TimeDelta = TimeDelta::seconds(3);
const STARTS: &str = "orders";
const WAKEUPS: &str = "wakeups";
const A: &str = "tenant-a";
const B: &str = "tenant-b";
const ID: Uuid = Uuid::from_u128(0x423e);

#[derive(Deserialize, Serialize)]
struct Order {
    opened_for: String,
    continued: bool,
}

impl SagaState for Order {
    const NAME: &'static str = "timeout.order";
}

#[derive(Deserialize, Serialize)]
enum StartMode {
    Ordinary,
    Timed,
    RejectAfterBooking,
}

#[derive(Deserialize, Serialize)]
struct Start {
    id: Uuid,
    mode: StartMode,
}

impl WireMessage for Start {
    const NAME: &'static str = "timeout.start";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct WakeUp;

impl WireMessage for WakeUp {
    const NAME: &'static str = "timeout.wake-up";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Continue(String);

impl WireMessage for Continue {
    const NAME: &'static str = "timeout.continue";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct TimedOut {
    stored_tenant: String,
    handled_at: DateTime<Utc>,
}

impl WireMessage for TimedOut {
    const NAME: &'static str = "timeout.completed";
    const VERSION: u32 = 1;
}

async fn stage(scope: &mut Scope<'_>, envelope: &Envelope, delivery: Delivery) -> Uuid {
    let tenant = scope.tenant().unwrap().to_owned();
    let ids = scope
        .stage("order-saga", &tenant, envelope, &[delivery])
        .await
        .unwrap();
    ids[0]
}

async fn enqueue(store: &Store, tenant: &str, route: &str, message: &impl WireMessage) -> Uuid {
    let other_tenant = if tenant == A { B } else { A };
    let envelope = Envelope::encode(message)
        .unwrap()
        .with_header("tenant".into(), other_tenant.into())
        .unwrap();
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage(
            "fixture",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, route, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    ids[0]
}

#[tokio::test]
async fn scheduled_saga_timeout_keeps_the_persisted_tenant_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tenant-timeout.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let mut starts = Worker::try_new(store.clone(), WAIT).unwrap();
    let bookings = Arc::new(Mutex::new(Vec::new()));
    starts
        .handle_saga_start::<Start, Order, _, _>(
            STARTS,
            Codecs::default(),
            |message| Ok(message.id.to_string()),
            {
                let bookings = Arc::clone(&bookings);
                move |message, _, scope| {
                    let bookings = Arc::clone(&bookings);
                    Box::pin(async move {
                        let opened_for = scope.tenant().unwrap().to_owned();
                        if !matches!(message.mode, StartMode::Ordinary) {
                            // An ID-free timeout: ordinary saga staging supplies
                            // its identity and uses the persisted claim's tenant.
                            let timeout = Envelope::encode(&WakeUp).unwrap();
                            let due = Utc::now() + DELAY;
                            let id = stage(
                                scope,
                                &timeout,
                                Delivery::new(DeliveryKind::Local, WAKEUPS, due),
                            )
                            .await;
                            bookings.lock().unwrap().push((id, due));
                        }
                        if matches!(message.mode, StartMode::RejectAfterBooking) {
                            return Err(FailureDisposition::Reject);
                        }
                        Ok(Order {
                            opened_for,
                            continued: false,
                        })
                    })
                }
            },
        )
        .unwrap();

    let saga_id = ID.to_string();
    for (tenant, mode, status) in [
        (A, StartMode::RejectAfterBooking, "dead"),
        (B, StartMode::Ordinary, "completed"),
        (A, StartMode::Timed, "completed"),
    ] {
        let job = enqueue(&store, tenant, STARTS, &Start { id: ID, mode }).await;
        assert!(starts.run_once().await.unwrap());
        assert_eq!(
            store.inspect(tenant, job).await.unwrap().unwrap().status,
            status
        );
        if status == "dead" {
            assert!(
                store
                    .load_saga::<Order>(A, &saga_id)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }
    let &[(rejected, _), (timeout, due)] = bookings.lock().unwrap().as_slice() else {
        panic!("expected one rejected and one committed booking");
    };
    store.close().await;

    let store = Store::open(&path).await.unwrap();
    assert!(store.inspect(A, rejected).await.unwrap().is_none());
    assert!(store.inspect(B, rejected).await.unwrap().is_none());
    assert!(store.inspect(B, timeout).await.unwrap().is_none());
    let pending = store.inspect(A, timeout).await.unwrap().unwrap();
    assert_eq!((pending.status.as_str(), pending.attempts), ("ready", 0));
    for tenant in [A, B] {
        let saga = store
            .load_saga::<Order>(tenant, &saga_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                saga.tenant(),
                saga.state().opened_for.as_str(),
                saga.revision()
            ),
            (tenant, tenant, 1)
        );
    }
    // Ask the real claim gate at a logical pre-due instant later than booking.
    // Reopening slowly must not turn this into a wall-clock race.
    let before_due = due - TimeDelta::seconds(2);
    assert!(
        store
            .claim_for(DeliveryKind::Local, WAKEUPS, 10, WAIT, before_due)
            .await
            .unwrap()
            .is_empty()
    );

    let mut worker = Worker::try_new(store.clone(), WAIT).unwrap();
    worker
        .handle_existing_saga::<WakeUp, Order, _, _>(
            WAKEUPS,
            Codecs::default(),
            |_| None,
            move |_, saga, scope| {
                Box::pin(async move {
                    let envelope = scope.envelope().unwrap().unwrap();
                    assert_eq!(envelope.headers()["saga-id"], ID.to_string());
                    assert!(!envelope.headers().contains_key("tenant"));
                    assert_eq!(scope.tenant(), Some(A));
                    assert_eq!(saga.tenant(), A);
                    assert_eq!(saga.state().opened_for, A);
                    let handled_at = Utc::now();
                    assert!(handled_at >= due);
                    let audit = Envelope::encode(&TimedOut {
                        stored_tenant: saga.state().opened_for.clone(),
                        handled_at,
                    })
                    .unwrap();
                    stage(
                        scope,
                        &audit,
                        Delivery::new(DeliveryKind::Remote, "audit", handled_at),
                    )
                    .await;
                    saga.mark_completed();
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
        .handle_existing_saga::<Continue, Order, _, _>(
            WAKEUPS,
            Codecs::default(),
            |message| Some(&message.0),
            |_, saga, _| {
                Box::pin(async move {
                    saga.state_mut().continued = true;
                    Ok(())
                })
            },
        )
        .unwrap();

    let delay = (due - Utc::now()).to_std().unwrap_or_default();
    tokio::time::sleep(delay + Duration::from_millis(10)).await;
    assert!(worker.run_once().await.unwrap());
    assert!(!worker.run_once().await.unwrap());
    let completed = store.inspect(A, timeout).await.unwrap().unwrap();
    assert_eq!(
        (completed.status.as_str(), completed.attempts),
        ("completed", 1)
    );
    assert!(
        store
            .load_saga::<Order>(A, &saga_id)
            .await
            .unwrap()
            .is_none()
    );
    let neighbor = store
        .load_saga::<Order>(B, &saga_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(neighbor.revision(), 1);
    assert!(!neighbor.state().continued);
    let continuation = enqueue(&store, B, WAKEUPS, &Continue(saga_id.clone())).await;
    assert!(worker.run_once().await.unwrap());
    assert_eq!(
        store
            .inspect(B, continuation)
            .await
            .unwrap()
            .unwrap()
            .status,
        "completed"
    );
    store.close().await;

    let store = Store::open(path).await.unwrap();
    assert!(
        store
            .load_saga::<Order>(A, &saga_id)
            .await
            .unwrap()
            .is_none()
    );
    let neighbor = store
        .load_saga::<Order>(B, &saga_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(neighbor.revision(), 2);
    assert!(neighbor.state().continued);
    assert_eq!(neighbor.state().opened_for, B);
    let audits = store
        .claim(DeliveryKind::Remote, 10, WAIT, Utc::now())
        .await
        .unwrap();
    let [audit] = audits.as_slice() else {
        panic!("expected one durable timeout completion");
    };
    assert_eq!((audit.tenant(), audit.destination()), (A, "audit"));
    let envelope = audit.envelope().unwrap();
    assert_eq!(envelope.headers()["saga-id"], saga_id);
    let observed = envelope.decode::<TimedOut>().unwrap();
    assert_eq!(observed.stored_tenant, A);
    assert!(observed.handled_at >= due);
    store.close().await;
}
