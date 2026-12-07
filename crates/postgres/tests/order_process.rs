//! Example of a persisted application-owned scatter/gather process.
#![allow(clippy::unwrap_used)]

#[path = "order_process/events.rs"]
mod events;

use std::sync::Mutex;

use chrono::{TimeDelta, Utc};
use raddle::{
    transport::{Transport, TransportError},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_postgres::{
    CorrelationKey, Delivery, DeliveryKind, HandlerFailure, JobStatus, OutboxWorker, RetryPolicy,
    SagaInitialization, SagaState, SagaTimeout, Scope, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Start {
    order: String,
    reject: bool,
}

impl WireMessage for Start {
    const NAME: &'static str = "recipe.order-start";
    const VERSION: u32 = 1;
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum Receipt {
    Payment,
    Reservation,
    Shipment,
}

#[derive(Serialize, Deserialize)]
struct Advance {
    order: String,
    receipt: Receipt,
}

impl WireMessage for Advance {
    const NAME: &'static str = "recipe.order-advance";
    const VERSION: u32 = 1;
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
enum Action {
    RequestPayment,
    ReserveStock,
    RequestShipping,
    Fulfilled,
    PartialPayment,
    TimedOut,
}

#[derive(Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
struct Outgoing {
    order: String,
    action: Action,
}

impl WireMessage for Outgoing {
    const NAME: &'static str = "recipe.order-action";
    const VERSION: u32 = 1;
}

#[derive(Default, Serialize, Deserialize)]
struct OrderState {
    paid: bool,
    reserved: bool,
    shipping_requested: bool,
    started: bool,
}

impl SagaState for OrderState {
    const NAME: &'static str = "recipe.order-process";
    const VERSION: u32 = 1;
}

async fn send(scope: &mut Scope<'_>, order: &str, action: Action) -> Result<(), HandlerFailure> {
    let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
    let envelope = Envelope::encode(&Outgoing {
        order: order.into(),
        action,
    })
    .map_err(|_| HandlerFailure::Reject)?;
    scope
        .stage(
            "order-process",
            &tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Remote, "services", Utc::now())],
        )
        .await
        .map_err(|_| HandlerFailure::Retry)?;
    Ok(())
}

fn process(store: Store) -> Worker {
    let mut worker = Worker::new(store, RetryPolicy::default());
    worker
        .handle_saga::<Start, OrderState, _, _>(
            "orders",
            Codecs::default(),
            |message| CorrelationKey::new(&message.order).map_err(|_| HandlerFailure::Reject),
            SagaInitialization::Start(OrderState::default),
            |message, saga, scope| {
                Box::pin(async move {
                    if saga.state().started {
                        return Ok(());
                    }
                    saga.state_mut().started = true;
                    send(scope, &message.order, Action::RequestPayment).await?;
                    send(scope, &message.order, Action::ReserveStock).await?;
                    // Start with an already-due timer to exercise expiry deterministically.
                    // The handler advances it when a reservation arrives before payment.
                    scope
                        .schedule_saga_timeout(
                            saga,
                            "order-timeouts",
                            Utc::now() - TimeDelta::seconds(1),
                        )
                        .await
                        .map_err(|_| HandlerFailure::Retry)?;
                    if message.reject {
                        return Err(HandlerFailure::Reject);
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
        .handle_saga::<Advance, OrderState, _, _>(
            "orders",
            Codecs::default(),
            |message| CorrelationKey::new(&message.order).map_err(|_| HandlerFailure::Reject),
            SagaInitialization::ExistingOnly,
            |message, saga, scope| {
                Box::pin(async move {
                    match message.receipt {
                        Receipt::Payment => saga.state_mut().paid = true,
                        Receipt::Reservation => {
                            if !saga.state().paid && !saga.state().reserved {
                                scope
                                    .schedule_saga_timeout(
                                        saga,
                                        "order-timeouts",
                                        Utc::now() + TimeDelta::hours(1),
                                    )
                                    .await
                                    .map_err(|_| HandlerFailure::Retry)?;
                            }
                            saga.state_mut().reserved = true;
                        }
                        Receipt::Shipment if saga.state().shipping_requested => {
                            send(scope, &message.order, Action::Fulfilled).await?;
                            saga.finish();
                        }
                        Receipt::Shipment => return Ok(()),
                    }
                    let state = saga.state_mut();
                    if state.paid && state.reserved && !state.shipping_requested {
                        state.shipping_requested = true;
                        send(scope, &message.order, Action::RequestShipping).await?;
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
}

fn timers(store: Store) -> Worker {
    let mut worker = Worker::new(store, RetryPolicy::default());
    worker
        .handle_saga::<SagaTimeout, OrderState, _, _>(
            "order-timeouts",
            Codecs::default(),
            |message| CorrelationKey::new(&message.correlation).map_err(|_| HandlerFailure::Reject),
            SagaInitialization::ExistingOnly,
            |timeout, saga, scope| {
                Box::pin(async move {
                    if saga.accepts_timeout(&timeout, Utc::now()) {
                        let result = if saga.state().paid {
                            Action::PartialPayment
                        } else {
                            Action::TimedOut
                        };
                        send(scope, &timeout.correlation, result).await?;
                        saga.finish();
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
}

async fn enqueue(store: &Store, message: &impl WireMessage) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let envelope = Envelope::encode(message).unwrap();
    let job = scope
        .stage(
            "ingress",
            "north",
            &envelope,
            &[Delivery::new(DeliveryKind::Local, "orders", Utc::now())],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    job
}

async fn receipt(store: &Store, worker: &Worker, order: &str, receipt: Receipt) {
    enqueue(
        store,
        &Advance {
            order: order.into(),
            receipt,
        },
    )
    .await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
}

/// A confirmed transport test endpoint; orders/replies still enter through the
/// actual PostgreSQL inbox, saga dispatcher, timer, and outbox APIs.
#[derive(Default)]
struct Confirmed(Mutex<Vec<Outgoing>>);

impl Transport for Confirmed {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        assert_eq!(destination, "services");
        self.0
            .lock()
            .unwrap()
            .push(Codecs::default().decode(envelope).unwrap());
        Ok(())
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn order_process_gathers_duplicates_and_partial_timeout_across_worker_restart(pool: PgPool) {
    let store = Store::new(pool.clone());
    let worker = process(store.clone());
    let timer_worker = timers(store.clone());

    receipt(&store, &worker, "complete", Receipt::Payment).await;
    enqueue(
        &store,
        &Start {
            order: "complete".into(),
            reject: false,
        },
    )
    .await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    receipt(&store, &worker, "complete", Receipt::Shipment).await;
    receipt(&store, &worker, "complete", Receipt::Reservation).await;
    assert_eq!(timer_worker.run_once(1).await.unwrap(), 1); // Superseded timer.
    assert_eq!(timer_worker.run_once(1).await.unwrap(), 0); // Current timer is future-due.
    drop(worker);
    drop(timer_worker);
    drop(store);

    let reopened_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let reopened = Store::new(reopened_pool.clone());
    let worker = process(reopened.clone());
    receipt(&reopened, &worker, "complete", Receipt::Reservation).await;
    receipt(&reopened, &worker, "complete", Receipt::Payment).await;
    receipt(&reopened, &worker, "complete", Receipt::Payment).await;
    receipt(&reopened, &worker, "complete", Receipt::Shipment).await;
    receipt(&reopened, &worker, "complete", Receipt::Shipment).await;
    enqueue(
        &reopened,
        &Start {
            order: "complete".into(),
            reject: false,
        },
    )
    .await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);

    let failed = enqueue(
        &reopened,
        &Start {
            order: "reject".into(),
            reject: true,
        },
    )
    .await;
    enqueue(
        &reopened,
        &Start {
            order: "partial".into(),
            reject: false,
        },
    )
    .await;
    assert_eq!(worker.run_once(2).await.unwrap(), 2);
    assert_eq!(
        reopened
            .inspect("north", failed)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    receipt(&reopened, &worker, "partial", Receipt::Payment).await;
    let timer_worker = timers(reopened.clone());
    assert_eq!(timer_worker.run_once(1).await.unwrap(), 1);
    receipt(&reopened, &worker, "partial", Receipt::Reservation).await;
    assert_eq!(timer_worker.run_once(1).await.unwrap(), 0);

    let outbox = OutboxWorker::new(
        reopened.clone(),
        Confirmed::default(),
        RetryPolicy::default(),
    );
    assert_eq!(outbox.run_once_for("services", 20).await.unwrap(), 7);
    assert_eq!(outbox.run_once_for("services", 20).await.unwrap(), 0);
    let mut actual = outbox.into_transport().0.into_inner().unwrap();
    actual.sort();
    let mut expected = vec![
        ("complete", Action::RequestPayment),
        ("complete", Action::ReserveStock),
        ("complete", Action::RequestShipping),
        ("complete", Action::Fulfilled),
        ("partial", Action::RequestPayment),
        ("partial", Action::ReserveStock),
        ("partial", Action::PartialPayment),
    ]
    .into_iter()
    .map(|(order, action)| Outgoing {
        order: order.into(),
        action,
    })
    .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(actual, expected);
    reopened_pool.close().await;
}
