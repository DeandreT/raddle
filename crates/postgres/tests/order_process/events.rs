use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, JobStatus, OutboxWorker, RetryPolicy, Scope, Store,
    Worker,
    events::{Aggregate, EventError, EventStream, ExpectedRevision, Rehydrated},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

use super::{Action, Advance, Confirmed, Outgoing, Receipt, Start, enqueue, receipt, send};

#[derive(Deserialize, Serialize)]
enum Fact {
    Started(Uuid),
    Paid,
    Reserved(Option<Uuid>),
    ShippingRequested,
    Closed,
}

impl WireMessage for Fact {
    const NAME: &'static str = "recipe.order-fact";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Order {
    paid: bool,
    reserved: bool,
    shipping: bool,
    closed: bool,
    timer: Option<Uuid>,
}

impl Aggregate for Order {
    const NAME: &'static str = "recipe.event-order-process";
    const EPOCH: u32 = 1;
    type Event = Fact;

    fn apply(&mut self, event: Fact) -> Result<(), EventError> {
        match event {
            Fact::Started(timer) => self.timer = Some(timer),
            Fact::Paid => self.paid = true,
            Fact::Reserved(timer) => {
                self.reserved = true;
                if timer.is_some() {
                    self.timer = timer;
                }
            }
            Fact::ShippingRequested => self.shipping = true,
            Fact::Closed => self.closed = true,
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
struct Timeout {
    order: String,
    timer: Uuid,
}

impl WireMessage for Timeout {
    const NAME: &'static str = "recipe.order-timer";
    const VERSION: u32 = 1;
}

fn stream(tenant: &str, order: &str) -> EventStream {
    // The application maps its stable order key to one stream in the tenant.
    let digest = Sha256::digest(order.as_bytes());
    let mut id = [0; 16];
    id.copy_from_slice(&digest[..16]);
    EventStream::for_aggregate::<Order>(tenant, Uuid::from_bytes(id)).unwrap()
}

async fn load(
    scope: &mut Scope<'_>,
    order: &str,
) -> Result<(EventStream, Option<Rehydrated<Order>>), HandlerFailure> {
    let stream = stream(scope.tenant().ok_or(HandlerFailure::Reject)?, order);
    let prior = scope
        .rehydrate::<Order>(&stream, &Codecs::default(), 32)
        .await
        .map_err(|_| HandlerFailure::Retry)?;
    Ok((stream, prior))
}

async fn schedule(
    scope: &mut Scope<'_>,
    order: &str,
    timer: Uuid,
    relative: TimeDelta,
) -> Result<(), HandlerFailure> {
    let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
    let envelope = Envelope::encode(&Timeout {
        order: order.into(),
        timer,
    })
    .map_err(|_| HandlerFailure::Reject)?;
    scope
        .stage(
            "order-events",
            &tenant,
            &envelope,
            &[Delivery::new(
                DeliveryKind::Local,
                "order-event-timers",
                Utc::now() + relative,
            )],
        )
        .await
        .map_err(|_| HandlerFailure::Retry)?;
    Ok(())
}

fn process(store: Store) -> Worker {
    let mut worker = Worker::new(store, RetryPolicy::default());
    worker
        .handle::<Start, _>("orders", Codecs::default(), |message, scope| {
            Box::pin(async move {
                let (stream, prior) = load(scope, &message.order).await?;
                if prior.is_some() {
                    return Ok(());
                }
                let timer = Uuid::new_v4();
                scope
                    .append_messages(&stream, ExpectedRevision::NoStream, &[Fact::Started(timer)])
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                send(scope, &message.order, Action::RequestPayment).await?;
                send(scope, &message.order, Action::ReserveStock).await?;
                schedule(scope, &message.order, timer, -TimeDelta::seconds(1)).await?;
                if message.reject {
                    return Err(HandlerFailure::Reject);
                }
                Ok(())
            })
        })
        .unwrap();
    worker
        .handle::<Advance, _>("orders", Codecs::default(), |message, scope| {
            Box::pin(async move {
                let (stream, prior) = load(scope, &message.order).await?;
                let Some(prior) = prior else {
                    return Ok(());
                };
                let state = prior.state;
                if state.closed {
                    return Ok(());
                }
                let mut actions = Vec::new();
                let fact = match message.receipt {
                    Receipt::Payment if !state.paid => Fact::Paid,
                    Receipt::Reservation if !state.reserved => {
                        let replacement = if state.paid {
                            None
                        } else {
                            let timer = Uuid::new_v4();
                            schedule(scope, &message.order, timer, TimeDelta::hours(1)).await?;
                            Some(timer)
                        };
                        Fact::Reserved(replacement)
                    }
                    Receipt::Shipment if state.shipping => {
                        actions.push(Action::Fulfilled);
                        Fact::Closed
                    }
                    _ => return Ok(()),
                };
                let mut facts = vec![fact];
                if !state.shipping
                    && ((state.paid && matches!(message.receipt, Receipt::Reservation))
                        || (state.reserved && matches!(message.receipt, Receipt::Payment)))
                {
                    facts.push(Fact::ShippingRequested);
                    actions.push(Action::RequestShipping);
                }
                scope
                    .append_messages(&stream, ExpectedRevision::Exact(prior.revision), &facts)
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                for action in actions {
                    send(scope, &message.order, action).await?;
                }
                Ok(())
            })
        })
        .unwrap();
    worker
}

fn timers(store: Store) -> Worker {
    let mut worker = Worker::new(store, RetryPolicy::default());
    worker
        .handle::<Timeout, _>("order-event-timers", Codecs::default(), |message, scope| {
            Box::pin(async move {
                let (stream, prior) = load(scope, &message.order).await?;
                let Some(prior) = prior else {
                    return Ok(());
                };
                if prior.state.closed || prior.state.timer != Some(message.timer) {
                    return Ok(());
                }
                scope
                    .append_messages(
                        &stream,
                        ExpectedRevision::Exact(prior.revision),
                        &[Fact::Closed],
                    )
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                let action = if prior.state.paid {
                    Action::PartialPayment
                } else {
                    Action::TimedOut
                };
                send(scope, &message.order, action).await
            })
        })
        .unwrap();
    worker
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL on a disposable Unix socket"]
async fn event_order_process_rehydrates_across_restart_and_discards_stale_timers(pool: PgPool) {
    let store = Store::new(pool.clone());
    let worker = process(store.clone());
    receipt(&store, &worker, "complete", Receipt::Payment).await; // Too early.
    enqueue(
        &store,
        &Start {
            order: "complete".into(),
            reject: false,
        },
    )
    .await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    receipt(&store, &worker, "complete", Receipt::Shipment).await; // Too early.
    receipt(&store, &worker, "complete", Receipt::Reservation).await;
    let timer_worker = timers(store.clone());
    assert_eq!(timer_worker.run_once(1).await.unwrap(), 1); // Superseded.
    assert_eq!(timer_worker.run_once(1).await.unwrap(), 0);
    drop(worker);
    drop(timer_worker);
    drop(store);

    let fresh = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let store = Store::new(fresh.clone());
    let worker = process(store.clone());
    for step in [
        Receipt::Reservation,
        Receipt::Payment,
        Receipt::Payment,
        Receipt::Shipment,
        Receipt::Shipment,
    ] {
        receipt(&store, &worker, "complete", step).await;
    }
    enqueue(
        &store,
        &Start {
            order: "complete".into(),
            reject: false,
        },
    )
    .await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let failed = enqueue(
        &store,
        &Start {
            order: "reject".into(),
            reject: true,
        },
    )
    .await;
    enqueue(
        &store,
        &Start {
            order: "partial".into(),
            reject: false,
        },
    )
    .await;
    assert_eq!(worker.run_once(2).await.unwrap(), 2);
    assert_eq!(
        store
            .inspect("north", failed)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    receipt(&store, &worker, "partial", Receipt::Payment).await;
    assert_eq!(timers(store.clone()).run_once(1).await.unwrap(), 1);
    receipt(&store, &worker, "partial", Receipt::Reservation).await;
    assert_eq!(timers(store.clone()).run_once(1).await.unwrap(), 0);

    let mut scope = store.begin().await.unwrap();
    let read = Codecs::default();
    for (order, revision) in [("complete", 5), ("partial", 3)] {
        let state = scope
            .rehydrate::<Order>(&stream("north", order), &read, 8)
            .await
            .unwrap()
            .unwrap();
        assert!(state.state.closed);
        assert_eq!(state.revision, revision);
    }
    assert!(
        scope
            .rehydrate::<Order>(&stream("north", "reject"), &read, 8)
            .await
            .unwrap()
            .is_none()
    );
    scope.rollback().await.unwrap();

    let outbox = OutboxWorker::new(store, Confirmed::default(), RetryPolicy::default());
    assert_eq!(outbox.run_once_for("services", 20).await.unwrap(), 7);
    assert_eq!(outbox.run_once_for("services", 20).await.unwrap(), 0);
    let mut actual = outbox.into_transport().0.into_inner().unwrap();
    actual.sort();
    let mut expected: Vec<_> = [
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
    .collect();
    expected.sort();
    assert_eq!(actual, expected);
    tokio::time::timeout(Duration::from_secs(5), fresh.close())
        .await
        .unwrap();
}
