//! Sender policy through ordinary fenced outbox claims and transport confirmation.
#![allow(clippy::unwrap_used)]

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::{
    transport::{Transport, TransportError},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_policies::{
    Action, CircuitBreaker, CircuitOptions, ErrorFilter, Jitter, Plan, PolicySet, Rule, Step, Tail,
};
use raddle_postgres::{
    Delivery, DeliveryKind, JobStatus, OutboxWorker, RetryPolicy, SendingPolicies, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

const DELAY: Duration = Duration::from_secs(5);

#[derive(Deserialize, Serialize)]
struct Message(u8);

impl WireMessage for Message {
    const NAME: &'static str = "test.outbox.sending-policies";
    const VERSION: u32 = 1;
}

#[derive(Clone, Default)]
struct Sender(Arc<Mutex<HashMap<Uuid, usize>>>);

impl Transport for Sender {
    async fn publish(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
        let call = {
            let mut calls = self.0.lock().unwrap();
            let count = calls.entry(envelope.id()).or_default();
            *count += 1;
            *count
        };
        let Message(number) = Codecs::default().decode(envelope).unwrap();
        match (number, call) {
            (1 | 5, 1) => Err(TransportError::Transient),
            (2 | 6, 1) => Err(TransportError::Rejected),
            (3, 1) => Err(TransportError::Oversized),
            (4, 1) => Err(TransportError::Unroutable),
            _ => Ok(()),
        }
    }
}

fn rule(error: TransportError, steps: Vec<Step>, terminal: Action) -> Rule {
    Rule {
        filter: ErrorFilter::predicate(move |cause| cause.downcast_ref() == Some(&error)),
        plan: Plan::new(steps, Tail::Terminal(terminal), Jitter::None).unwrap(),
    }
}

async fn stage(
    store: &Store,
    number: u8,
    deliveries: &[(DeliveryKind, &str)],
) -> (Vec<Uuid>, Uuid) {
    let envelope = Envelope::encode(&Message(number)).unwrap();
    let deliveries = deliveries
        .iter()
        .map(|(kind, endpoint)| Delivery::new(*kind, *endpoint, Utc::now()))
        .collect::<Vec<_>>();
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage("fixture", "tenant", &envelope, &deliveries)
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    (ids, envelope.id())
}

async fn state(store: &Store, id: Uuid) -> (JobStatus, u32, Option<String>) {
    let job = store.inspect("tenant", id).await.unwrap().unwrap();
    (job.status, job.attempts, job.last_error)
}

async fn eligible_at(pool: &PgPool, id: Uuid) -> DateTime<Utc> {
    sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id=$1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn sender_rules_fence_retry_terminal_pause_and_circuit_on_actual_outbox_claims(pool: PgPool) {
    let store = Store::new(pool.clone());
    let mut rules = PolicySet::default();
    rules.global(rule(TransportError::Rejected, vec![], Action::Discard));
    rules.global(rule(TransportError::Oversized, vec![], Action::DeadLetter));
    rules.endpoint(
        "retry",
        rule(
            TransportError::Transient,
            vec![Step::new(Action::Schedule(DELAY))],
            Action::DeadLetter,
        ),
    );
    rules.endpoint(
        "override",
        rule(TransportError::Rejected, vec![], Action::DeadLetter),
    );
    rules.endpoint(
        "pause",
        rule(
            TransportError::Rejected,
            vec![Step::new(Action::Schedule(DELAY)).pausing(DELAY)],
            Action::DeadLetter,
        ),
    );
    rules.message(
        Message::NAME,
        rule(TransportError::Transient, vec![], Action::Discard),
    );
    let circuit = || {
        CircuitBreaker::new(CircuitOptions {
            pause: DELAY,
            minimum_samples: 1,
            maximum_samples: 8,
            failure_basis_points: 10000,
            ..CircuitOptions::default()
        })
        .unwrap()
    };
    let mut policies = SendingPolicies::new(rules);
    for alias in [
        "retry",
        "override",
        "oversized",
        "unroutable",
        "circuit",
        "pause",
        "global",
    ] {
        policies.register(alias, Some(circuit())).unwrap();
    }
    let sender = Sender::default();
    let outbox = OutboxWorker::new(store.clone(), sender.clone(), RetryPolicy::default())
        .with_sending_policies(policies);

    let (ids, first_message) = stage(
        &store,
        1,
        &[
            (DeliveryKind::Remote, "retry"),
            (DeliveryKind::Local, "handler"),
        ],
    )
    .await;
    let mut inbox = Worker::new(store.clone(), RetryPolicy::default());
    inbox
        .handle("handler", Codecs::default(), |message: Message, _| {
            assert_eq!(message.0, 1);
            Box::pin(async { Ok(()) })
        })
        .unwrap();
    assert_eq!(inbox.run_once(1).await.unwrap(), 1);
    let before = Utc::now();
    assert_eq!(outbox.run_once_for("retry", 1).await.unwrap(), 1);
    let retry_due = eligible_at(&pool, ids[0]).await;
    assert!(retry_due >= before + TimeDelta::seconds(5));
    assert!(retry_due <= Utc::now() + TimeDelta::seconds(5));
    assert_eq!(
        state(&store, ids[0]).await,
        (JobStatus::Ready, 1, Some("publish-transient".into()))
    );
    assert_eq!(state(&store, ids[1]).await, (JobStatus::Completed, 1, None));

    for (number, alias, status, code) in [
        (2, "override", JobStatus::Dead, "publish-rejected"),
        (2, "global", JobStatus::Discarded, "publish-rejected"),
        (3, "oversized", JobStatus::Dead, "publish-oversized"),
        (4, "unroutable", JobStatus::Dead, "publish-unroutable"),
    ] {
        let (ids, _) = stage(&store, number, &[(DeliveryKind::Remote, alias)]).await;
        assert_eq!(outbox.run_once_for(alias, 1).await.unwrap(), 1);
        assert_eq!(state(&store, ids[0]).await, (status, 1, Some(code.into())));
        if alias == "override" {
            let (neighbor, _) = stage(&store, 0, &[(DeliveryKind::Remote, alias)]).await;
            assert_eq!(outbox.run_once_for(alias, 1).await.unwrap(), 1);
            assert_eq!(
                state(&store, neighbor[0]).await,
                (JobStatus::Completed, 1, None)
            );
        }
    }

    let mut parked = Vec::new();
    for (number, alias) in [(5, "circuit"), (6, "pause")] {
        let (fault, _) = stage(&store, number, &[(DeliveryKind::Remote, alias)]).await;
        assert_eq!(outbox.run_once_for(alias, 1).await.unwrap(), 1);
        let (queued, message) = stage(&store, 0, &[(DeliveryKind::Remote, alias)]).await;
        assert_eq!(outbox.run_once_for(alias, 1).await.unwrap(), 1);
        assert_eq!(state(&store, queued[0]).await, (JobStatus::Ready, 0, None));
        assert!(!sender.0.lock().unwrap().contains_key(&message));
        parked.push((alias, fault[0], queued[0], message));
    }
    let mut due = retry_due;
    for (_, fault, queued, _) in &parked {
        due = due
            .max(eligible_at(&pool, *fault).await)
            .max(eligible_at(&pool, *queued).await);
    }
    let sleep = (due - Utc::now()).to_std().unwrap_or_default();
    tokio::time::sleep(sleep + Duration::from_millis(50)).await;
    assert_eq!(
        outbox
            .run_once_for_receipt("tenant", "retry", &ids[..1])
            .await
            .unwrap(),
        1
    );
    assert_eq!(state(&store, ids[0]).await, (JobStatus::Completed, 2, None));
    assert_eq!(state(&store, ids[1]).await, (JobStatus::Completed, 1, None));
    assert_eq!(sender.0.lock().unwrap()[&first_message], 2);
    for (alias, fault, queued, message) in parked {
        for _ in 0..2 {
            assert_eq!(outbox.run_once_for(alias, 1).await.unwrap(), 1);
        }
        assert_eq!(state(&store, fault).await, (JobStatus::Completed, 2, None));
        assert_eq!(state(&store, queued).await, (JobStatus::Completed, 1, None));
        assert_eq!(sender.0.lock().unwrap()[&message], 1);
    }
    println!(
        "endpoint rule beat global and bypassed its fallback circuit; classified terminal jobs; retries kept identity and did not change the local attempt; two paused sends stayed unacknowledged before automatic resume"
    );
}
