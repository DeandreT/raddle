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
            (7, _) => Err(TransportError::Transient),
            (1 | 5, 1) => Err(TransportError::Transient),
            (2 | 6, 1) => Err(TransportError::Rejected),
            (3, 1) => Err(TransportError::Oversized),
            (4, 1) => Err(TransportError::Unroutable),
            _ => Ok(()),
        }
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn repair_runs_only_for_the_selected_send_slot_before_retry(pool: PgPool) {
    let store = Store::new(pool.clone());
    let sender = Sender::default();
    let mut rules = PolicySet::default();
    rules.global(rule(TransportError::Transient, vec![], Action::Discard));
    let (tx, mut trace) = tokio::sync::mpsc::unbounded_channel();
    let mut plan = Plan::new(
        vec![Step::new(Action::Immediate); 2],
        Tail::Terminal(Action::DeadLetter),
        Jitter::None,
    )
    .unwrap();
    for slot in 1..=2 {
        let tx = tx.clone();
        let pool = pool.clone();
        plan = plan.with_recovery(slot, move |err| {
            let tx = tx.clone();
            let pool = pool.clone();
            Box::pin(async move {
                assert_eq!(err.downcast_ref(), Some(&TransportError::Transient));
                let attempt: i32 = sqlx::query_scalar("SELECT j.attempts FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id WHERE j.status='active' AND p.uncertain AND p.handling=0")
                    .fetch_one(&pool).await.unwrap();
                tx.send((slot, attempt)).unwrap();
                Ok(())
            })
        }, None).unwrap();
    }
    rules.endpoint(
        "repair",
        Rule {
            filter: ErrorFilter::any(),
            plan,
        },
    );
    let mut policies = SendingPolicies::new(rules);
    policies
        .register(
            "repair",
            Some(
                CircuitBreaker::new(CircuitOptions {
                    minimum_samples: 1,
                    failure_basis_points: 10000,
                    ..Default::default()
                })
                .unwrap(),
            ),
        )
        .unwrap();
    let worker = OutboxWorker::new(store.clone(), sender.clone(), RetryPolicy::default())
        .with_sending_policies(policies);
    for (number, count, status) in [(1, 2, JobStatus::Completed), (7, 3, JobStatus::Dead)] {
        let (ids, message) = stage(&store, number, &[(DeliveryKind::Remote, "repair")]).await;
        for attempt in 1..=count {
            assert_eq!(worker.run_once_for("repair", 1).await.unwrap(), 1);
            let state = state(&store, ids[0]).await;
            assert_eq!(state.1, attempt);
            if attempt < count {
                assert_eq!(state.0, JobStatus::Ready);
                assert_eq!(
                    trace.try_recv().unwrap(),
                    (attempt as usize, attempt as i32)
                );
            } else {
                assert_eq!(state.0, status);
            }
            assert!(trace.try_recv().is_err());
        }
        assert_eq!(sender.0.lock().unwrap()[&message], count as usize);
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn failed_stopped_and_timed_out_repairs_require_audited_reconciliation(pool: PgPool) {
    use raddle_policies::DriverError;
    use raddle_postgres::endpoint_policies::PolicyRecovery;
    use tokio::sync::{mpsc, watch};
    let store = Store::new(pool.clone());
    let sender = Sender::default();
    for alias in ["failed", "stopped", "timeout", "dropped"] {
        let (tx, mut entered) = mpsc::unbounded_channel();
        let plan = Plan::do_then_retry(2, move |_| {
            tx.send(()).unwrap();
            Box::pin(async move {
                if alias == "failed" {
                    Err(DriverError::RecoveryFailed)
                } else {
                    std::future::pending().await
                }
            })
        })
        .unwrap();
        let mut rules = PolicySet::default();
        rules.endpoint(
            alias,
            Rule {
                filter: ErrorFilter::any(),
                plan,
            },
        );
        let mut policies = SendingPolicies::new(rules);
        policies.register(alias, None).unwrap();
        let delay = Duration::from_secs(1);
        let retry =
            RetryPolicy::try_new(delay, delay, if alias == "timeout" { delay } else { DELAY })
                .unwrap();
        let worker =
            OutboxWorker::new(store.clone(), sender.clone(), retry).with_sending_policies(policies);
        let (ids, message) = stage(&store, 1, &[(DeliveryKind::Remote, alias)]).await;
        let (stop, rx) = watch::channel(false);
        {
            let mut run = std::pin::pin!(worker.run_once_until_shutdown(1, rx));
            if matches!(alias, "stopped" | "dropped") {
                tokio::select! {
                    result = &mut run => panic!("unexpected repair outcome {result:?}"),
                    entry = entered.recv() => assert_eq!(entry,Some(())),
                }
                stop.send_replace(true);
            }
            if alias != "dropped" {
                assert_eq!(
                    tokio::time::timeout(DELAY, &mut run)
                        .await
                        .unwrap()
                        .unwrap(),
                    1
                );
            }
        }
        if matches!(alias, "failed" | "timeout") {
            entered.try_recv().unwrap();
        }
        let id = ids[0];
        assert_eq!(
            state(&store, id).await,
            (JobStatus::Active, 1, Some("send-repair-uncertain".into()))
        );
        sqlx::query(
            "UPDATE raddle_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1",
        )
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(
            store
                .discard_and_release_outgoing("tenant", alias, &[], &ids, "operator", "expired")
                .await
                .unwrap()
                .released,
            0
        );
        assert_eq!(
            worker
                .run_once_for_receipt("tenant", alias, &ids)
                .await
                .unwrap(),
            0
        );
        let (neighbor, _) = stage(&store, 0, &[(DeliveryKind::Remote, alias)]).await;
        assert_eq!(worker.run_once(8).await.unwrap(), 1);
        assert_eq!(state(&store, neighbor[0]).await.0, JobStatus::Completed);
        assert_eq!(sender.0.lock().unwrap()[&message], 1);
        assert!(
            store
                .recover_policy_uncertain(
                    "tenant",
                    id,
                    PolicyRecovery::Idempotent,
                    "operator",
                    "verified fixture effects",
                    Utc::now()
                )
                .await
                .unwrap()
        );
        assert_eq!(worker.run_once(1).await.unwrap(), 1);
        assert_eq!(state(&store, id).await, (JobStatus::Completed, 2, None));
        assert!(entered.try_recv().is_err());
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn repair_admission_obeys_stop_and_deadline_before_callback(pool: PgPool) {
    use sqlx::{Postgres, Transaction, postgres::PgPoolOptions};
    use tokio::{
        sync::{mpsc, watch},
        time::timeout,
    };

    struct Block {
        pool: PgPool,
        held: mpsc::UnboundedSender<Transaction<'static, Postgres>>,
    }
    impl Transport for Block {
        async fn publish(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
            let mut tx = self.pool.begin().await.unwrap();
            sqlx::query(
                "SELECT id FROM raddle_jobs WHERE message_id=$1 AND status='active' FOR UPDATE",
            )
            .bind(envelope.id())
            .fetch_one(&mut *tx)
            .await
            .unwrap();
            self.held.send(tx).unwrap();
            Err(TransportError::Transient)
        }
    }

    for (alias, block_pool, shutdown) in [
        ("pool-stop", true, true),
        ("row-stop", false, true),
        ("pool-deadline", true, false),
        ("row-deadline", false, false),
    ] {
        let single = PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let store = Store::new(single.clone());
        let (held, mut locked) = mpsc::unbounded_channel();
        let sender = Block {
            pool: if block_pool {
                single.clone()
            } else {
                pool.clone()
            },
            held,
        };
        let (entry, mut called) = mpsc::unbounded_channel();
        let plan = Plan::do_then_retry(2, move |_| {
            entry.send(()).unwrap();
            Box::pin(async { Ok(()) })
        })
        .unwrap();
        let mut rules = PolicySet::default();
        rules.endpoint(
            alias,
            Rule {
                filter: ErrorFilter::any(),
                plan,
            },
        );
        let mut policies = SendingPolicies::new(rules);
        policies.register(alias, None).unwrap();
        let second = Duration::from_secs(1);
        let retry =
            RetryPolicy::try_new(second, second, if shutdown { DELAY } else { second }).unwrap();
        let worker =
            OutboxWorker::new(store.clone(), sender, retry).with_sending_policies(policies);
        let (ids, _) = stage(&store, 1, &[(DeliveryKind::Remote, alias)]).await;
        let (stop, rx) = watch::channel(false);
        let mut run = std::pin::pin!(worker.run_once_until_shutdown(1, rx));
        let mut lock = tokio::select! {
            result = &mut run => panic!("unexpected pre-guard result {result:?}"),
            tx = locked.recv() => tx.unwrap(),
        };
        assert!(timeout(Duration::from_millis(150), &mut run).await.is_err());
        if block_pool {
            assert!(single.try_acquire().is_none());
        } else {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                WHERE datname=current_database() AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))",
            )
            .fetch_one(&mut *lock)
            .await
            .unwrap();
            assert!(waiting);
        }
        if shutdown {
            stop.send_replace(true);
        }
        // The blocker stays in place until after the worker returns.
        assert_eq!(
            timeout(second + second, &mut run).await.unwrap().unwrap(),
            1
        );
        lock.rollback().await.unwrap();
        // Using the sole worker connection waits for any dropped transaction
        // to roll back before checking for a late marker or transition.
        assert_eq!(state(&store, ids[0]).await, (JobStatus::Active, 1, None));
        let marked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM raddle_policy_attempts WHERE job_id=$1)",
        )
        .bind(ids[0])
        .fetch_one(&single)
        .await
        .unwrap();
        assert!(!marked);
        assert!(called.try_recv().is_err());
        assert!(locked.try_recv().is_err());
        single.close().await;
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
async fn sender_cooldown_releases_the_claim_and_retries_once_at_eligibility(pool: PgPool) {
    let store = Store::new(pool.clone());
    let (ids, original) = stage(
        &store,
        1,
        &[
            (DeliveryKind::Remote, "cooldown"),
            (DeliveryKind::Local, "handler"),
        ],
    )
    .await;
    let mut inbox = Worker::new(store.clone(), RetryPolicy::default());
    inbox
        .handle("handler", Codecs::default(), |_: Message, _| {
            Box::pin(async { Ok(()) })
        })
        .unwrap();
    assert_eq!(inbox.run_once(1).await.unwrap(), 1);
    assert_eq!(state(&store, ids[1]).await, (JobStatus::Completed, 1, None));

    // Only the recovery worker sees this clock. Advance its cutoff and settlement
    // time together without sleeping or editing the job's eligibility.
    sqlx::raw_sql(
        "CREATE SCHEMA fixture;
         CREATE TABLE fixture.instant (at_utc timestamptz NOT NULL);
         CREATE FUNCTION fixture.clock_timestamp() RETURNS timestamptz LANGUAGE SQL
             AS 'SELECT at_utc FROM fixture.instant';",
    )
    .execute(&pool)
    .await
    .unwrap();
    let start = eligible_at(&pool, ids[0]).await + TimeDelta::hours(1);
    sqlx::query("INSERT INTO fixture.instant VALUES ($1)")
        .bind(start)
        .execute(&pool)
        .await
        .unwrap();
    let controlled = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .options([("search_path", "fixture,pg_catalog,public")]),
        )
        .await
        .unwrap();
    let mut rules = PolicySet::default();
    rules.endpoint(
        "cooldown",
        rule(
            TransportError::Transient,
            vec![Step::new(Action::Cooldown(DELAY))],
            Action::DeadLetter,
        ),
    );
    let mut policies = SendingPolicies::new(rules);
    policies.register("cooldown", None).unwrap();
    let sender = Sender::default();
    let outbox = OutboxWorker::new(
        Store::new(controlled.clone()),
        sender.clone(),
        RetryPolicy::default(),
    )
    .with_sending_policies(policies);
    let pass = || async {
        let report = outbox
            .run_recovery_pass(1, Duration::from_secs(30))
            .await
            .unwrap();
        assert!(!report.has_more_work());
        report.claimed
    };
    assert_eq!(pass().await, 1);
    let due = start + TimeDelta::from_std(DELAY).unwrap();
    let waiting = (JobStatus::Ready, 1, Some("publish-transient".into()));
    assert_eq!(state(&store, ids[0]).await, waiting);
    let released: (DateTime<Utc>, bool) = sqlx::query_as(
        "SELECT available_at, owner IS NULL AND lease_until IS NULL FROM raddle_jobs WHERE id=$1",
    )
    .bind(ids[0])
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(released, (due, true));

    let (peer, sibling) = stage(&store, 0, &[(DeliveryKind::Remote, "cooldown")]).await;
    let advance = |at: DateTime<Utc>| {
        sqlx::query("UPDATE fixture.instant SET at_utc=$1")
            .bind(at)
            .execute(&pool)
    };
    advance(due - TimeDelta::microseconds(1)).await.unwrap();
    assert_eq!(pass().await, 1);
    assert_eq!(pass().await, 0);
    assert_eq!(
        state(&store, peer[0]).await,
        (JobStatus::Completed, 1, None)
    );
    assert_eq!(state(&store, ids[0]).await, waiting);
    assert_eq!(eligible_at(&pool, ids[0]).await, due);
    assert_eq!(sender.0.lock().unwrap()[&original], 1);

    advance(due).await.unwrap();
    assert_eq!(pass().await, 1);
    assert_eq!(pass().await, 0);
    assert_eq!(state(&store, ids[0]).await, (JobStatus::Completed, 2, None));
    let completed: DateTime<Utc> =
        sqlx::query_scalar("SELECT completed_at FROM raddle_jobs WHERE id=$1")
            .bind(ids[0])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(completed, due);
    assert_eq!(state(&store, ids[1]).await, (JobStatus::Completed, 1, None));
    assert_eq!(
        state(&store, peer[0]).await,
        (JobStatus::Completed, 1, None)
    );
    assert_eq!(
        *sender.0.lock().unwrap(),
        HashMap::from([(original, 2), (sibling, 1)])
    );
    controlled.close().await;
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
