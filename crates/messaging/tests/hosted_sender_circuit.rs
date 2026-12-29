//! One real PostgreSQL outbox loop, with scripted broker confirmations.
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, PollSettings, RestartPolicy, postgres_outbox};
use raddle_policies::{
    Action, CircuitBreaker, CircuitOptions, ErrorFilter, Jitter, Plan, PolicySet, Rule, Step, Tail,
};
use raddle_postgres::{
    Delivery, DeliveryKind, JobStatus, OutboxWorker, RetryPolicy, SendingPolicies, Store,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::time::{Instant, sleep, timeout};
use uuid::Uuid;

const PAUSE: Duration = Duration::from_millis(1500);
const BASE_MS: i64 = 150;
const FIXED_MS: i64 = 500;

#[derive(Serialize, Deserialize)]
struct Work(u8);

impl WireMessage for Work {
    const NAME: &'static str = "test.hosted-sender-circuit";
    const VERSION: u32 = 1;
}

#[derive(Debug)]
struct Call {
    destination: String,
    message: Uuid,
    at: DateTime<Utc>,
    elapsed: Instant,
}

#[derive(Clone, Default)]
struct Broker(Arc<Mutex<Vec<Call>>>);

impl Transport for Broker {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        let mut calls = self.0.lock().unwrap();
        let prior = calls
            .iter()
            .filter(|c| c.destination == destination)
            .count();
        calls.push(Call {
            destination: destination.into(),
            message: envelope.id(),
            at: Utc::now(),
            elapsed: Instant::now(),
        });
        // A's first send and first probe fail, whichever eligible ID probes.
        if destination != "healthy" && prior < 2 {
            Err(TransportError::Transient)
        } else {
            Ok(())
        }
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn hosted_sender_reopens_after_a_failed_probe_and_preserves_queued_work(pool: PgPool) {
    // Observe committed transitions without racing the next claim. A failed
    // send retains its attempt; parking an unsent claim gives the attempt back.
    sqlx::raw_sql(
        "CREATE TABLE observed_ready (
             job uuid, attempts int, parked bool, due timestamptz, observed timestamptz
         );
         CREATE FUNCTION observe_ready() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO observed_ready VALUES
               (NEW.id, NEW.attempts, NEW.attempts < OLD.attempts, NEW.available_at, clock_timestamp());
             RETURN NEW;
         END $$;
         CREATE TRIGGER observe_ready AFTER UPDATE ON raddle_jobs FOR EACH ROW
             WHEN (OLD.status='active' AND NEW.status='ready') EXECUTE FUNCTION observe_ready();",
    ).execute(&pool).await.unwrap();

    let store = Store::new(pool.clone());
    let mut scope = store.begin().await.unwrap();
    let mut jobs = Vec::new();
    let start = Utc::now() - TimeDelta::seconds(1);
    for (n, alias) in ["fault", "fault", "healthy", "fixed", "fallback"]
        .into_iter()
        .enumerate()
    {
        let envelope = Envelope::encode(&Work(n as u8)).unwrap();
        let due = start + TimeDelta::milliseconds(n as i64);
        let delivery = Delivery::new(DeliveryKind::Remote, alias, due);
        let ids = scope
            .stage("source", "tenant", &envelope, &[delivery])
            .await
            .unwrap();
        jobs.push((ids[0], envelope.id()));
    }
    scope.commit(Utc::now()).await.unwrap();

    let mut rules = PolicySet::default();
    rules.endpoint(
        "fixed",
        Rule {
            filter: ErrorFilter::any(),
            plan: Plan::new(
                vec![Step::new(Action::Schedule(Duration::from_millis(FIXED_MS as u64))); 2],
                Tail::Terminal(Action::DeadLetter),
                Jitter::None,
            )
            .unwrap(),
        },
    );
    let circuit = || {
        CircuitBreaker::new(CircuitOptions {
            minimum_samples: 1,
            failure_basis_points: 10_000,
            pause: PAUSE,
            ..Default::default()
        })
        .unwrap()
    };
    let mut policies = SendingPolicies::new(rules);
    policies.register("fault", Some(circuit())).unwrap();
    policies.register("healthy", None).unwrap();
    policies.register("fixed", Some(circuit())).unwrap();
    policies.register("fallback", None).unwrap();
    let retry = RetryPolicy::try_new(
        Duration::from_millis(BASE_MS as u64),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .unwrap();
    let broker = Broker::default();
    let worker = Arc::new(
        OutboxWorker::new(store.clone(), broker.clone(), retry).with_sending_policies(policies),
    );
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    let poll = PollSettings::new(1, Duration::from_millis(10)).unwrap();
    host.service("outbox", RestartPolicy::NEVER, move |ctx| {
        let worker = worker.clone();
        async move { postgres_outbox(&worker, poll, ctx).await }
    })
    .unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let drained = timeout(Duration::from_secs(20), async {
        loop {
            let count: i64 =
                sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE status='completed'")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if count == 5 {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    stop.shutdown();
    task.await.unwrap().unwrap();
    drained.unwrap();
    let calls = Arc::into_inner(broker.0).unwrap().into_inner().unwrap();
    let fault: Vec<_> = calls.iter().filter(|c| c.destination == "fault").collect();
    assert_eq!(fault.len(), 4, "{calls:?}");
    assert_eq!(fault[0].message, jobs[0].1);
    for i in 0..2 {
        assert!(
            fault[i + 1].elapsed.duration_since(fault[i].elapsed) >= PAUSE,
            "{calls:?}"
        );
    }
    // Neither FIFO nor a specific probe ID is guaranteed after parking.
    assert!(fault[2..].iter().any(|c| c.message == jobs[0].1));
    assert!(fault[2..].iter().any(|c| c.message == jobs[1].1));
    let healthy: DateTime<Utc> =
        sqlx::query_scalar("SELECT completed_at FROM raddle_jobs WHERE id=$1")
            .bind(jobs[2].0)
            .fetch_one(&pool)
            .await
            .unwrap();
    let (parked, due): (DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(
        "SELECT observed,due FROM observed_ready WHERE job=$1 AND parked AND attempts=0 ORDER BY observed LIMIT 1",
    ).bind(jobs[1].0).fetch_one(&pool).await.unwrap();
    assert!(fault[0].at <= parked && parked <= healthy && healthy < due);
    assert!(due <= fault[1].at || fault[1].message == jobs[0].1);
    let extended: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM observed_ready WHERE parked AND job IN ($1,$2)
         AND observed BETWEEN $3 AND $4 AND due > $5 AND observed < due)",
    )
    .bind(jobs[0].0)
    .bind(jobs[1].0)
    .bind(fault[1].at)
    .bind(fault[2].at)
    .bind(due)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(extended);
    let unrelated_parked: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM observed_ready WHERE parked AND job NOT IN ($1,$2))",
    )
    .bind(jobs[0].0)
    .bind(jobs[1].0)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        !unrelated_parked,
        "the fixed rule must bypass its fallback circuit"
    );

    for (index, (job, id)) in jobs.into_iter().enumerate() {
        let state = store.inspect("tenant", job).await.unwrap().unwrap();
        let sends: Vec<_> = calls.iter().filter(|c| c.message == id).collect();
        assert_eq!(state.status, JobStatus::Completed);
        assert_eq!(state.message_id, id);
        assert_eq!(state.attempts as usize, sends.len());
        if index < 2 {
            continue;
        }
        if index == 2 {
            assert_eq!(sends.len(), 1);
            assert_eq!(sends[0].destination, "healthy");
            assert!(sends[0].at >= parked && sends[0].at <= healthy);
            continue;
        }
        assert_eq!(sends.len(), 3);
        let retries: Vec<(DateTime<Utc>, DateTime<Utc>)> = sqlx::query_as(
            "SELECT due,observed FROM observed_ready WHERE job=$1 AND NOT parked ORDER BY attempts",
        )
        .bind(job)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(retries.len(), 2);
        for (i, (due, observed)) in retries.into_iter().enumerate() {
            let base = BASE_MS << i;
            let delay = TimeDelta::milliseconds(if index == 3 {
                FIXED_MS
            } else {
                base + i64::from(job.as_bytes()[0]) * base / 1024
            });
            // PostgreSQL stores whole microseconds; the failure clock is
            // sampled between the publish call and its committed ready update.
            assert!(due >= sends[i].at + delay - TimeDelta::microseconds(1));
            assert!(due <= observed + delay);
            assert!(sends[i + 1].at >= due);
        }
    }
}
