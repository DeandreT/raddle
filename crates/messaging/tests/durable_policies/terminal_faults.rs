use super::{
    Action, DurableEndpoint, EndpointPolicies, Envelope, ErrorFilter, Handler, Jitter, JobStatus,
    LocalOnlyFlush, PgPool, Plan, PolicySet, ReplaySafety, RetryPolicy, Rule, Store, Tail,
    TypedFailure, Uuid, WireMessage, Work, schema, stage, stage_envelope,
};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle_messaging::{BusBuilder, tracking::ActivityKind};
use raddle_policies::{FailureDisposition, Fault, FaultOptions};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;

#[path = "../support/failure_capture.rs"]
mod failure_capture;

const BOUND: Duration = Duration::from_secs(30);
const NOTIFICATION_BUDGET: Duration = Duration::from_secs(45);
const DEADLINE_MARGIN: Duration = Duration::from_secs(1);
const DESTINATION: &str = "notifications";

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn decoded_cooldown_expiry_publishes_only_after_commit(pool: PgPool) {
    use raddle_messaging::AttemptFailureTrace;
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::layer::SubscriberExt;

    schema(&pool).await;
    let store = Store::new(pool.clone());
    // Reject the second endpoint's expiry at COMMIT, after a successful UPDATE.
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'expiry refused'; END $$;
         CREATE CONSTRAINT TRIGGER refuse_expiry AFTER UPDATE ON raddle_jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
         WHEN (NEW.destination='refuse' AND NEW.last_error='expired')
         EXECUTE FUNCTION refuse_expiry();",
    )
    .execute(&pool)
    .await
    .unwrap();
    for name in ["orders", "refuse", "disabled"] {
        let original = original_with_tenant_hint(42);
        let id = stage_envelope(&store, name, &original).await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let (sends, mut received) = mpsc::unbounded_channel();
        let handler = Arc::new(Handler::new(42));
        let mut worker =
            DurableEndpoint::new(store.clone(), name, 1, RetryPolicy::default()).unwrap();
        worker
            .policies(super::policies(Action::Cooldown(Duration::from_secs(2))))
            .unwrap();
        worker
            .handle_policy_with_labeled_faults::<Work, _, _>(
                handler.clone(),
                Arc::new(LocalOnlyFlush),
                ReplaySafety::Transactional,
                DESTINATION,
                FaultProbe {
                    pool: pool.clone(),
                    original: id,
                    sends,
                    attempts: attempts.clone(),
                    cancelled: None,
                },
                FaultOptions {
                    enabled: name != "disabled",
                    include_discard: false,
                },
                raddle_messaging::FaultLabels::new("orders.Refused").unwrap(),
            )
            .unwrap();
        let bus = BusBuilder::new(RuntimeBuilder::default().build()).build();
        worker.message_bus(bus.clone());
        worker.trace_attempt_failures(AttemptFailureTrace::Redacted);
        let capture = failure_capture::Capture::default();
        let subscriber =
            tracing::Dispatch::new(tracing_subscriber::registry().with(capture.clone()));
        let session = bus.track_activity().unwrap();
        sqlx::query("UPDATE raddle_jobs SET expires_at=$2 WHERE id=$1")
            .bind(id)
            .bind(Utc::now() + chrono::TimeDelta::seconds(1))
            .execute(&pool)
            .await
            .unwrap();
        let result = worker.run_once().with_subscriber(subscriber.clone()).await;
        assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
        assert_eq!(handler.disposed.load(Ordering::SeqCst), 1);
        let writes: i64 = sqlx::query_scalar("SELECT count(*) FROM business")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(writes, 0);
        let state = settlement(&pool, id).await;
        if name == "disabled" {
            assert_eq!(result.unwrap(), 1);
            assert_eq!(state.status, "active");
            // A later sweep can quarantine this job but has no typed failure.
            assert!(
                store
                    .claim_policy_for(name, 1, BOUND, Utc::now() + chrono::TimeDelta::minutes(2))
                    .with_subscriber(subscriber)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_terminal(&settlement(&pool, id).await, "dead", "expired");
            assert_eq!(attempts.load(Ordering::SeqCst), 0);
        } else if name == "refuse" {
            assert!(
                matches!(result, Err(raddle_postgres::Error::Database(sqlx::Error::Database(error))) if error.message() == "expiry refused")
            );
            assert_eq!(state.status, "active");
            assert_eq!(attempts.load(Ordering::SeqCst), 0);
        } else {
            assert_eq!(result.unwrap(), 1);
            let sent = received.try_recv().unwrap();
            assert_terminal(&sent.settled, "dead", "expired");
            assert_eq!(sent.settled, state);
            assert_fault(&sent, name, &original, FailureDisposition::Expired);
            let fault: Fault<Work> = sent.envelope.decode().unwrap();
            assert_eq!(fault.exception.summary, "orders.Refused");
            assert_eq!(
                worker.run_once().with_subscriber(subscriber).await.unwrap(),
                0
            );
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
        }
        assert!(received.try_recv().is_err());
        // Only the rolled-back handler ran. Expiry admission is not another attempt.
        capture.assert_events(&[(
            std::any::type_name::<TypedFailure>(),
            Some(("execution", "handler")),
        )]);
        let history = session.history();
        let records = &history.records;
        assert_eq!(records.len(), if name == "orders" { 2 } else { 1 });
        assert_eq!(records[0].kind, ActivityKind::Received);
        if name == "orders" {
            assert_eq!(records[1].kind, ActivityKind::Failed);
        }
        for record in records {
            assert_eq!(record.message_id, original.id());
            assert_eq!(record.delivery_id, Some(id));
        }
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn retry_expiry_requires_the_live_rolled_back_attempt(pool: PgPool) {
    use raddle_postgres::{Error, endpoint_policies::PolicyRetry};

    schema(&pool).await;
    let store = Store::new(pool.clone());
    let id = stage(&store, "orders", 42).await;
    let now = Utc::now();
    let expired = now + chrono::TimeDelta::seconds(10);
    sqlx::query("UPDATE raddle_jobs SET expires_at=$2 WHERE id=$1")
        .bind(id)
        .bind(expired)
        .execute(&pool)
        .await
        .unwrap();
    let claim = store
        .claim_policy_for("orders", 1, BOUND, now)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        store
            .begin_policy_attempt(&claim, BOUND, now)
            .await
            .unwrap(),
        1
    );
    let retry =
        |count, time, stop| store.begin_policy_retry(&claim, count, BOUND, time, move || stop);
    assert!(matches!(retry(1, now, false).await, Err(Error::StaleClaim)));
    store.policy_rolled_back(&claim, now).await.unwrap();
    assert_eq!(retry(1, now, false).await.unwrap(), PolicyRetry::Started(2));
    store.policy_rolled_back(&claim, now).await.unwrap();
    let before = settlement(&pool, id).await;
    assert!(matches!(
        retry(1, expired, false).await,
        Err(Error::StaleClaim)
    ));
    assert_eq!(
        retry(2, expired, true).await.unwrap(),
        PolicyRetry::Cancelled
    );
    assert_eq!(settlement(&pool, id).await, before);
    assert_eq!(
        retry(2, expired, false).await.unwrap(),
        PolicyRetry::Expired
    );
    assert!(matches!(
        retry(2, expired, false).await,
        Err(Error::StaleClaim)
    ));
    let after = settlement(&pool, id).await;
    assert_eq!(after.status, "dead");
    assert_eq!(after.handling, 2);
    assert_eq!(after.last_error.as_deref(), Some("expired"));
    assert!(after.released && !after.uncertain);

    // A replacement owner has a live lease when the message expires. The
    // prior owner's error cannot authorize a terminal write for that generation.
    let id = stage(&store, "replacement", 43).await;
    let now = Utc::now();
    let expiry = now + chrono::TimeDelta::seconds(45);
    sqlx::query("UPDATE raddle_jobs SET expires_at=$2 WHERE id=$1")
        .bind(id)
        .bind(expiry)
        .execute(&pool)
        .await
        .unwrap();
    let take = |at| store.claim_policy_for("replacement", 1, BOUND, at);
    let old = take(now).await.unwrap().pop().unwrap();
    let count = store.begin_policy_attempt(&old, BOUND, now).await.unwrap();
    store.policy_rolled_back(&old, now).await.unwrap();
    assert!(matches!(
        store
            .begin_policy_retry(
                &old,
                count,
                BOUND,
                now + chrono::TimeDelta::seconds(34),
                || false
            )
            .await,
        Err(Error::StaleClaim)
    ));
    let unchanged = settlement(&pool, id).await;
    assert!(matches!(
        store
            .begin_policy_retry(&old, count, BOUND, expiry, || false)
            .await,
        Err(Error::StaleClaim)
    ));
    assert_eq!(settlement(&pool, id).await, unchanged);
    let successor = take(now + chrono::TimeDelta::seconds(35))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(successor.id(), id);
    let held = settlement(&pool, id).await;
    assert!(matches!(
        store
            .begin_policy_retry(&old, count, BOUND, expiry, || false)
            .await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        store
            .begin_policy_retry(&successor, count, BOUND, expiry, || false)
            .await,
        Err(Error::StaleClaim)
    ));
    assert_eq!(settlement(&pool, id).await, held);
}

#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
struct Settlement {
    job: String,
    status: String,
    last_error: Option<String>,
    released: bool,
    handling: i64,
    uncertain: bool,
}

async fn settlement(pool: &PgPool, id: Uuid) -> Settlement {
    sqlx::query_as(
        "SELECT row_to_json(j)::text AS job, j.status, j.last_error,
                (j.owner IS NULL AND j.lease_until IS NULL) AS released, p.handling, p.uncertain
         FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id
         WHERE j.id=$1 AND j.tenant='tenant'",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap()
}

struct Observation {
    entered_at: Instant,
    destination: String,
    tenant: Option<String>,
    envelope: Envelope,
    settled: Settlement,
}

struct FaultProbe {
    pool: PgPool,
    original: Uuid,
    sends: mpsc::UnboundedSender<Observation>,
    attempts: Arc<AtomicUsize>,
    cancelled: Option<Arc<AtomicBool>>,
}

struct PendingSend<'a>(&'a AtomicBool);

impl Drop for PendingSend<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl Transport for FaultProbe {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        panic!("terminal notifications must carry trusted tenant scope");
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        let entered_at = Instant::now();
        let settled = settlement(&self.pool, self.original).await;
        let pending = self.cancelled.as_deref().map(PendingSend);
        self.sends
            .send(Observation {
                entered_at,
                destination: destination.to_owned(),
                tenant: tenant.map(str::to_owned),
                envelope: envelope.clone(),
                settled,
            })
            .unwrap_or_else(|_| panic!("fault observer was dropped"));
        if let Some(_pending) = pending {
            // Only the endpoint's deadline can finish this invocation.
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

fn endpoint(
    store: &Store,
    name: &str,
    action: Action,
    handler: &Arc<Handler>,
    probe: FaultProbe,
    options: FaultOptions,
) -> DurableEndpoint {
    let mut policies = PolicySet::default();
    policies.global(Rule {
        filter: ErrorFilter::typed::<TypedFailure>(),
        plan: Plan::new(Vec::new(), Tail::Terminal(action), Jitter::None).unwrap(),
    });
    let mut endpoint =
        DurableEndpoint::new(store.clone(), name, 1, RetryPolicy::default()).unwrap();
    endpoint.timeout(NOTIFICATION_BUDGET).unwrap();
    endpoint.policies(EndpointPolicies::new(policies)).unwrap();
    endpoint
        .handle_policy_with_faults::<Work, _, _>(
            Arc::clone(handler),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
            DESTINATION,
            probe,
            options,
        )
        .unwrap();
    endpoint
}

fn original_with_tenant_hint(value: i32) -> Envelope {
    Envelope::encode(&Work(value))
        .unwrap()
        .with_header("tenant".into(), "untrusted-tenant".into())
        .unwrap()
}

fn assert_fault(
    observation: &Observation,
    name: &str,
    original: &Envelope,
    disposition: FailureDisposition,
) {
    assert_eq!(observation.destination, DESTINATION);
    assert_eq!(observation.tenant.as_deref(), Some("tenant"));
    let fault: Fault<Work> = observation.envelope.decode().unwrap();
    assert_eq!(fault.message_id, original.id());
    assert_eq!(fault.message.0, original.decode::<Work>().unwrap().0);
    assert_eq!(fault.source_contract, Work::NAME);
    assert_eq!(fault.source, name);
    assert_eq!(fault.tenant.as_deref(), Some("tenant"));
    assert_eq!(
        fault.headers.get("tenant").map(String::as_str),
        Some("untrusted-tenant")
    );
    assert_eq!(fault.disposition, disposition);
    assert_eq!((fault.attempts.handling, fault.attempts.sending), (1, 0));
}

fn assert_terminal(state: &Settlement, status: &str, code: &str) {
    assert_eq!(state.status, status);
    assert_eq!(state.last_error.as_deref(), Some(code));
    assert!(state.released);
    assert_eq!(state.handling, 1);
    assert!(!state.uncertain);
}

async fn run_one(endpoint: &DurableEndpoint) -> usize {
    tokio::time::timeout(BOUND, endpoint.run_once())
        .await
        .unwrap()
        .unwrap()
}

async fn assert_progress(
    store: &Store,
    endpoint: &DurableEndpoint,
    handler: &Handler,
    name: &str,
    later: i32,
) {
    let good = stage(store, name, later).await;
    assert_eq!(run_one(endpoint).await, 1);
    assert_eq!(run_one(endpoint).await, 0);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
    assert_eq!(handler.disposed.load(Ordering::SeqCst), 2);
    let good = store.inspect("tenant", good).await.unwrap().unwrap();
    assert_eq!(good.status, JobStatus::Completed);
    assert_eq!(good.attempts, 1);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn durable_discard_fault_requires_explicit_opt_in(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    for (name, value, include_discard) in [("quiet", 10, false), ("notify", 20, true)] {
        let original = original_with_tenant_hint(value);
        let id = stage_envelope(&store, name, &original).await;
        let handler = Arc::new(Handler::new(value));
        let (sends, mut received) = mpsc::unbounded_channel();
        let attempts = Arc::new(AtomicUsize::new(0));
        let options = if include_discard {
            FaultOptions {
                enabled: true,
                include_discard: true,
            }
        } else {
            FaultOptions {
                enabled: true,
                ..FaultOptions::default()
            }
        };
        let endpoint = endpoint(
            &store,
            name,
            Action::Discard,
            &handler,
            FaultProbe {
                pool: pool.clone(),
                original: id,
                sends,
                attempts: Arc::clone(&attempts),
                cancelled: None,
            },
            options,
        );
        assert_eq!(run_one(&endpoint).await, 1);
        let expected_attempts = usize::from(include_discard);
        assert_eq!(attempts.load(Ordering::SeqCst), expected_attempts);
        let state = settlement(&pool, id).await;
        assert_terminal(&state, "completed", "policy-discard");
        if include_discard {
            let sent = received.try_recv().unwrap();
            assert_fault(&sent, name, &original, FailureDisposition::Discard);
            assert_eq!(sent.settled, state);
        }
        assert_progress(&store, &endpoint, &handler, name, value + 1).await;
        assert_eq!(attempts.load(Ordering::SeqCst), expected_attempts);
        assert!(matches!(
            received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(settlement(&pool, id).await, state);
    }
    let rows: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows, [11, 21]);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn timed_out_durable_fault_send_does_not_reopen_custody(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let name = "fault-timeout";
    let original = original_with_tenant_hint(30);
    let id = stage_envelope(&store, name, &original).await;
    let handler = Arc::new(Handler::new(30));
    let cancelled = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(AtomicUsize::new(0));
    let (sends, mut received) = mpsc::unbounded_channel();
    let endpoint = endpoint(
        &store,
        name,
        Action::DeadLetter,
        &handler,
        FaultProbe {
            pool: pool.clone(),
            original: id,
            sends,
            attempts: Arc::clone(&attempts),
            cancelled: Some(Arc::clone(&cancelled)),
        },
        FaultOptions {
            enabled: true,
            ..FaultOptions::default()
        },
    );
    let mut run = std::pin::pin!(endpoint.run_once());
    let sent = tokio::time::timeout(BOUND, async {
        tokio::select! {
            result = &mut run => panic!("endpoint returned before the held send: {result:?}"),
            sent = received.recv() => sent.unwrap(),
        }
    })
    .await
    .unwrap();
    assert_fault(&sent, name, &original, FailureDisposition::DeadLetter);
    assert_terminal(&sent.settled, "dead", "policy-dead-letter");
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(!cancelled.load(Ordering::SeqCst));
    // The endpoint starts its timer before calling the transport. Anchor to
    // transport entry, not the later observation after its real SQL read.
    let deadline = sent.entered_at + NOTIFICATION_BUDGET;
    tokio::time::pause();
    tokio::time::advance((deadline - DEADLINE_MARGIN) - Instant::now()).await;
    let pending = futures_util::poll!(&mut run).is_pending();
    let cancelled_early = cancelled.load(Ordering::SeqCst);
    let result = if pending {
        tokio::time::advance((deadline + DEADLINE_MARGIN) - Instant::now()).await;
        Some(tokio::time::timeout(DEADLINE_MARGIN, &mut run).await)
    } else {
        None
    };
    tokio::time::resume();
    assert!(
        pending,
        "fault send finished before its configured deadline"
    );
    assert!(!cancelled_early);
    let Ok(completed) = result.unwrap() else {
        panic!("fault send survived its configured deadline");
    };
    assert_eq!(completed.unwrap(), 1);
    assert!(cancelled.load(Ordering::SeqCst));

    assert_progress(&store, &endpoint, &handler, name, 31).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(settlement(&pool, id).await, sent.settled);
    let rows: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows, [31]);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 2);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn hosted_recovery_exhaustion_publishes_one_fault_before_following_work(pool: PgPool) {
    use super::{BoxFuture, CommitReceipt, Flush, Host, Notify, PostCommitError};

    struct Committed(Notify);
    impl Flush for Committed {
        fn flush<'a>(&'a self, _: &'a CommitReceipt) -> BoxFuture<'a, Result<(), PostCommitError>> {
            Box::pin(async move {
                self.0.notify_one();
                Ok(())
            })
        }
    }

    schema(&pool).await;
    let store = Store::new(pool.clone());
    let name = "hosted-recovery-fault";
    let original = original_with_tenant_hint(42);
    let id = stage_envelope(&store, name, &original).await;
    let handler = Arc::new(Handler::new(42));
    let repairs = Arc::new(AtomicUsize::new(0));
    let mut policies = PolicySet::default();
    let (failed, recovered, db) = (handler.clone(), repairs.clone(), pool.clone());
    policies.global(Rule {
        filter: ErrorFilter::typed::<TypedFailure>(),
        plan: Plan::do_then_retry(3, move |error| {
            assert!(error.is::<TypedFailure>());
            let (failed, recovered, db) = (failed.clone(), recovered.clone(), db.clone());
            Box::pin(async move {
                // Handler signals only after the business INSERT succeeded.
                failed.entered.notified().await;
                let attempt = recovered.fetch_add(1, Ordering::SeqCst) + 1;
                assert_eq!(failed.disposed.load(Ordering::SeqCst), attempt);
                assert_eq!(settlement(&db, id).await.handling, attempt as i64);
                let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM business")
                    .fetch_one(&db)
                    .await
                    .unwrap();
                assert_eq!(rows, 0);
                Ok(())
            })
        })
        .unwrap(),
    });
    let committed = Arc::new(Committed(Notify::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let (sends, mut received) = mpsc::unbounded_channel();
    let mut worker = DurableEndpoint::new(store.clone(), name, 1, RetryPolicy::default()).unwrap();
    worker.policies(EndpointPolicies::new(policies)).unwrap();
    worker
        .handle_policy_with_faults::<Work, _, _>(
            handler.clone(),
            committed.clone(),
            ReplaySafety::Transactional,
            DESTINATION,
            FaultProbe {
                pool: pool.clone(),
                original: id,
                sends,
                attempts: attempts.clone(),
                cancelled: None,
            },
            FaultOptions {
                enabled: true,
                ..FaultOptions::default()
            },
        )
        .unwrap();
    let mut host = Host::new(BOUND).unwrap();
    worker.attach(&mut host, Duration::from_millis(25)).unwrap();
    let stop = host.handle();
    let follow = async {
        let sent = received.recv().await.unwrap();
        handler.entered.notified().await;
        assert_eq!(repairs.load(Ordering::SeqCst), 2);
        assert_eq!(handler.exceptions.load(Ordering::SeqCst), 3);
        assert_eq!(handler.disposed.load(Ordering::SeqCst), 3);
        assert_eq!(sent.settled.status, "dead");
        assert_eq!(
            sent.settled.last_error.as_deref(),
            Some("policy-dead-letter")
        );
        assert!(sent.settled.released && !sent.settled.uncertain);
        assert_eq!(sent.settled.handling, 3);
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM business")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, 0);
        assert_eq!(sent.destination, DESTINATION);
        assert_eq!(sent.tenant.as_deref(), Some("tenant"));
        let fault: Fault<Work> = sent.envelope.decode().unwrap();
        assert_eq!(fault.message_id, original.id());
        assert_eq!(fault.message.0, 42);
        assert_eq!(fault.source_contract, Work::NAME);
        assert_eq!(fault.source, name);
        assert_eq!(fault.tenant.as_deref(), Some("tenant"));
        assert_eq!(fault.disposition, FailureDisposition::DeadLetter);
        assert_eq!((fault.attempts.handling, fault.attempts.sending), (3, 0));

        let good = stage(&store, name, 7).await;
        committed.0.notified().await;
        stop.shutdown();
        (sent, good)
    };
    let (result, (sent, good)) =
        tokio::time::timeout(BOUND, async { tokio::join!(host.run(), follow) })
            .await
            .unwrap();
    result.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(settlement(&pool, id).await, sent.settled);
    let good = store.inspect("tenant", good).await.unwrap().unwrap();
    assert_eq!(good.status, JobStatus::Completed);
    assert_eq!(good.attempts, 1);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 4);
    assert_eq!(handler.disposed.load(Ordering::SeqCst), 4);
    assert_eq!(handler.after_commit.load(Ordering::SeqCst), 1);
    let rows: Vec<i32> = sqlx::query_scalar("SELECT id FROM business")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows, [7]);
}
