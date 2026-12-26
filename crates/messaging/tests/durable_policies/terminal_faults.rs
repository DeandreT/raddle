use super::{
    Action, DurableEndpoint, EndpointPolicies, Envelope, ErrorFilter, Handler, Jitter, JobStatus,
    LocalOnlyFlush, PgPool, Plan, PolicySet, ReplaySafety, RetryPolicy, Rule, Store, Tail,
    TypedFailure, Uuid, WireMessage, Work, schema, stage, stage_envelope,
};
use raddle::transport::{Transport, TransportError};
use raddle_policies::{FailureDisposition, Fault, FaultOptions};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;

const BOUND: Duration = Duration::from_secs(30);
const NOTIFICATION_BUDGET: Duration = Duration::from_secs(45);
const DEADLINE_MARGIN: Duration = Duration::from_secs(1);
const DESTINATION: &str = "notifications";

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
    assert_eq!(
        result
            .unwrap()
            .expect("fault send survived its configured deadline")
            .unwrap(),
        1
    );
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
