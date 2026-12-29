use super::*;
use raddle_messaging::AttemptFailureTrace;
use std::any::type_name;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::layer::SubscriberExt;

#[path = "../support/failure_capture.rs"]
mod failure_capture;
use failure_capture::Capture;

async fn run(endpoint: &DurableEndpoint, capture: &Capture) {
    async {
        assert_eq!(endpoint.run_once().await.unwrap(), 1);
        assert_eq!(endpoint.run_once().await.unwrap(), 0);
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn ordinary_failure_modes_and_commit_rejection(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool);
    let capture = Capture::default();
    let mut handler = Handler::new(42);
    handler.duplicate_at_commit = true;
    let handler = Arc::new(handler);
    let mut ep =
        DurableEndpoint::new(store.clone(), "ordinary", 1, RetryPolicy::default()).unwrap();
    ep.handle::<Work, _>(handler.clone(), Arc::new(LocalOnlyFlush))
        .unwrap();
    let malformed = Envelope::encode(&IncompatibleWork("private-body".into())).unwrap();
    stage_envelope(&store, "ordinary", &malformed).await;
    run(&ep, &capture).await;
    capture.assert_events(&[]);

    ep.trace_attempt_failures(AttemptFailureTrace::TypeOnly);
    let malformed = Envelope::encode(&IncompatibleWork("second-private-body".into())).unwrap();
    stage_envelope(&store, "ordinary", &malformed).await;
    run(&ep, &capture).await;
    capture.assert_events(&[(type_name::<raddle::wire::WireError>(), None)]);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 0);

    ep.trace_attempts(true);
    ep.trace_attempt_failures(AttemptFailureTrace::Redacted);
    stage(&store, "ordinary", 42).await;
    run(&ep, &capture).await;
    capture.assert_events(&[(
        type_name::<raddle_postgres::Error>(),
        Some(("commit", "database")),
    )]);
    assert_eq!(handler.commit_rejections.load(Ordering::SeqCst), 1);
}

struct Recovering(AtomicUsize);

struct CountedFlush(AtomicUsize);

impl Flush for CountedFlush {
    fn flush<'a>(&'a self, _: &'a CommitReceipt) -> BoxFuture<'a, Result<(), PostCommitError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(PostCommitError::Flush) })
    }
}

impl ScopedHandler<Work> for Recovering {
    type Resources = usize;
    type Reply = ();
    type Error = TypedFailure;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<usize, TypedFailure>> {
        Box::pin(async move {
            match self.0.fetch_add(1, Ordering::SeqCst) {
                0 => Err(TypedFailure),
                attempt => Ok(attempt),
            }
        })
    }

    fn handle<'a>(
        &'a self,
        _: &'a Work,
        attempt: &'a mut usize,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> raddle_messaging::scoped::HandleFuture<'a, (), usize, TypedFailure> {
        Box::pin(async move {
            if *attempt == 1 {
                Err(TypedFailure)
            } else {
                Ok(HandlerOutput::reply(()))
            }
        })
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn typed_retries_then_committed_flush_failure(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool);
    let capture = Capture::default();
    let mut rules = PolicySet::default();
    rules.global(Rule {
        filter: ErrorFilter::typed::<TypedFailure>(),
        plan: Plan::new(
            vec![Step::new(Action::Immediate), Step::new(Action::Immediate)],
            Tail::Terminal(Action::DeadLetter),
            Jitter::None,
        )
        .unwrap(),
    });
    let mut ep = DurableEndpoint::new(store.clone(), "retries", 1, RetryPolicy::default()).unwrap();
    ep.policies(EndpointPolicies::new(rules)).unwrap();
    ep.trace_attempt_failures(AttemptFailureTrace::Redacted);
    let handler = Arc::new(Recovering(AtomicUsize::new(0)));
    let flush = Arc::new(CountedFlush(AtomicUsize::new(0)));
    ep.handle_policy::<Work, _>(handler.clone(), flush.clone(), ReplaySafety::Transactional)
        .unwrap();
    let id = stage(&store, "retries", 7).await;
    run(&ep, &capture).await;
    let kind = type_name::<TypedFailure>();
    capture.assert_events(&[
        (kind, Some(("create", "handler"))),
        (kind, Some(("execution", "handler"))),
    ]);
    assert_eq!(handler.0.load(Ordering::SeqCst), 3);
    assert_eq!(flush.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        store.inspect("tenant", id).await.unwrap().unwrap().status,
        JobStatus::Completed
    );
}
