use super::*;
use raddle_messaging::{AttemptFailureTrace, LocalQueue, QueueMode, QueueSettings};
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

struct Nested {
    store: Store,
    failures: AtomicUsize,
}

impl ScopedHandler<Work> for Nested {
    type Resources = ();
    type Reply = ();
    type Error = TypedFailure;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), TypedFailure>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        work: &'a Work,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> raddle_messaging::scoped::HandleFuture<'a, (), (), TypedFailure> {
        Box::pin(async move {
            let child = Arc::new(Handler::new(work.0));
            let result = context
                .bus()
                .unwrap()
                .execute::<Work, _>(
                    child.clone(),
                    context.clone(),
                    self.store.clone(),
                    Arc::new(LocalOnlyFlush),
                )
                .await;
            let Err(Failure::Handler(error)) = result else {
                panic!("expected typed nested failure");
            };
            assert_eq!(child.calls.load(Ordering::SeqCst), 1);
            self.failures.fetch_add(1, Ordering::SeqCst);
            if work.0 == 1 {
                Ok(HandlerOutput::reply(()))
            } else {
                Err(error)
            }
        })
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn nested_execute_cannot_inherit_durable_failure_events(pool: PgPool) {
    schema(&pool).await;
    // The queue spawns its own tasks. Keep both executions under one local
    // subscriber without installing a process-global subscriber for sibling tests.
    tokio::task::spawn_blocking(move || {
        let capture = Capture::default();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        tracing::subscriber::with_default(subscriber, || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(nested_attempts(Store::new(pool), capture));
        });
    })
    .await
    .unwrap();
}

async fn nested_attempts(store: Store, capture: Capture) {
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 2,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(10)).unwrap();
    runner.attach(&mut host, "nested-executions").unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    let mut ep = DurableEndpoint::new(store.clone(), "nested", 1, RetryPolicy::default()).unwrap();
    ep.message_bus(builder.build());
    ep.trace_attempts(true);
    ep.trace_attempt_failures(AttemptFailureTrace::Redacted);
    let outer = Arc::new(Nested {
        store: store.clone(),
        failures: AtomicUsize::new(0),
    });
    ep.handle::<Work, _>(outer.clone(), Arc::new(LocalOnlyFlush))
        .unwrap();
    let shutdown = host.handle();
    let task = tokio::spawn(host.run());
    for (value, status) in [(1, JobStatus::Completed), (2, JobStatus::Dead)] {
        let id = stage(&store, "nested", value).await;
        assert_eq!(ep.run_once().await.unwrap(), 1);
        assert_eq!(
            store.inspect("tenant", id).await.unwrap().unwrap().status,
            status
        );
        assert_eq!(capture.finished.swap(0, Ordering::SeqCst), 2);
        if value == 1 {
            capture.assert_events(&[]);
        } else {
            capture.assert_events(&[(type_name::<TypedFailure>(), Some(("execution", "handler")))]);
        }
    }
    shutdown.shutdown();
    task.await.unwrap().unwrap();
    assert_eq!(outer.failures.load(Ordering::SeqCst), 2);
}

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
