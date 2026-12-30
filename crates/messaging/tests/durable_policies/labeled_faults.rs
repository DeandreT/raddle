use super::*;
use raddle_messaging::FaultLabels;
use raddle_policies::{FailureDisposition, Fault, FaultOptions};
use raddle_postgres::{AUTO_PUBLISHED, native_queue::Queue};

#[derive(Debug, thiserror::Error)]
#[error("private-root")]
struct Refused(#[source] Cause);

#[derive(Debug, thiserror::Error)]
#[error("private-cause")]
struct Cause(#[source] std::io::Error);

struct RejectOrder(AtomicUsize);

impl ScopedHandler<Work> for RejectOrder {
    type Resources = ();
    type Reply = ();
    type Error = Refused;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Refused>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        work: &'a Work,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, Refused>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            sqlx::query("INSERT INTO business VALUES ($1)")
                .bind(work.0)
                .execute(scope.connection())
                .await
                .unwrap();
            if work.0 == 7 {
                return Err(Refused(Cause(std::io::Error::other("private-leaf"))));
            }
            Ok(HandlerOutput::reply(()))
        })
    }
}

fn registered(
    pool: &PgPool,
    name: &str,
    handler: Arc<RejectOrder>,
    queue: &Queue,
    enabled: bool,
) -> DurableEndpoint {
    let mut policies = PolicySet::default();
    policies.global(Rule {
        filter: ErrorFilter::typed::<Refused>(),
        plan: Plan::new(
            vec![Step::new(Action::Requeue)],
            Tail::Terminal(Action::DeadLetter),
            Jitter::None,
        )
        .unwrap(),
    });
    let mut endpoint =
        DurableEndpoint::new(Store::new(pool.clone()), name, 2, RetryPolicy::default()).unwrap();
    endpoint.policies(EndpointPolicies::new(policies)).unwrap();
    endpoint
        .handle_policy_with_labeled_faults::<Work, _, _>(
            handler,
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
            "faults",
            queue.publisher(pool.clone()),
            FaultOptions {
                enabled,
                include_discard: true,
            },
            FaultLabels::new("orders.Refused")
                .unwrap()
                .with_cause::<Cause>("orders.Cause")
                .unwrap(),
        )
        .unwrap();
    endpoint
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn registered_fault_round_trips_only_after_exhaustion(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let queue = Queue::new("notifications", "faults").unwrap();
    queue.provision(&pool).await.unwrap();
    let handler = Arc::new(RejectOrder(AtomicUsize::new(0)));
    let endpoint = registered(&pool, "orders", handler.clone(), &queue, true);
    let original = Envelope::encode(&Work(7))
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap()
        .with_header(AUTO_PUBLISHED.into(), "false".into())
        .unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "orders", Utc::now());
    let stage_original = || async {
        let mut scope = store.begin().await.unwrap();
        let id = scope
            .stage(
                "source",
                "tenant",
                &original,
                std::slice::from_ref(&delivery),
            )
            .await
            .unwrap()[0];
        scope.commit(Utc::now()).await.unwrap();
        id
    };
    let id = stage_original().await;
    let peer = stage(&store, "orders", 8).await;
    assert_eq!(endpoint.run_once().await.unwrap(), 2);
    assert_eq!(
        store.inspect("tenant", id).await.unwrap().unwrap().status,
        JobStatus::Ready
    );
    assert_eq!(
        store.inspect("tenant", peer).await.unwrap().unwrap().status,
        JobStatus::Completed
    );
    assert!(
        queue
            .poll_buffered(&store, Utc::now(), 2)
            .await
            .unwrap()
            .is_empty()
    );
    let start = Utc::now().timestamp_millis();
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    let end = Utc::now().timestamp_millis();
    assert_eq!(stage_original().await, id);
    assert_eq!(endpoint.run_once().await.unwrap(), 0);
    assert_eq!(handler.0.load(Ordering::SeqCst), 3);
    let rows: Vec<i32> = sqlx::query_scalar("SELECT id FROM business")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows, [8]);
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM raddle_jobs WHERE status='dead'),
                (SELECT count(*) FROM notifications.raddle_native_ready WHERE queue='faults')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(counts, (1, 1));
    let received = queue.poll_buffered(&store, Utc::now(), 2).await.unwrap();
    assert_eq!(received.len(), 1);
    let envelope = &received[0];
    assert_ne!(envelope.id(), original.id());
    assert_eq!(
        envelope.headers().get(AUTO_PUBLISHED).map(String::as_str),
        Some("true")
    );
    assert!(!String::from_utf8_lossy(&envelope.to_vec().unwrap()).contains("private-"));
    let fault: Fault<Work> = envelope.decode().unwrap();
    assert_eq!(fault.message_id, original.id());
    assert_eq!(fault.message.0, 7);
    assert_eq!(fault.source_contract, Work::NAME);
    assert_eq!(fault.source, "orders");
    assert_eq!(fault.tenant.as_deref(), Some("tenant"));
    assert_eq!(fault.headers["tenant"], "untrusted");
    assert_eq!(fault.headers[AUTO_PUBLISHED], "false");
    assert_eq!(fault.disposition, FailureDisposition::DeadLetter);
    assert!((start..=end).contains(&fault.failed_at_millis));
    assert_eq!((fault.attempts.handling, fault.attempts.sending), (2, 0));
    assert_eq!(fault.exception.summary, "orders.Refused");
    let cause = fault.exception.cause.unwrap();
    assert_eq!(cause.summary, "orders.Cause");
    let leaf = cause.cause.unwrap();
    assert_eq!(leaf.summary, "redacted");
    assert!(leaf.cause.is_none());

    // The same notification arriving on a route without a handler is unknown
    // input. Neither its contract nor its headers may start a second send.
    stage_envelope(&store, "orders", envelope).await;
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    assert_eq!(endpoint.run_once().await.unwrap(), 0);
    assert_eq!(handler.0.load(Ordering::SeqCst), 3);
    assert!(
        queue
            .poll_buffered(&store, Utc::now(), 2)
            .await
            .unwrap()
            .is_empty()
    );
}

struct RejectFault;

impl<M: WireMessage> ScopedHandler<M> for RejectFault {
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
        _: &'a M,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, TypedFailure>> {
        Box::pin(async { Err(TypedFailure) })
    }
}

fn reject_recursive_registration<M: WireMessage>(
    endpoint: &mut DurableEndpoint,
    queue: &Queue,
    pool: &PgPool,
) {
    assert!(matches!(
        endpoint.handle_policy_with_labeled_faults::<M, _, _>(
            Arc::new(RejectFault),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
            "faults",
            queue.publisher(pool.clone()),
            FaultOptions {
                enabled: true,
                include_discard: true
            },
            FaultLabels::new("Rejected").unwrap(),
        ),
        Err(raddle_postgres::Error::Invalid("recursive policy fault"))
    ));
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn serialized_expiry_invalid_input_and_disabled_faults_stay_silent(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let queue = Queue::new("notifications", "faults").unwrap();
    queue.provision(&pool).await.unwrap();
    let handler = Arc::new(RejectOrder(AtomicUsize::new(0)));
    let mut endpoint = registered(&pool, "orders", handler.clone(), &queue, true);
    reject_recursive_registration::<Fault<Work>>(&mut endpoint, &queue, &pool);
    reject_recursive_registration::<raddle_postgres::HandlerFault>(&mut endpoint, &queue, &pool);
    let expired = stage(&store, "orders", 7).await;
    sqlx::query(
        "UPDATE raddle_jobs SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1",
    )
    .bind(expired)
    .execute(&pool)
    .await
    .unwrap();
    let invalid = Envelope::encode(&IncompatibleWork("private-wire".into())).unwrap();
    stage_envelope(&store, "orders", &invalid).await;
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    assert_eq!(endpoint.run_once().await.unwrap(), 0);
    let state = store.inspect("tenant", expired).await.unwrap().unwrap();
    assert_eq!(state.status, JobStatus::Dead);
    assert_eq!(state.attempts, 0);
    assert_eq!(handler.0.load(Ordering::SeqCst), 0);
    let disabled = registered(&pool, "quiet", handler.clone(), &queue, false);
    let id = stage(&store, "quiet", 7).await;
    assert_eq!(disabled.run_once().await.unwrap(), 1);
    assert_eq!(disabled.run_once().await.unwrap(), 1);
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    assert_eq!(
        store.inspect("tenant", id).await.unwrap().unwrap().status,
        JobStatus::Dead
    );
    assert!(
        queue
            .poll_buffered(&store, Utc::now(), 2)
            .await
            .unwrap()
            .is_empty()
    );
}
