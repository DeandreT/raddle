use std::sync::Mutex;

use raddle::RuntimeBuilder;
use raddle_messaging::effects::{Effect, EffectError};
use raddle_messaging::{BusBuilder, ExceptionHooks, PolicyQueueBuilder, TrustedOrigin};
use raddle_policies::MemoryStatus;

use super::*;

const ROOTS: &str = "recoverable-work";
const CHILDREN: &str = "exception-notices";

fn notice(context: &MessageContext, value: i32) -> Result<Effect<()>, EffectError> {
    context
        .returned(&Work(value), true)
        .map(Effect::Outgoing)
        .map_err(|_| EffectError::Failed("routing exception notice"))
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn matching_hooks_merge_effects_once_and_unmatched_failures_keep_retrying(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let gate = Arc::new(Mutex::new(Vec::new()));
    let first = Arc::clone(&gate);
    let second = Arc::clone(&gate);
    let mut hooks = ExceptionHooks::<TypedFailure>::default();
    hooks.add(move |_, context| {
        let first = first.clone();
        Box::pin(async move {
            if context.header::<String>("recover").is_err() {
                return Ok(None);
            }
            first.lock().unwrap().push("tuple");
            Ok(Some((notice(context, 100)?, Some(notice(context, 101)?))))
        })
    });
    hooks.add(move |_, context| {
        let second = second.clone();
        Box::pin(async move {
            tokio::task::yield_now().await;
            if context.header::<String>("recover").is_err() {
                return Ok(None);
            }
            second.lock().unwrap().push("collection");
            Ok(Some(vec![notice(context, 102)?]))
        })
    });

    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.durable(CHILDREN, store.clone()).unwrap();
    bus.route::<Work>(CHILDREN).unwrap();
    let mut roots = DurableEndpoint::new(store.clone(), ROOTS, 1, RetryPolicy::default()).unwrap();
    roots.message_bus(bus.build());
    roots.policies(policies(Action::Immediate)).unwrap();
    let handler = Arc::new(Handler::new(42));
    roots
        .handle_policy_with_exception_hooks::<Work, _>(
            handler.clone(),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
            hooks,
        )
        .unwrap();
    let mut children =
        DurableEndpoint::new(store.clone(), CHILDREN, 1, RetryPolicy::default()).unwrap();
    children
        .handle::<Work, _>(Arc::new(Handler::new(-1)), Arc::new(LocalOnlyFlush))
        .unwrap();

    let mut scope = store.begin().await.unwrap();
    let marked = Envelope::encode(&Work(42))
        .unwrap()
        .with_header("recover".into(), "yes".into())
        .unwrap();
    let handled = scope
        .stage(
            "source",
            "tenant",
            &marked,
            &[Delivery::new(DeliveryKind::Local, ROOTS, Utc::now())],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    let unmatched = stage(&store, ROOTS, 42).await;
    let grace = Duration::from_secs(5);
    let mut host = Host::new(grace).unwrap();
    roots.attach(&mut host, Duration::from_millis(25)).unwrap();
    children
        .attach(&mut host, Duration::from_millis(25))
        .unwrap();
    let stop = host.handle();
    let run = tokio::spawn(host.run());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let completed = store
                .inspect("tenant", handled)
                .await
                .unwrap()
                .unwrap()
                .status
                == JobStatus::Completed;
            let dead = store
                .inspect("tenant", unmatched)
                .await
                .unwrap()
                .unwrap()
                .status
                == JobStatus::Dead;
            let committed = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM business")
                .fetch_one(&pool)
                .await
                .unwrap();
            if completed && dead && committed == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    stop.shutdown();
    tokio::time::timeout(grace, run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(*gate.lock().unwrap(), ["tuple", "collection"]);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 3);
    assert_eq!(handler.exceptions.load(Ordering::SeqCst), 3);
    assert_eq!(handler.finalized.load(Ordering::SeqCst), 3);
    assert_eq!(handler.disposed.load(Ordering::SeqCst), 3);
    assert_eq!(handler.after_commit.load(Ordering::SeqCst), 0);
    for (id, expected) in [(handled, 1_i64), (unmatched, 2_i64)] {
        let attempts = sqlx::query_scalar::<_, i64>(
            "SELECT handling FROM raddle_policy_attempts WHERE job_id=$1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(attempts, expected);
    }
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT id FROM business ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [100, 101, 102],
    );
}

#[derive(Serialize, Deserialize)]
struct BufferedWork(i32);

impl WireMessage for BufferedWork {
    const NAME: &'static str = "test.buffered-exception";
    const VERSION: u32 = 1;
}

struct BufferedHandler;

impl ScopedHandler<BufferedWork> for BufferedHandler {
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
        work: &'a BufferedWork,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, TypedFailure>> {
        Box::pin(async move {
            sqlx::query("INSERT INTO business(id) VALUES($1)")
                .bind(work.0)
                .execute(scope.connection())
                .await
                .map_err(|_| TypedFailure)?;
            if work.0 == 42 {
                return Err(TypedFailure);
            }
            Ok(HandlerOutput::reply(()))
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn buffered_hooks_commit_only_returned_effects_after_rollback(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let mut hooks = ExceptionHooks::<TypedFailure>::default();
    for value in [100, 101] {
        hooks.add(move |_, context| {
            Box::pin(async move {
                if context.header::<String>("recover").is_err() {
                    return Ok(None);
                }
                Ok(Some(notice(context, value)?))
            })
        });
    }
    let grace = Duration::from_secs(8);
    let mut buffered =
        PolicyQueueBuilder::new(ROOTS, 4, grace, policies(Action::Immediate)).unwrap();
    buffered
        .scoped_with_exception_hooks::<BufferedWork, _>(
            Arc::new(BufferedHandler),
            store.clone(),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
            hooks,
        )
        .unwrap();
    let (queue, runner) = buffered.build().unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.policy_queue(queue.clone()).unwrap();
    builder.route::<BufferedWork>(ROOTS).unwrap();
    builder.durable(CHILDREN, store.clone()).unwrap();
    builder.route::<Work>(CHILDREN).unwrap();
    let bus = builder.build();
    let origin = TrustedOrigin::authenticated("tenant", "source", None).unwrap();
    let marked = Envelope::encode(&BufferedWork(42))
        .unwrap()
        .with_header("recover".into(), "yes".into())
        .unwrap();
    let recovered = marked.id();
    bus.dispatch(
        MessageContext::new(origin.clone(), marked, Utc::now()),
        true,
    )
    .await
    .unwrap();
    bus.send(&BufferedWork(42), origin.clone()).await.unwrap();
    bus.send(&BufferedWork(7), origin).await.unwrap();

    let mut children =
        DurableEndpoint::new(store.clone(), CHILDREN, 1, RetryPolicy::default()).unwrap();
    children
        .handle::<Work, _>(Arc::new(Handler::new(-1)), Arc::new(LocalOnlyFlush))
        .unwrap();
    let mut host = Host::new(grace).unwrap();
    runner.attach(&mut host, ROOTS).unwrap();
    children
        .attach(&mut host, Duration::from_millis(25))
        .unwrap();
    let stop = host.handle();
    let run = tokio::spawn(host.run());
    let states = tokio::time::timeout(grace, async {
        loop {
            let states = queue.deliveries().unwrap();
            if states.len() == 3
                && states.iter().all(|row| {
                    matches!(
                        row.status,
                        MemoryStatus::Completed | MemoryStatus::DeadLetter { .. }
                    )
                })
                && sqlx::query_scalar::<_, i64>("SELECT count(*) FROM business")
                    .fetch_one(&pool)
                    .await
                    .unwrap()
                    == 3
            {
                break states;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    stop.shutdown();
    tokio::time::timeout(grace, run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    for row in states {
        if row.envelope.id() == recovered || row.envelope.decode::<BufferedWork>().unwrap().0 == 7 {
            assert_eq!(
                (row.status, row.attempts.handling),
                (MemoryStatus::Completed, 1)
            );
        } else {
            assert_eq!(
                (row.status, row.attempts.handling),
                (
                    MemoryStatus::DeadLetter {
                        replay_denied: false
                    },
                    2
                )
            );
        }
    }
    let effects: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [7, 100, 101]);
    let jobs: Vec<(String, Vec<u8>)> =
        sqlx::query_as("SELECT destination,envelope FROM raddle_jobs")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(jobs.len(), 2);
    for (destination, bytes) in jobs {
        assert_eq!(destination, CHILDREN);
        let notice = Envelope::from_slice(&bytes, Default::default()).unwrap();
        assert_eq!(notice.causation_id(), Some(recovered));
    }
}
