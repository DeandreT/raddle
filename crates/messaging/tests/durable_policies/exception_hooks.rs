use std::sync::Mutex;

use raddle::RuntimeBuilder;
use raddle_messaging::effects::{Effect, EffectError};
use raddle_messaging::{BusBuilder, ExceptionHooks};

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
    let handler = Arc::new(Handler::new(42));
    let cleanup = Arc::clone(&handler);
    let mut hooks = ExceptionHooks::<TypedFailure>::default();
    hooks.add(move |_, context| {
        let first = first.clone();
        let cleanup = Arc::clone(&cleanup);
        Box::pin(async move {
            if context.header::<String>("recover").is_err() {
                return Ok(None);
            }
            let attempts = cleanup.calls.load(Ordering::SeqCst);
            assert_eq!(cleanup.finalized.load(Ordering::SeqCst), attempts);
            assert_eq!(cleanup.disposed.load(Ordering::SeqCst), attempts);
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
