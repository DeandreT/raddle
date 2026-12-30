use super::*;
use raddle_postgres::{Error, JobStatus};

const ID: &str = "same-order";

async fn dispatch(
    store: &Store,
    worker: &Worker,
    tenant: &str,
    route: &str,
    fail: bool,
    finish: bool,
) {
    let mut tx = store.begin().await.unwrap();
    let message = Envelope::encode(&Change {
        correlation: ID.into(),
        tenant: "untrusted".into(),
        fail,
        finish,
    })
    .unwrap();
    let at = Utc::now();
    let job = tx
        .stage(
            "fixture",
            tenant,
            &message,
            &[Delivery::new(DeliveryKind::Local, route, at)],
        )
        .await
        .unwrap()[0];
    tx.commit(at).await.unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let result = store.inspect(tenant, job).await.unwrap().unwrap();
    assert_eq!(
        result.status,
        if fail {
            JobStatus::Dead
        } else {
            JobStatus::Completed
        }
    );
}

async fn row(pool: &PgPool, tenant: &str) -> (i64, i32, bool) {
    sqlx::query_as(
        "SELECT revision,(state->>'count')::int,completed FROM raddle_sagas
         WHERE tenant=$1 AND kind=$2 AND correlation=$3",
    )
    .bind(tenant)
    .bind(State::NAME)
    .bind(ID)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn repeated_touches_fence_stale_state_and_preserve_the_completed_revision(pool: PgPool) {
    let store = Store::new(pool.clone());
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .register_saga_start::<Change, State>(
            "start",
            Codecs::default(),
            |m| &m.correlation,
            |_| Ok(State { count: 0 }),
        )
        .unwrap();
    worker
        .handle_saga::<Change, State, _, _>(
            "touch",
            Codecs::default(),
            |m| CorrelationKey::new(&m.correlation).map_err(|_| HandlerFailure::Reject),
            SagaInitialization::ExistingOnly,
            |message, saga, _| {
                Box::pin(async move {
                    if message.finish {
                        saga.finish();
                    } else {
                        saga.state_mut().count += 1;
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    for tenant in ["north", "south"] {
        dispatch(&store, &worker, tenant, "start", false, false).await;
        assert_eq!(row(&pool, tenant).await, (0, 0, false));
    }
    let mut read = store.begin().await.unwrap();
    let mut stale = read
        .saga::<State>("north", ID, || unreachable!())
        .await
        .unwrap();
    read.commit(Utc::now()).await.unwrap();
    for revision in 1..=3 {
        dispatch(&store, &worker, "north", "touch", false, false).await;
        assert_eq!(
            row(&pool, "north").await,
            (revision, revision as i32, false)
        );
    }
    let mut loser = store.begin().await.unwrap();
    loser
        .stage(
            "loser",
            "north",
            &Envelope::encode(&Effect(99)).unwrap(),
            &[Delivery::new(DeliveryKind::Remote, "effects", Utc::now())],
        )
        .await
        .unwrap();
    stale.state_mut().count = 99;
    assert!(matches!(
        loser.save_saga(&mut stale).await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        loser.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    assert_eq!(row(&pool, "north").await, (3, 3, false));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE source='loser'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(row(&pool, "south").await, (0, 0, false));
    dispatch(&store, &worker, "south", "touch", false, false).await;
    dispatch(&store, &worker, "south", "touch", false, true).await;
    assert_eq!(row(&pool, "south").await, (2, 1, true));
    dispatch(&store, &worker, "south", "touch", false, false).await;
    assert_eq!(row(&pool, "south").await, (2, 1, true));
    assert_eq!(row(&pool, "north").await, (3, 3, false));
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn early_timeout_save_and_final_save_advance_together_or_roll_back(pool: PgPool) {
    let store = Store::new(pool.clone());
    // The existing handler saves while scheduling, then the worker saves
    // again after the transition, including any subsequent finish().
    let worker = worker(
        store.clone(),
        SagaInitialization::Start(|| State { count: 0 }),
    );
    dispatch(&store, &worker, "north", "changes", false, false).await;
    assert_eq!(row(&pool, "north").await, (2, 1, false));
    let timers = || {
        sqlx::query_as::<_, (i64, bool, i64, i64)>(
            "SELECT timeout_generation,timeout_due IS NULL,
                (SELECT count(*) FROM raddle_jobs WHERE source='raddle.sagas'),
                (SELECT count(*) FROM raddle_jobs WHERE source='saga')
           FROM raddle_sagas WHERE tenant='north' AND kind=$1 AND correlation=$2",
        )
        .bind(State::NAME)
        .bind(ID)
        .fetch_one(&pool)
    };
    assert_eq!(timers().await.unwrap(), (1, false, 1, 1));
    dispatch(&store, &worker, "north", "changes", true, false).await;
    assert_eq!(row(&pool, "north").await, (2, 1, false));
    assert_eq!(timers().await.unwrap(), (1, false, 1, 1));
    dispatch(&store, &worker, "north", "changes", false, true).await;
    assert_eq!(row(&pool, "north").await, (4, 2, true));
    assert_eq!(timers().await.unwrap(), (2, true, 2, 2));
    dispatch(&store, &worker, "north", "changes", false, false).await;
    assert_eq!(row(&pool, "north").await, (4, 2, true));
    assert_eq!(timers().await.unwrap(), (2, true, 2, 2));
}
