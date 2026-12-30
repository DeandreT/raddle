use super::*;
use chrono::DateTime;
use raddle::storage::SagaOutcome;

// Bound writes with the same database clock, sampled independently of the write SQL.
pub(super) async fn now(store: &Store) -> DateTime<Utc> {
    let mut scope = store.begin().await.unwrap();
    let ms: i64 = sqlx::query_scalar(
        "SELECT strftime('%s','now') * 1000 + CAST(substr(strftime('%f','now'),4) AS INTEGER)",
    )
    .fetch_one(scope.connection())
    .await
    .unwrap();
    scope.rollback().await.unwrap();
    DateTime::from_timestamp_millis(ms).unwrap()
}

pub(super) async fn next_tick(store: &Store, after: DateTime<Utc>) -> DateTime<Utc> {
    tokio::time::sleep(Duration::from_millis(10)).await;
    let tick = now(store).await;
    assert!(tick > after);
    tick
}

#[derive(Serialize, Deserialize)]
struct Payload {
    last_modified: i64,
}

impl SagaState for Payload {
    const NAME: &'static str = "orders.clock";
}

async fn read(store: &Store, tenant: &str, revision: i64, forged: i64) -> Option<DateTime<Utc>> {
    let saga = store
        .load_saga::<Payload>(tenant, ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saga.tenant(), tenant);
    assert_eq!(saga.revision(), revision);
    assert_eq!(saga.state().last_modified, forged);
    saga.last_modified()
}

#[tokio::test]
async fn registered_writes_stamp_the_claimed_tenant_and_preserve_unknown_legacy_time() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("clock.sqlite");
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true),
    )
    .await
    .unwrap();
    let mut previous = sqlx::migrate!();
    previous
        .migrations
        .to_mut()
        .retain(|m| m.version != 202612300003);
    previous.run(&pool).await.unwrap();
    sqlx::query(
        r#"INSERT INTO raddle_sagas(tenant,kind,id,revision,state,incarnation)
           VALUES('legacy',?,?,7,'{"last_modified":-1}',randomblob(16))"#,
    )
    .bind(Payload::NAME)
    .bind(ID)
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    assert_eq!(read(&store, "legacy", 7, -1).await, None);
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(10)).unwrap();
    worker
        .handle_existing_saga::<Change, Payload, _, _>(
            "refuse",
            Codecs::default(),
            |m| Some(&m.id),
            |change, saga, scope| {
                Box::pin(async move {
                    assert_eq!(saga.last_modified(), None);
                    saga.state_mut().last_modified = i64::from(change.quantity);
                    scope.save_saga(saga).await.unwrap();
                    assert!(saga.last_modified().is_some());
                    emit(scope, &change).await;
                    Err(FailureDisposition::Reject)
                })
            },
        )
        .unwrap();
    worker
        .register_saga_start::<Change, Payload>(
            "start",
            Codecs::default(),
            |m| &m.id,
            |m| {
                Ok(Payload {
                    last_modified: i64::from(m.quantity),
                })
            },
        )
        .unwrap();
    worker
        .register_saga_handler::<Change, Payload>(
            "touch",
            Codecs::default(),
            |m| &m.id,
            |m, state| {
                state.last_modified = i64::from(m.quantity);
                Ok(SagaOutcome::Continue)
            },
        )
        .unwrap();
    let before = now(&store).await;
    enqueue(&store, "new", "start", 1, Operation::Insert).await;
    assert!(worker.run_once().await.unwrap());
    let created = read(&store, "new", 1, 1).await.unwrap();
    assert!((before..=now(&store).await).contains(&created));
    assert_eq!(read(&store, "legacy", 7, -1).await, None);
    assert!(
        store
            .load_saga::<Payload>("forged", ID)
            .await
            .unwrap()
            .is_none()
    );

    let before = next_tick(&store, created).await;
    enqueue(&store, "new", "touch", 2, Operation::Save).await;
    assert!(worker.run_once().await.unwrap());
    let saved = read(&store, "new", 2, 2).await.unwrap();
    assert!((before..=now(&store).await).contains(&saved));
    let rejected = enqueue(&store, "legacy", "refuse", 99, Operation::RefuseAfterSave).await;
    assert!(worker.run_once().await.unwrap());
    assert_eq!(
        store
            .inspect("legacy", rejected)
            .await
            .unwrap()
            .unwrap()
            .status,
        "dead"
    );
    assert!(
        store
            .claim(DeliveryKind::Remote, 1, Duration::from_secs(10), Utc::now())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(read(&store, "legacy", 7, -1).await, None);

    let before = next_tick(&store, saved).await;
    enqueue(&store, "legacy", "touch", 3, Operation::Save).await;
    assert!(worker.run_once().await.unwrap());
    let upgraded = read(&store, "legacy", 8, 3).await.unwrap();
    assert!((before..=now(&store).await).contains(&upgraded));
    store.close().await;
    let reopened = Store::open(path).await.unwrap();
    assert_eq!(read(&reopened, "new", 2, 2).await, Some(saved));
    assert_eq!(read(&reopened, "legacy", 8, 3).await, Some(upgraded));
    reopened.close().await;
}
