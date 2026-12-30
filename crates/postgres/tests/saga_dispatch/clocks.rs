use super::*;
use chrono::DateTime;
use raddle_postgres::Error;
use sqlx::migrate::Migrator;

async fn now(pool: &PgPool) -> DateTime<Utc> {
    sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn snapshot(pool: &PgPool, tenant: &str) -> serde_json::Value {
    sqlx::query_scalar("SELECT to_jsonb(s) FROM raddle_sagas s WHERE tenant=$1 AND kind=$2 AND correlation='order'")
        .bind(tenant).bind(State::NAME).fetch_one(pool).await.unwrap()
}

#[derive(Serialize, Deserialize)]
struct Upgraded {
    count: u32,
}
impl SagaState for Upgraded {
    const NAME: &'static str = State::NAME;
    const VERSION: u32 = 2;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn upgrade_preserves_unknown_dates_and_schema_changes_do_not_date_history(pool: PgPool) {
    let migrations = sqlx::migrate!();
    let predecessor = Migrator {
        migrations: migrations
            .iter()
            .filter(|m| m.version < 20261230071000)
            .cloned()
            .collect::<Vec<_>>()
            .into(),
        ..Migrator::DEFAULT
    };
    predecessor.run(&pool).await.unwrap();
    for (tenant, done) in [("open", false), ("closed", true)] {
        sqlx::query("INSERT INTO raddle_sagas(tenant,kind,correlation,schema_version,state,revision,completed)
                    VALUES ($1,$2,'order',1,'{\"count\":7}',9,$3)")
            .bind(tenant).bind(State::NAME).bind(done).execute(&pool).await.unwrap();
    }
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    for (tenant, done) in [("open", false), ("closed", true)] {
        let mut tx = store.begin().await.unwrap();
        let saga = tx
            .saga::<State>(tenant, "order", || unreachable!())
            .await
            .unwrap();
        assert_eq!(saga.is_completed(), done);
        assert_eq!((saga.last_modified(), saga.completed_at()), (None, None));
        tx.migrate_saga::<Upgraded>(tenant, "order", 1, |state| {
            assert_eq!(state["count"], 7);
            Ok(Upgraded { count: 7 })
        })
        .await
        .unwrap();
        tx.commit(Utc::now()).await.unwrap();
        let row = snapshot(&pool, tenant).await;
        assert_eq!(row["revision"], 10);
        assert_eq!(row["completed"], done);
        assert!(row["last_modified"].is_null() && row["completed_at"].is_null());
    }
    let closed = snapshot(&pool, "closed").await;
    let mut tx = store.begin().await.unwrap();
    let mut saga = tx
        .saga::<Upgraded>("open", "order", || unreachable!())
        .await
        .unwrap();
    tx.save_saga(&mut saga).await.unwrap();
    assert!(saga.last_modified().is_some());
    assert_eq!(saga.completed_at(), None);
    tx.commit(Utc::now()).await.unwrap();
    let open = snapshot(&pool, "open").await;
    assert_eq!(open["revision"], 11);
    assert!(open["last_modified"].is_string() && open["completed_at"].is_null());
    assert_eq!(snapshot(&pool, "closed").await, closed);
}

#[derive(Serialize, Deserialize)]
struct UserDates {
    last_modified: String,
    completed_at: String,
}
impl SagaState for UserDates {
    const NAME: &'static str = State::NAME;
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn database_dates_ignore_user_fields_stale_writers_and_rollback(pool: PgPool) {
    let store = Store::new(pool.clone());
    let fake = DateTime::<Utc>::UNIX_EPOCH;
    let initial = || UserDates {
        last_modified: fake.to_rfc3339(),
        completed_at: fake.to_rfc3339(),
    };
    let mut tx = store.begin().await.unwrap();
    let before = now(&pool).await;
    let mut stale = tx.saga("north", "order", initial).await.unwrap();
    let inserted = stale.last_modified().unwrap();
    assert!((before..=now(&pool).await).contains(&inserted));
    assert_eq!(stale.completed_at(), None);
    tx.saga("south", "order", initial).await.unwrap();
    tx.commit(fake).await.unwrap();
    let neighbor = snapshot(&pool, "south").await;
    let original = snapshot(&pool, "north").await;
    assert_eq!(original["state"]["completed_at"], fake.to_rfc3339());
    assert!(original["completed_at"].is_null());
    let mut tx = store.begin().await.unwrap();
    let mut rolled = tx
        .saga::<UserDates>("north", "order", || unreachable!())
        .await
        .unwrap();
    rolled.finish();
    assert_eq!(rolled.completed_at(), None);
    tx.save_saga(&mut rolled).await.unwrap();
    assert_eq!(rolled.completed_at(), rolled.last_modified());
    assert!(rolled.completed_at().is_some());
    tx.rollback().await.unwrap();
    assert_eq!(snapshot(&pool, "north").await, original);

    let mut tx = store.begin().await.unwrap();
    let mut winner = tx
        .saga::<UserDates>("north", "order", || unreachable!())
        .await
        .unwrap();
    assert_eq!(winner.last_modified(), Some(inserted));
    winner.state_mut().last_modified = "1900-01-01".into();
    let before = now(&pool).await;
    tx.save_saga(&mut winner).await.unwrap();
    let updated = winner.last_modified().unwrap();
    assert!(updated > inserted && (before..=now(&pool).await).contains(&updated));
    tx.commit(fake).await.unwrap();
    let saved = snapshot(&pool, "north").await;
    assert_eq!(saved["revision"], 1);
    assert_eq!(saved["state"]["last_modified"], "1900-01-01");
    assert!(saved["completed_at"].is_null());
    assert_ne!(saved["last_modified"], original["last_modified"]);
    let mut tx = store.begin().await.unwrap();
    stale.finish();
    assert!(matches!(
        tx.save_saga(&mut stale).await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(tx.commit(fake).await, Err(Error::RollbackOnly)));
    assert_eq!(snapshot(&pool, "north").await, saved);
    assert_eq!(snapshot(&pool, "south").await, neighbor);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn first_turn_stamps_each_save_and_late_messages_preserve_completion(pool: PgPool) {
    let store = Store::new(pool.clone());
    sqlx::query(
        "CREATE TABLE early_save (stamp timestamptz NOT NULL, observed_at timestamptz NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle_saga::<Change, State, _, _>(
            "changes",
            Codecs::default(),
            |m| CorrelationKey::new(&m.correlation).map_err(|_| HandlerFailure::Reject),
            SagaInitialization::Start(|| State { count: 0 }),
            |message, saga, scope| {
                Box::pin(async move {
                    let inserted = saga.last_modified().unwrap();
                    saga.state_mut().count += 1;
                    scope
                        .schedule_saga_timeout(saga, "timeouts", Utc::now() + TimeDelta::hours(1))
                        .await
                        .unwrap();
                    let early = saga.last_modified().unwrap();
                    assert!(early > inserted);
                    let stored: (i64, DateTime<Utc>, Option<DateTime<Utc>>) = sqlx::query_as(
                        "SELECT revision,last_modified,completed_at FROM raddle_sagas
                         WHERE tenant='trusted' AND kind=$1 AND correlation='order'",
                    )
                    .bind(State::NAME)
                    .fetch_one(scope.connection())
                    .await
                    .unwrap();
                    assert_eq!(stored, (1, early, None));
                    sqlx::query("INSERT INTO early_save VALUES ($1,clock_timestamp())")
                        .bind(early)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    if message.fail {
                        return Err(HandlerFailure::Reject);
                    }
                    assert!(message.finish);
                    saga.finish();
                    assert_eq!(saga.completed_at(), None);
                    Ok(())
                })
            },
        )
        .unwrap();
    enqueue(&store, "order", true, false).await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_sagas")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM early_save")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    enqueue(&store, "order", false, true).await;
    let before = now(&pool).await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let after = now(&pool).await;
    let completed = snapshot(&pool, "trusted").await;
    assert_eq!(completed["revision"], 2);
    assert_eq!(completed["completed"], true);
    assert!(completed["timeout_due"].is_null());
    let mut tx = store.begin().await.unwrap();
    let saga = tx
        .saga::<State>("trusted", "order", || unreachable!())
        .await
        .unwrap();
    let stamp = saga.completed_at().unwrap();
    assert_eq!(saga.last_modified(), Some(stamp));
    tx.commit(Utc::now()).await.unwrap();
    let (early, observed): (DateTime<Utc>, DateTime<Utc>) =
        sqlx::query_as("SELECT stamp,observed_at FROM early_save")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!((before..=observed).contains(&early));
    assert!(stamp > early && (observed..=after).contains(&stamp));
    enqueue(&store, "order", false, false).await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(snapshot(&pool, "trusted").await, completed);
    let outcomes: (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE status='completed'),count(*) FILTER (WHERE status='dead')
         FROM raddle_jobs WHERE source='ingress'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(outcomes, (2, 1));
    let mut tx = store.begin().await.unwrap();
    tx.migrate_saga::<Upgraded>("trusted", "order", 1, |_| Ok(Upgraded { count: 1 }))
        .await
        .unwrap();
    tx.commit(Utc::now()).await.unwrap();
    let migrated = snapshot(&pool, "trusted").await;
    assert_eq!(migrated["revision"], 3);
    assert_eq!(migrated["last_modified"], completed["last_modified"]);
    assert_eq!(migrated["completed_at"], completed["completed_at"]);
}
