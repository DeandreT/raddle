use super::*;
use chrono::DateTime;
use raddle_postgres::{Error, SagaTimeout, Scope};
use sqlx::migrate::Migrator;

#[derive(Serialize, Deserialize)]
struct Next(u32);
impl SagaState for Next {
    const NAME: &'static str = State::NAME;
    const VERSION: u32 = 2;
}

async fn finish(store: &Store, id: &str) -> DateTime<Utc> {
    let mut tx = store.begin().await.unwrap();
    let mut saga = tx.saga("north", id, || State { count: 0 }).await.unwrap();
    saga.finish();
    tx.save_saga(&mut saga).await.unwrap();
    tx.commit(Utc::now()).await.unwrap();
    saga.completed_at().unwrap()
}

async fn row(pool: &PgPool, id: &str) -> Option<serde_json::Value> {
    sqlx::query_scalar(
        "SELECT to_jsonb(s) FROM raddle_sagas s
        WHERE tenant='north' AND kind=$1 AND correlation=$2",
    )
    .bind(State::NAME)
    .bind(id)
    .fetch_optional(pool)
    .await
    .unwrap()
}

async fn repeatable(pool: &PgPool) -> Scope<'static> {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .unwrap();
    Scope::enroll(tx)
}

async fn floor(scope: &mut Scope<'_>) -> Option<(i64, String)> {
    sqlx::query_as(
        "SELECT timer_floor,xmin::text FROM raddle_saga_retired_keys
                    WHERE tenant='north' AND kind=$1 AND correlation='same'",
    )
    .bind(State::NAME)
    .fetch_optional(scope.connection())
    .await
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn enrolled_recreation_retries_invisible_and_advanced_timer_floors(pool: PgPool) {
    let store = Store::new(pool.clone());
    let timers = |route: &str| {
        let mut worker = Worker::new(store.clone(), RetryPolicy::default());
        worker
            .handle_saga::<SagaTimeout, State, _, _>(
                route,
                Codecs::default(),
                |m| CorrelationKey::new(&m.correlation).map_err(|_| HandlerFailure::Reject),
                SagaInitialization::ExistingOnly,
                |timeout, saga, _| {
                    Box::pin(async move {
                        assert!(saga.accepts_timeout(&timeout, Utc::now()));
                        saga.state_mut().count = u32::try_from(timeout.generation).unwrap();
                        Ok(())
                    })
                },
            )
            .unwrap();
        worker
    };
    let old = timers("old");
    let valid = timers("valid");
    let due = Utc::now() - TimeDelta::minutes(1);
    for prior in [None, Some(2_i64)] {
        // This SELECT fixes the enrolled snapshot before the other connection
        // creates and retires a saga that never appears in that snapshot.
        let mut stale = repeatable(&pool).await;
        let seen = floor(&mut stale).await;
        assert_eq!(seen.as_ref().map(|r| r.0), prior);
        let mut other = repeatable(&pool).await;
        let mut saga = other
            .saga("north", "same", || State { count: 0 })
            .await
            .unwrap();
        assert_eq!(floor(&mut other).await, seen);
        other
            .schedule_saga_timeout(&mut saga, "old", due)
            .await
            .unwrap();
        saga.finish();
        other.save_saga(&mut saga).await.unwrap();
        other.commit(Utc::now()).await.unwrap();
        let cutoff = saga.completed_at().unwrap() + TimeDelta::microseconds(1);
        assert_eq!(
            old.prune_completed_sagas::<State>("north", cutoff, 1)
                .await
                .unwrap(),
            1
        );
        let mut reader = store.begin().await.unwrap();
        let retired = floor(&mut reader).await.unwrap();
        reader.rollback().await.unwrap();
        assert_eq!(retired.0, prior.unwrap_or(0) + 1);
        assert_eq!(floor(&mut stale).await, seen);
        let error = match stale.saga("north", "same", || State { count: 99 }).await {
            Err(Error::Database(error)) => error,
            Err(error) => panic!("unexpected rejection: {error:?}"),
            Ok(_) => panic!("accepted stale floor {seen:?} after retirement {retired:?}"),
        };
        let code = error.as_database_error().and_then(|e| e.code());
        eprintln!("retirement snapshot={seen:?} committed={retired:?} sqlstate={code:?}");
        assert_eq!(code.as_deref(), Some("40001"), "{error:?}");
        assert!(matches!(
            stale.commit(Utc::now()).await,
            Err(Error::RollbackOnly)
        ));
        assert!(row(&pool, "same").await.is_none());

        let mut retry = repeatable(&pool).await;
        assert_eq!(floor(&mut retry).await.as_ref(), Some(&retired));
        let mut next = retry
            .saga("north", "same", || State { count: 0 })
            .await
            .unwrap();
        retry
            .schedule_saga_timeout(&mut next, "valid", due)
            .await
            .unwrap();
        retry.commit(Utc::now()).await.unwrap();
        let booked = row(&pool, "same").await.unwrap();
        assert_eq!(booked["revision"], 1);
        assert_eq!(booked["timeout_generation"], 1);
        assert_eq!(old.run_once(1).await.unwrap(), 1);
        assert_eq!(row(&pool, "same").await.unwrap(), booked);
        assert_eq!(valid.run_once(1).await.unwrap(), 1);
        let handled = row(&pool, "same").await.unwrap();
        eprintln!(
            "timer floor={} local={} booked_revision={} handled_revision={} handler_generation={}",
            retired.0,
            booked["timeout_generation"],
            booked["revision"],
            handled["revision"],
            handled["state"]["count"]
        );
        assert_eq!(handled["revision"], 2);
        assert_eq!(handled["state"]["count"], retired.0 + 1);
        let cutoff = finish(&store, "same").await + TimeDelta::microseconds(1);
        assert_eq!(
            valid
                .prune_completed_sagas::<State>("north", cutoff, 1)
                .await
                .unwrap(),
            1
        );
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_jobs WHERE source='raddle.sagas' AND status='completed'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        4
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn cancelled_recreation_cannot_reload_its_unverified_row_or_commit_a_timer(pool: PgPool) {
    let store = Store::new(pool.clone());
    let worker = worker(store.clone(), SagaInitialization::ExistingOnly);
    // Block only the replacement. AFTER INSERT means the live row exists,
    // but SQLx cannot yet return control to the retirement check.
    sqlx::raw_sql(
        "CREATE FUNCTION pause_recreation() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_advisory_xact_lock(1051, 83); RETURN NULL; END; $$;
         CREATE TRIGGER pause_recreation AFTER INSERT ON raddle_sagas
         FOR EACH ROW WHEN (NEW.state->>'count' = '99') EXECUTE FUNCTION pause_recreation();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut stale = repeatable(&pool).await;
    assert_eq!(floor(&mut stale).await, None);
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(stale.connection())
        .await
        .unwrap();

    let mut other = store.begin().await.unwrap();
    let mut first = other
        .saga("north", "same", || State { count: 1 })
        .await
        .unwrap();
    let due = Utc::now() - TimeDelta::minutes(1);
    other
        .schedule_saga_timeout(&mut first, "old", due)
        .await
        .unwrap();
    first.finish();
    other.save_saga(&mut first).await.unwrap();
    other.commit(Utc::now()).await.unwrap();
    let cutoff = first.completed_at().unwrap() + TimeDelta::microseconds(1);
    assert_eq!(
        worker
            .prune_completed_sagas::<State>("north", cutoff, 1)
            .await
            .unwrap(),
        1
    );

    let mut blocker = store.begin().await.unwrap();
    let retired = floor(&mut blocker).await.unwrap();
    assert_eq!(retired.0, 1);
    assert_eq!(floor(&mut stale).await, None);
    sqlx::query("SELECT pg_advisory_xact_lock(1051, 83)")
        .execute(blocker.connection())
        .await
        .unwrap();
    let mut creating = Box::pin(stale.saga("north", "same", || State { count: 99 }));
    tokio::select! {
        _ = &mut creating => panic!("creation returned before the AFTER INSERT gate"),
        wait = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let blocked: bool = sqlx::query_scalar("SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))")
                    .bind(pid).fetch_one(blocker.connection()).await.unwrap();
                if blocked { break; }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }) => wait.unwrap(),
    }
    drop(creating);
    blocker.rollback().await.unwrap();

    // Drain the in-flight statement. Prove the trigger ran and the caller
    // really can see a partial insert on this same enrolled connection.
    let partial: (i32, i64, i64) = sqlx::query_as(
        "SELECT (state->>'count')::int,revision,timeout_generation FROM raddle_sagas
         WHERE tenant='north' AND kind=$1 AND correlation='same'",
    )
    .bind(State::NAME)
    .fetch_one(stale.connection())
    .await
    .unwrap();
    eprintln!("cancelled AFTER INSERT pid={pid} committed_floor={retired:?} partial={partial:?}");
    assert_eq!(partial, (99, 0, 0));
    let reload = stale
        .saga::<State>("north", "same", || unreachable!())
        .await;
    eprintln!(
        "cancelled creation reload error={:?}",
        reload.as_ref().err()
    );
    assert!(matches!(reload, Err(Error::RollbackOnly)));
    let commit = stale.commit(Utc::now()).await;
    eprintln!("cancelled creation commit={commit:?}");
    assert!(matches!(commit, Err(Error::RollbackOnly)));
    assert!(row(&pool, "same").await.is_none());
    let mut reader = store.begin().await.unwrap();
    assert_eq!(floor(&mut reader).await, Some(retired));
    let jobs: Vec<String> = sqlx::query_scalar("SELECT destination FROM raddle_jobs")
        .fetch_all(reader.connection())
        .await
        .unwrap();
    eprintln!("post-rollback destinations={jobs:?}");
    assert_eq!(jobs, ["old"]);
    reader.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn upgrade_preserves_unknowns_and_pruning_is_strict_scoped_and_bounded(pool: PgPool) {
    let migrations = sqlx::migrate!();
    let predecessor = Migrator {
        migrations: migrations
            .iter()
            .filter(|m| m.version < 20261230072100)
            .cloned()
            .collect::<Vec<_>>()
            .into(),
        ..Migrator::DEFAULT
    };
    predecessor.run(&pool).await.unwrap();
    sqlx::query("INSERT INTO raddle_sagas(tenant,kind,correlation,schema_version,state,completed,completed_at)
        VALUES ('north',$1,'unknown',1,'{}',true,NULL),
               ('north',$1,'open',1,'{\"count\":9}',false,NULL),
               ('south',$1,'same',1,'{}',true,'epoch'),
               ('north','other.saga','same',1,'{}',true,'epoch'),
               ('north',$1,'newer',2,'{}',true,'epoch')")
        .bind(State::NAME).execute(&pool).await.unwrap();
    sqlx::query(
        "UPDATE raddle_sagas SET timeout_due='epoch',timeout_generation=7 WHERE correlation='open'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let mut tx = store.begin().await.unwrap();
    let open = tx
        .saga::<State>("north", "open", || unreachable!())
        .await
        .unwrap();
    assert!(open.accepts_timeout(
        &SagaTimeout {
            kind: State::NAME.into(),
            correlation: "open".into(),
            generation: 7
        },
        Utc::now()
    ));
    assert_eq!(open.last_modified(), None);
    tx.commit(Utc::now()).await.unwrap();
    let worker = worker(store.clone(), SagaInitialization::ExistingOnly);
    let at = finish(&store, "same").await;
    let later = at + TimeDelta::microseconds(1);
    for limit in [0, 1001] {
        assert!(
            worker
                .prune_completed_sagas::<State>("north", later, limit)
                .await
                .is_err()
        );
    }
    assert!(
        worker
            .prune_completed_sagas::<Next>("north", later, 1)
            .await
            .is_err()
    );
    assert_eq!(
        worker
            .prune_completed_sagas::<State>("north", at, 10)
            .await
            .unwrap(),
        0
    );
    assert!(row(&pool, "same").await.is_some());
    assert_eq!(
        worker
            .prune_completed_sagas::<State>("north", later, 10)
            .await
            .unwrap(),
        1
    );
    assert!(row(&pool, "same").await.is_none());
    let unknown = row(&pool, "unknown").await.unwrap();
    assert!(unknown["completed_at"].is_null() && unknown["last_modified"].is_null());
    finish(&store, "a").await;
    let end = finish(&store, "b").await + TimeDelta::seconds(1);
    assert_eq!(
        worker
            .prune_completed_sagas::<State>("north", end, 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        worker
            .prune_completed_sagas::<State>("north", end, 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_sagas")
            .fetch_one(&pool)
            .await
            .unwrap(),
        5
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn concurrent_completion_and_locked_tombstones_are_skipped(pool: PgPool) {
    let store = Store::new(pool.clone());
    let worker = worker(store.clone(), SagaInitialization::ExistingOnly);
    let mut tx = store.begin().await.unwrap();
    tx.saga("north", "open", || State { count: 0 })
        .await
        .unwrap();
    tx.commit(Utc::now()).await.unwrap();
    finish(&store, "locked").await;
    finish(&store, "free").await;
    let mut tx = store.begin().await.unwrap();
    tx.saga::<State>("north", "locked", || unreachable!())
        .await
        .unwrap();
    let mut saga = tx
        .saga::<State>("north", "open", || unreachable!())
        .await
        .unwrap();
    saga.finish();
    tx.save_saga(&mut saga).await.unwrap();
    let before = saga.completed_at().unwrap() + TimeDelta::seconds(1);
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            worker.prune_completed_sagas::<State>("north", before, 1)
        )
        .await
        .unwrap()
        .unwrap(),
        1
    );
    assert!(row(&pool, "free").await.is_none());
    assert_eq!(row(&pool, "open").await.unwrap()["completed"], false);
    assert!(row(&pool, "locked").await.is_some());
    tx.commit(Utc::now()).await.unwrap();
    assert_eq!(
        worker
            .prune_completed_sagas::<State>("north", before, 10)
            .await
            .unwrap(),
        2
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn reused_keys_fence_equal_revisions_migrations_and_delayed_wakeups(pool: PgPool) {
    let store = Store::new(pool.clone());
    let timers = |route: &str| {
        let mut worker = Worker::new(store.clone(), RetryPolicy::default());
        worker
            .handle_saga::<SagaTimeout, State, _, _>(
                route,
                Codecs::default(),
                |m| CorrelationKey::new(&m.correlation).map_err(|_| HandlerFailure::Reject),
                SagaInitialization::Start(|| State { count: 0 }),
                |timeout, saga, _| {
                    Box::pin(async move {
                        assert!(saga.accepts_timeout(&timeout, Utc::now()));
                        saga.state_mut().count += 1;
                        Ok(())
                    })
                },
            )
            .unwrap();
        worker
    };
    let worker = timers("old");
    let mut tx = store.begin().await.unwrap();
    let mut old = tx
        .saga("north", "same", || State { count: 7 })
        .await
        .unwrap();
    let past = Utc::now() - TimeDelta::minutes(1);
    tx.schedule_saga_timeout(&mut old, "old", past)
        .await
        .unwrap();
    tx.commit(Utc::now()).await.unwrap();
    let first = row(&pool, "same").await.unwrap();
    let cutoff = finish(&store, "same").await + TimeDelta::microseconds(1);
    assert_eq!(
        worker
            .prune_completed_sagas::<State>("north", cutoff, 1)
            .await
            .unwrap(),
        1
    );
    let mut tx = store.begin().await.unwrap();
    let mut current = tx
        .saga("north", "same", || State { count: 42 })
        .await
        .unwrap();
    tx.schedule_saga_timeout(&mut current, "current", past + TimeDelta::seconds(1))
        .await
        .unwrap();
    tx.commit(Utc::now()).await.unwrap();
    let second = row(&pool, "same").await.unwrap();
    for field in ["revision", "timeout_generation", "schema_version"] {
        assert_eq!(first[field], second[field]);
    }
    assert_ne!(first["incarnation"], second["incarnation"]);
    let timer = SagaTimeout {
        kind: State::NAME.into(),
        correlation: "same".into(),
        generation: 1,
    };
    assert!(old.accepts_timeout(&timer, Utc::now()));
    assert!(!current.accepts_timeout(&timer, Utc::now()));
    let mut tx = store.begin().await.unwrap();
    assert!(matches!(
        tx.save_saga(&mut old).await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        tx.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    let mut tx = store.begin().await.unwrap();
    assert!(matches!(
        tx.schedule_saga_timeout(&mut old, "stale", past).await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        tx.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE destination='stale'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let mut tx = store.begin().await.unwrap();
    assert!(matches!(
        tx.migrate_current_saga::<Next>(&old, |_| unreachable!())
            .await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        tx.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    let mut tx = store.begin().await.unwrap();
    assert!(matches!(
        tx.migrate_saga::<Next>("north", "same", 1, |_| unreachable!())
            .await,
        Err(Error::StaleClaim)
    ));
    tx.rollback().await.unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(row(&pool, "same").await.unwrap(), second);
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT status::text FROM raddle_jobs WHERE destination='old'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        "completed"
    );
    assert_eq!(timers("current").run_once(1).await.unwrap(), 1);
    let after = row(&pool, "same").await.unwrap();
    assert_eq!(after["state"]["count"], 43);
    assert_eq!(after["revision"], 2);
    let mut tx = store.begin().await.unwrap();
    assert!(matches!(
        tx.migrate_current_saga::<Next>(&current, |_| unreachable!())
            .await,
        Err(Error::StaleClaim)
    ));
    tx.rollback().await.unwrap();
    let mut tx = store.begin().await.unwrap();
    let latest = tx
        .saga::<State>("north", "same", || unreachable!())
        .await
        .unwrap();
    tx.migrate_current_saga::<Next>(&latest, |_| Ok(Next(43)))
        .await
        .unwrap();
    tx.commit(Utc::now()).await.unwrap();
    let upgraded = row(&pool, "same").await.unwrap();
    assert_eq!(upgraded["incarnation"], second["incarnation"]);
    assert_eq!(upgraded["schema_version"], 2);
    assert_eq!(upgraded["revision"], 3);
    assert_eq!(upgraded["last_modified"], after["last_modified"]);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn retired_timers_cannot_create_missing_rows_or_reuse_earlier_numbers(pool: PgPool) {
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
        .handle::<SagaTimeout, _>("late", Codecs::default(), |_, _| {
            Box::pin(async { panic!("retired timeout reached a handler") })
        })
        .unwrap();
    for generation in 1..=3 {
        let mut tx = store.begin().await.unwrap();
        let mut saga = tx
            .saga("north", "same", || State { count: 0 })
            .await
            .unwrap();
        tx.schedule_saga_timeout(&mut saga, "late", Utc::now() - TimeDelta::minutes(1))
            .await
            .unwrap();
        let timer = SagaTimeout {
            kind: State::NAME.into(),
            correlation: "same".into(),
            generation,
        };
        assert!(saga.accepts_timeout(&timer, Utc::now()));
        assert!(!saga.accepts_timeout(
            &SagaTimeout {
                generation: generation - 1,
                ..timer
            },
            Utc::now()
        ));
        tx.commit(Utc::now()).await.unwrap();
        let cutoff = finish(&store, "same").await + TimeDelta::microseconds(1);
        assert_eq!(
            worker
                .prune_completed_sagas::<State>("north", cutoff, 1)
                .await
                .unwrap(),
            1
        );
    }
    assert_eq!(worker.run_once(3).await.unwrap(), 3);
    assert!(row(&pool, "same").await.is_none());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE status='completed'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        3
    );
}
