//! Retained lifetimes, local admission fences and explicit retirement on real files.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{
    Delivery, DeliveryKind, Error, FailureDisposition, Saga, SagaState, Store, Worker,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[derive(Default, Deserialize, Serialize)]
struct Order(u32);
impl SagaState for Order {
    const NAME: &'static str = "retention.order";
    const RETAIN_COMPLETED: bool = true;
}

// A different registration for the same persisted kind uses physical deletion.
#[derive(Default, Deserialize, Serialize)]
struct Ordinary(u32);
impl SagaState for Ordinary {
    const NAME: &'static str = Order::NAME;
}

#[derive(Deserialize, Serialize)]
struct Turn(String, bool);
impl WireMessage for Turn {
    const NAME: &'static str = "retention.turn";
    const VERSION: u32 = 1;
}

async fn queue(store: &Store, tenant: &str, route: &str, id: &str, finish: bool) -> Uuid {
    let mut message = Envelope::encode(&Turn(id.into(), finish))
        .unwrap()
        .with_header("tenant".into(), "forged".into())
        .unwrap();
    let now = Utc::now();
    let deliveries = [Delivery::new(DeliveryKind::Local, route, now)];
    let mut scope = store.begin().await.unwrap();
    let jobs = if route == "timer" {
        message = message.with_header("saga-id".into(), id.into()).unwrap();
        scope
            .stage_scheduled("fixture", tenant, &message, &deliveries)
            .await
            .unwrap()
    } else {
        scope
            .stage("fixture", tenant, &message, &deliveries)
            .await
            .unwrap()
    };
    scope.commit(now).await.unwrap();
    jobs[0]
}

fn transitions(store: &Store) -> Worker {
    let mut w = Worker::try_new(store.clone(), WAIT).unwrap();
    w.handle_saga_start_or_handle::<Turn, Order, _, _>(
        "turn",
        Codecs::default(),
        |m| Some(&m.0),
        Order::default,
        |m, saga, _| {
            Box::pin(async move {
                saga.state_mut().0 += 1;
                if m.1 {
                    saga.mark_completed();
                }
                Ok(())
            })
        },
    )
    .unwrap();
    w
}

fn timers(store: &Store) -> Worker {
    let mut w = Worker::try_new(store.clone(), WAIT).unwrap();
    w.handle_saga_timeout::<Turn, Ordinary, _, _>(
        "timer",
        Codecs::default(),
        |_| None,
        |_, saga, _| {
            Box::pin(async move {
                saga.state_mut().0 += 10;
                Ok(())
            })
        },
    )
    .unwrap();
    w
}

async fn settle(store: &Store, worker: &Worker, tenant: &str, job: Uuid, status: &str) {
    assert!(worker.run_once().await.unwrap());
    assert_eq!(
        store.inspect(tenant, job).await.unwrap().unwrap().status,
        status
    );
}

async fn turn(store: &Store, tenant: &str, id: &str, finish: bool) -> Saga<Order> {
    let job = queue(store, tenant, "turn", id, finish).await;
    settle(store, &transitions(store), tenant, job, "completed").await;
    store
        .load_saga_including_completed::<Order>(tenant, id)
        .await
        .unwrap()
        .unwrap()
}

async fn clock(store: &Store) -> DateTime<Utc> {
    let mut tx = store.begin().await.unwrap();
    let ms: i64 = sqlx::query_scalar(
        "SELECT strftime('%s','now') * 1000 + CAST(substr(strftime('%f','now'),4) AS INTEGER)",
    )
    .fetch_one(tx.connection())
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    DateTime::from_timestamp_millis(ms).unwrap()
}

#[tokio::test]
async fn completed_state_survives_restart_and_blocks_default_registrations() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("orders.sqlite");
    let store = Store::open(&file).await.unwrap();
    store.migrate().await.unwrap();
    let mut stale = turn(&store, "a", "one", false).await;
    assert!(!stale.is_completed());
    assert_eq!(stale.completed_at(), None);
    let sibling = turn(&store, "b", "one", false).await;
    let timer = queue(&store, "a", "timer", "one", false).await;
    let before = clock(&store).await;
    let closed = turn(&store, "a", "one", true).await;
    let stamp = closed.completed_at().unwrap();
    assert!((before..=clock(&store).await).contains(&stamp));
    assert_eq!(closed.last_modified(), Some(stamp));
    assert_eq!((closed.revision(), closed.state().0), (3, 2));
    assert!(closed.is_completed());
    store.close().await;

    let store = Store::open(file).await.unwrap();
    assert!(
        store
            .load_saga::<Order>("a", "one")
            .await
            .unwrap()
            .is_none()
    );
    let mut late = Worker::try_new(store.clone(), WAIT).unwrap();
    late.handle_existing_saga::<Turn, Ordinary, _, _>(
        "business",
        Codecs::default(),
        |m| Some(&m.0),
        |_, _, _| panic!("late business callback"),
    )
    .unwrap();
    late.handle_saga_start::<Turn, Ordinary, _, _>(
        "start",
        Codecs::default(),
        |m| Ok(m.0.clone()),
        |_, _, _| panic!("duplicate initializer"),
    )
    .unwrap();
    late.handle_saga_start_or_handle::<Turn, Ordinary, _, _>(
        "upsert",
        Codecs::default(),
        |m| Some(&m.0),
        || panic!("recreated retained saga"),
        |_, _, _| panic!("late transition"),
    )
    .unwrap();
    for route in ["business", "start", "upsert"] {
        let job = queue(&store, "a", route, "one", false).await;
        settle(&store, &late, "a", job, "dead").await;
    }
    settle(&store, &timers(&store), "a", timer, "completed").await;
    let missing = queue(&store, "a", "timer", "missing", false).await;
    settle(&store, &timers(&store), "a", missing, "dead").await;
    let normal = queue(&store, "b", "timer", "one", false).await;
    settle(&store, &timers(&store), "b", normal, "completed").await;
    let neighbor = store.load_saga::<Order>("b", "one").await.unwrap().unwrap();
    assert_eq!(
        (neighbor.revision(), neighbor.state().0),
        (sibling.revision() + 1, 11)
    );
    let claim = claim(&store, "edit").await;
    let mut scope = store.execution(&claim, Utc::now()).await.unwrap();
    assert!(matches!(
        scope.save_saga(&mut stale).await,
        Err(Error::SagaConflict)
    ));
    assert!(matches!(
        scope.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    let final_row = store
        .load_saga_including_completed::<Order>("a", "one")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((final_row.revision(), final_row.state().0), (3, 2));
    assert_eq!(final_row.completed_at(), Some(stamp));
    assert_eq!(final_row.last_modified(), Some(stamp));
    store.close().await;
}

async fn claim(store: &Store, route: &str) -> raddle_sqlite::Claim {
    queue(store, "a", route, "one", false).await;
    store
        .claim_for(DeliveryKind::Local, route, 1, WAIT, Utc::now())
        .await
        .unwrap()
        .pop()
        .unwrap()
}

#[tokio::test]
async fn pruning_fences_bookings_queued_payloads_and_claims_across_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("reuse.sqlite");
    let store = Store::open(&file).await.unwrap();
    store.migrate().await.unwrap();
    let mut old = turn(&store, "a", "one", false).await;
    let timer = queue(&store, "a", "timer", "one", false).await;
    let held = claim(&store, "held").await;
    let finished = turn(&store, "a", "one", true).await;
    let stale_start = queue(&store, "a", "turn", "one", false).await;
    let stale_update = queue(&store, "a", "turn", "one", true).await;
    let cutoff = finished.completed_at().unwrap();
    assert_eq!(
        store
            .prune_completed_sagas::<Order>("a", cutoff, 1)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .prune_completed_sagas::<Order>("a", cutoff + TimeDelta::milliseconds(1), 1)
            .await
            .unwrap(),
        1
    );
    store.close().await;
    let store = Store::open(file).await.unwrap();
    settle(&store, &transitions(&store), "a", stale_start, "dead").await;
    assert!(
        store
            .load_saga_including_completed::<Order>("a", "one")
            .await
            .unwrap()
            .is_none()
    );

    // Create through a different route while the old payload-only update is pending.
    let mut create = Worker::try_new(store.clone(), WAIT).unwrap();
    create
        .register_saga_start::<Turn, Order>(
            "create",
            Codecs::default(),
            |m| &m.0,
            |_| Ok(Order(40)),
        )
        .unwrap();
    let fresh = queue(&store, "a", "create", "one", false).await;
    settle(&store, &create, "a", fresh, "completed").await;
    settle(&store, &transitions(&store), "a", stale_update, "dead").await;
    settle(&store, &timers(&store), "a", timer, "completed").await;
    let replacement = turn(&store, "a", "one", false).await;
    assert_eq!(old.revision(), replacement.revision());
    assert_eq!(replacement.state().0, 41);
    let later = Utc::now() + TimeDelta::seconds(30);
    let recovered = store
        .claim_for(DeliveryKind::Local, "held", 1, WAIT, later)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(held.id().unwrap(), recovered.id().unwrap());
    assert!(matches!(
        store.execution(&held, later).await,
        Err(Error::StaleClaim)
    ));
    let mut tx = store.execution(&recovered, later).await.unwrap();
    assert!(tx.load_saga::<Order>("one").await.unwrap().is_none());
    let mut detached = replacement;
    assert!(matches!(
        tx.save_saga(&mut detached).await,
        Err(Error::SagaConflict)
    ));
    tx.rollback().await.unwrap();
    let mut tx = store.execution(&recovered, later).await.unwrap();
    assert!(matches!(
        tx.insert_saga("one", Order(0)).await,
        Err(Error::SagaConflict)
    ));
    tx.rollback().await.unwrap();
    let edit = claim(&store, "edit").await;
    let mut tx = store.execution(&edit, Utc::now()).await.unwrap();
    assert!(matches!(
        tx.save_saga(&mut old).await,
        Err(Error::SagaConflict)
    ));
    tx.rollback().await.unwrap();
    let current = store.load_saga::<Order>("a", "one").await.unwrap().unwrap();
    assert_eq!((current.revision(), current.state().0), (2, 41));
    store.close().await;
}

#[tokio::test]
async fn default_finish_deletes_and_allows_the_next_queued_start() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("default.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut w = Worker::try_new(store.clone(), WAIT).unwrap();
    w.handle_saga_start_or_handle::<Turn, Ordinary, _, _>(
        "ordinary",
        Codecs::default(),
        |m| Some(&m.0),
        Ordinary::default,
        |message, saga, _| {
            Box::pin(async move {
                saga.state_mut().0 += 1;
                if message.1 {
                    saga.mark_completed();
                }
                Ok(())
            })
        },
    )
    .unwrap();
    let finish = queue(&store, "a", "ordinary", "one", true).await;
    let start = queue(&store, "a", "ordinary", "one", false).await;
    settle(&store, &w, "a", finish, "completed").await;
    assert!(
        store
            .load_saga_including_completed::<Ordinary>("a", "one")
            .await
            .unwrap()
            .is_none()
    );
    settle(&store, &w, "a", start, "completed").await;
    let live = store
        .load_saga::<Ordinary>("a", "one")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((live.revision(), live.state().0), (2, 1));
    assert!(!live.is_completed());
    store.close().await;
}

#[tokio::test]
async fn failed_finish_rolls_back_early_save_effect_and_completion_then_retry_can_finish() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("rollback.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let original = turn(&store, "a", "one", false).await;
    let mut tx = store.begin().await.unwrap();
    sqlx::query(
        "CREATE TRIGGER refuse_finish AFTER UPDATE ON raddle_sagas
         WHEN NEW.completed=1 AND NEW.completed_at IS NOT NULL AND NEW.revision=4
         BEGIN SELECT RAISE(ABORT,'refused final save'); END",
    )
    .execute(tx.connection())
    .await
    .unwrap();
    tx.commit(Utc::now()).await.unwrap();
    let mut w = Worker::try_new(store.clone(), WAIT).unwrap();
    w.handle_existing_saga::<Turn, Order, _, _>(
        "finish",
        Codecs::default(),
        |m| Some(&m.0),
        |message, saga, scope| {
            Box::pin(async move {
                saga.state_mut().0 += 1;
                scope.save_saga(saga).await.unwrap();
                assert_eq!(saga.completed_at(), None);
                scope
                    .stage(
                        "orders",
                        "a",
                        &Envelope::encode(&message).unwrap(),
                        &[Delivery::new(DeliveryKind::Remote, "audit", Utc::now())],
                    )
                    .await
                    .unwrap();
                saga.state_mut().0 += 1;
                saga.mark_completed();
                Ok(())
            })
        },
    )
    .unwrap();
    let job = queue(&store, "a", "finish", "one", true).await;
    settle(&store, &w, "a", job, "ready").await;
    let open = store.load_saga::<Order>("a", "one").await.unwrap().unwrap();
    assert_eq!((open.revision(), open.state().0), (2, 1));
    assert_eq!(open.last_modified(), original.last_modified());
    assert!(!open.is_completed());
    assert_eq!(open.completed_at(), None);
    assert!(
        store
            .claim(DeliveryKind::Remote, 1, WAIT, Utc::now())
            .await
            .unwrap()
            .is_empty()
    );
    let mut tx = store.begin().await.unwrap();
    sqlx::query("DROP TRIGGER refuse_finish")
        .execute(tx.connection())
        .await
        .unwrap();
    sqlx::query("UPDATE raddle_jobs SET available_at=0 WHERE id=? AND status='ready'")
        .bind(job.to_string())
        .execute(tx.connection())
        .await
        .unwrap();
    tx.commit(Utc::now()).await.unwrap();
    settle(&store, &w, "a", job, "completed").await;
    let closed = store
        .load_saga_including_completed::<Order>("a", "one")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((closed.revision(), closed.state().0), (4, 3));
    assert!(closed.completed_at().is_some());
    assert_eq!(closed.completed_at(), closed.last_modified());
    assert_eq!(
        store
            .claim(DeliveryKind::Remote, 2, WAIT, Utc::now())
            .await
            .unwrap()
            .len(),
        1
    );
    store.close().await;
}

#[tokio::test]
async fn upgrade_and_bounded_retirement_preserve_undated_open_and_unrelated_rows() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("upgrade.sqlite");
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&file)
            .create_if_missing(true),
    )
    .await
    .unwrap();
    let mut old = sqlx::migrate!();
    old.migrations.to_mut().retain(|m| m.version < 202612300004);
    old.run(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO raddle_sagas(tenant,kind,id,revision,state,incarnation)
                 VALUES('a',?,'legacy',5,'7',randomblob(16))",
    )
    .bind(Order::NAME)
    .execute(&pool)
    .await
    .unwrap();
    let store = Store::new(pool);
    store.migrate().await.unwrap();
    let legacy = store
        .load_saga::<Order>("a", "legacy")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((legacy.revision(), legacy.state().0), (5, 7));
    assert_eq!(
        (
            legacy.is_completed(),
            legacy.completed_at(),
            legacy.last_modified()
        ),
        (false, None, None)
    );
    let first = turn(&store, "a", "first", true).await;
    assert_eq!(
        (first.is_completed(), first.revision(), first.state().0),
        (true, 2, 1)
    );
    turn(&store, "a", "second", true).await;
    turn(&store, "a", "unknown", true).await;
    turn(&store, "b", "first", true).await;
    let mut tx = store.begin().await.unwrap();
    sqlx::query("UPDATE raddle_sagas SET completed_at=NULL WHERE id='unknown'")
        .execute(tx.connection())
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO raddle_sagas(tenant,kind,id,revision,state,completed,completed_at)
                 VALUES('a','other.kind','first',1,'0',1,1)",
    )
    .execute(tx.connection())
    .await
    .unwrap();
    tx.commit(Utc::now()).await.unwrap();
    let open = store
        .list_sagas::<Order>("a", None, 10, false)
        .await
        .unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].id(), "legacy");
    let all = store.list_sagas::<Order>("a", None, 2, true).await.unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(
        store
            .list_sagas::<Order>("a", Some(all[1].id()), 2, true)
            .await
            .unwrap()
            .len(),
        2
    );
    let future = clock(&store).await + TimeDelta::seconds(1);
    for limit in [0, 257] {
        assert!(
            store
                .prune_completed_sagas::<Order>("a", future, limit)
                .await
                .is_err()
        );
    }
    for count in [1, 1, 0] {
        assert_eq!(
            store
                .prune_completed_sagas::<Order>("a", future, 1)
                .await
                .unwrap(),
            count
        );
    }
    assert!(
        store
            .load_saga::<Order>("a", "legacy")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .load_saga_including_completed::<Order>("b", "first")
            .await
            .unwrap()
            .unwrap()
            .is_completed()
    );
    let unknown = store
        .load_saga_including_completed::<Order>("a", "unknown")
        .await
        .unwrap()
        .unwrap();
    assert!(unknown.is_completed());
    assert!(unknown.last_modified().is_some());
    assert_eq!(unknown.completed_at(), None);
    let job = queue(&store, "a", "turn", "unknown", false).await;
    settle(&store, &transitions(&store), "a", job, "dead").await;
    let mut tx = store.begin().await.unwrap();
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_sagas WHERE kind='other.kind'")
            .fetch_one(tx.connection())
            .await
            .unwrap();
    assert_eq!(count, 1);
    tx.rollback().await.unwrap();
    store.close().await;
}
