//! Exclusive companion custody through the ordinary typed PostgreSQL receiver.
#![allow(clippy::unwrap_used)]

use chrono::{TimeDelta, Utc};
use raddle::KafkaRecordCoordinates;
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, Lease};
use raddle_postgres::{Delivery, DeliveryKind, Error, RetryPolicy, Store, Worker};
use sqlx::PgPool;
use std::time::Duration;

const DEST: &str = "global-orders1";
const SOURCE: &str = "orders";
const TENANT: &str = "trusted";

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn assigned_self_send_fails_fast_while_sibling_commits(pool: PgPool) {
    use std::sync::Arc;
    use tokio::sync::Notify;
    const OTHER: &str = "global-orders2";
    let store = Store::new(pool.clone());
    let options = ClusterOptions::new(
        "orders",
        &["worker"],
        vec![
            AgentSpec::exclusive_inbox(DEST, "worker").unwrap(),
            AgentSpec::exclusive_inbox(OTHER, "worker").unwrap(),
        ],
    )
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let node = cluster.register("owner", &["worker"]).await.unwrap();
    let acquire = async |dest: &str| {
        cluster
            .acquire(&node, &format!("listener.pg-inbox.{dest}"))
            .await
            .unwrap()
            .unwrap()
    };
    let first = acquire(DEST).await;
    let sibling = acquire(OTHER).await;
    let mut seed = store.begin().await.unwrap();
    seed.stage_received_exclusive(
        SOURCE,
        TENANT,
        &message(1),
        &delivery(),
        (&cluster, &first),
        None,
    )
    .await
    .unwrap();
    seed.commit(Utc::now()).await.unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    let held = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let context = (
        store.clone(),
        cluster.clone(),
        first.clone(),
        held.clone(),
        release.clone(),
    );
    worker.handle::<Work,_>(DEST,Codecs::default(),move |_,_| {
        let (store, cluster, lease, held, release) = context.clone();
        Box::pin(async move {
            let mut scope = store.begin().await.unwrap();
            let result = tokio::time::timeout(Duration::from_secs(2),
                scope.stage_received_exclusive(SOURCE,TENANT,&message(2),&delivery(),(&cluster,&lease),None)
            ).await.unwrap();
            assert!(matches!(result, Err(Error::Cluster(ClusterError::Database(sqlx::Error::Database(e)))) if e.code().as_deref()==Some("55P03")));
            assert!(matches!(scope.commit(Utc::now()).await, Err(Error::RollbackOnly)));
            held.notify_one();
            release.notified().await;
            Ok(())
        })
    }).unwrap();
    let mut inbox = worker.into_exclusive_inbox(TENANT, DEST).unwrap();
    let neighbor = async {
        held.notified().await;
        let mut d = delivery();
        d.destination = OTHER.into();
        d.partition_key = Some(OTHER.into());
        let mut scope = store.begin().await.unwrap();
        scope
            .stage_received_exclusive(SOURCE, TENANT, &message(3), &d, (&cluster, &sibling), None)
            .await
            .unwrap();
        scope.commit(Utc::now()).await.unwrap();
        let rows: Vec<String> =
            sqlx::query_scalar("SELECT status FROM raddle_jobs ORDER BY sequence")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(rows, ["active", "ready"]);
        release.notify_one();
    };
    tokio::time::timeout(Duration::from_secs(8), async {
        let (ran, ()) = tokio::join!(inbox.poll_assigned(&cluster, &first, 1), neighbor);
        assert!(ran.unwrap());
    })
    .await
    .unwrap();
    let mut retry = store.begin().await.unwrap();
    retry
        .stage_received_exclusive(
            SOURCE,
            TENANT,
            &message(4),
            &delivery(),
            (&cluster, &first),
            None,
        )
        .await
        .unwrap();
    retry.commit(Utc::now()).await.unwrap();
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Work(i32);
impl WireMessage for Work {
    const NAME: &'static str = "exclusive.admission";
    const VERSION: u32 = 1;
}

fn message(value: i32) -> Envelope {
    Envelope::encode(&Work(value))
        .unwrap()
        .with_header("tenant".into(), "forged".into())
        .unwrap()
        .with_header("destination".into(), "global-orders2".into())
        .unwrap()
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new("account")),
            Some("native-key".into()),
        ))
        .unwrap()
}

fn delivery() -> Delivery {
    let mut d = Delivery::new(DeliveryKind::ExclusiveInbox, DEST, Utc::now());
    d.partition_key = Some(DEST.into());
    d
}

async fn setup(pool: &PgPool) -> (Store, Cluster, Lease) {
    let options = ClusterOptions::new(
        "orders",
        &["worker"],
        vec![AgentSpec::exclusive_inbox(DEST, "worker").unwrap()],
    )
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let node = cluster.register("owner", &["worker"]).await.unwrap();
    let lease = cluster
        .acquire(&node, &format!("listener.pg-inbox.{DEST}"))
        .await
        .unwrap()
        .unwrap();
    (Store::new(pool.clone()), cluster, lease)
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pre_pull_check_does_not_authorize_a_stale_enrolled_snapshot(pool: PgPool) {
    use raddle_postgres::Scope;
    let (store, cluster, lease) = setup(&pool).await;
    let mut probe = store.begin().await.unwrap();
    probe
        .enforce_exclusive_admission(&cluster, &lease, DEST)
        .await
        .unwrap();
    probe.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("SELECT 1 FROM raddle_cluster_namespaces")
        .execute(&mut *tx)
        .await
        .unwrap();
    cluster.release(&lease).await.unwrap();
    let mut stale = Scope::enroll(tx);
    let result = stale
        .stage_received_exclusive(
            SOURCE,
            TENANT,
            &message(1),
            &delivery(),
            (&cluster, &lease),
            None,
        )
        .await;
    assert!(
        matches!(result, Err(Error::Cluster(ClusterError::Database(sqlx::Error::Database(e)))) if e.code().as_deref() == Some("40001"))
    );
    assert!(matches!(
        stale.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    let mut fresh = store.begin().await.unwrap();
    assert!(matches!(
        fresh
            .stage_received_exclusive(
                SOURCE,
                TENANT,
                &message(2),
                &delivery(),
                (&cluster, &lease),
                None
            )
            .await,
        Err(Error::Cluster(ClusterError::StaleLease))
    ));
    assert!(matches!(
        fresh.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn broker_and_local_share_first_custody_and_execute_once(pool: PgPool) {
    let (store, cluster, lease) = setup(&pool).await;
    sqlx::query("CREATE TABLE effects (value integer PRIMARY KEY, original bytea NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let coords = KafkaRecordCoordinates::try_new("orders1", 0, 7).unwrap();
    let later = KafkaRecordCoordinates::try_new("orders1", 0, 9).unwrap();
    let first = message(1);
    let second = message(2);
    let mut ids = Vec::new();
    for (envelope, initial) in [(&first, Some(&coords)), (&second, None)] {
        let mut id = None;
        for position in [initial, None, Some(&later)] {
            let mut scope = store.begin().await.unwrap();
            let job = scope
                .stage_received_exclusive(
                    SOURCE,
                    TENANT,
                    envelope,
                    &delivery(),
                    (&cluster, &lease),
                    position,
                )
                .await
                .unwrap();
            scope.commit(Utc::now()).await.unwrap();
            assert_eq!(*id.get_or_insert(job), job);
        }
        ids.push(id.unwrap());
    }
    let rows: Vec<(Option<String>, Option<i32>, Option<i64>)> = sqlx::query_as(
        "SELECT kafka_topic,kafka_partition,kafka_offset FROM raddle_jobs
         WHERE kind='exclusive-inbox' AND destination=$1 AND partition_key=$1
           AND tenant=$2 AND grouping_domain IS NULL ORDER BY sequence",
    )
    .bind(DEST)
    .bind(TENANT)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        rows,
        vec![
            (Some("orders1".into()), Some(0), Some(7)),
            (None, None, None)
        ]
    );

    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Work, _>(DEST, Codecs::default(), |work, scope| {
            Box::pin(async move {
                assert!(!scope.is_grouped_execution());
                assert_eq!(scope.tenant(), Some(TENANT));
                let original = scope.envelope().unwrap().unwrap();
                sqlx::query("INSERT INTO effects VALUES($1,$2)")
                    .bind(work.0)
                    .bind(original.to_vec().unwrap())
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    let mut rx = worker.into_exclusive_inbox(TENANT, DEST).unwrap();
    // A future predecessor blocks its already-due follower.
    sqlx::query("UPDATE raddle_jobs SET available_at=now()+interval '1 day' WHERE id=$1")
        .bind(ids[0])
        .execute(&pool)
        .await
        .unwrap();
    assert!(!rx.run_once().await.unwrap());
    sqlx::query("UPDATE raddle_jobs SET available_at=now() WHERE id=$1")
        .bind(ids[0])
        .execute(&pool)
        .await
        .unwrap();
    assert!(rx.run_once().await.unwrap());
    assert!(rx.run_once().await.unwrap());
    let mut scope = store.begin().await.unwrap();
    assert_eq!(
        scope
            .stage_received_exclusive(
                SOURCE,
                TENANT,
                &first,
                &delivery(),
                (&cluster, &lease),
                None
            )
            .await
            .unwrap(),
        ids[0]
    );
    scope.commit(Utc::now()).await.unwrap();
    assert!(!rx.run_once().await.unwrap());
    let effects: Vec<Vec<u8>> = sqlx::query_scalar("SELECT original FROM effects ORDER BY value")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [first.to_vec().unwrap(), second.to_vec().unwrap()]);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn invalid_or_stale_admission_and_conflicts_poison_the_whole_scope(pool: PgPool) {
    let (store, cluster, lease) = setup(&pool).await;
    let original = message(1);
    let mut scope = store.begin().await.unwrap();
    scope
        .stage_received_exclusive(
            SOURCE,
            TENANT,
            &original,
            &delivery(),
            (&cluster, &lease),
            None,
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let changed = original
        .clone()
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new("changed")),
            Some("native-key".into()),
        ))
        .unwrap();
    let mut changed_delivery = delivery();
    changed_delivery.expires_at = Some(Utc::now() + TimeDelta::hours(1));
    for (envelope, d) in [(&changed, delivery()), (&original, changed_delivery)] {
        let mut scope = store.begin().await.unwrap();
        scope
            .stage_received_exclusive(
                SOURCE,
                TENANT,
                &message(2),
                &delivery(),
                (&cluster, &lease),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(
            scope
                .stage_received_exclusive(SOURCE, TENANT, envelope, &d, (&cluster, &lease), None)
                .await,
            Err(Error::IdentityConflict)
        ));
        assert!(matches!(
            scope.commit(Utc::now()).await,
            Err(Error::RollbackOnly)
        ));
    }
    let mut scope = store.begin().await.unwrap();
    assert!(
        scope
            .stage_received(SOURCE, TENANT, &original, &[delivery()])
            .await
            .is_err()
    );
    assert!(matches!(
        scope.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    let mut wrong = delivery();
    wrong.destination = "global-orders2".into();
    wrong.partition_key = Some(wrong.destination.clone());
    for d in [wrong, delivery()] {
        if d.destination == DEST {
            cluster.release(&lease).await.unwrap();
        }
        let mut scope = store.begin().await.unwrap();
        assert!(matches!(
            scope
                .stage_received_exclusive(SOURCE, TENANT, &original, &d, (&cluster, &lease), None)
                .await,
            Err(Error::Cluster(ClusterError::StaleLease))
        ));
        assert!(matches!(
            scope.commit(Utc::now()).await,
            Err(Error::RollbackOnly)
        ));
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn cancellation_at_quota_and_explicit_rollback_leave_no_custody(pool: PgPool) {
    let (store, cluster, lease) = setup(&pool).await;
    let original = message(1);
    let mut scope = store.begin().await.unwrap();
    scope
        .stage_received_exclusive(
            SOURCE,
            TENANT,
            &original,
            &delivery(),
            (&cluster, &lease),
            None,
        )
        .await
        .unwrap();
    scope.rollback().await.unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO raddle_quotas(tenant) VALUES($1)")
        .bind(TENANT)
        .execute(&mut *blocker)
        .await
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    let attempt = tokio::time::timeout(
        Duration::from_millis(100),
        scope.stage_received_exclusive(
            SOURCE,
            TENANT,
            &original,
            &delivery(),
            (&cluster, &lease),
            None,
        ),
    )
    .await;
    blocker.rollback().await.unwrap();
    assert!(attempt.is_err());
    assert!(matches!(
        scope.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}
