use super::*;

use raddle_postgres::cluster::Lease;
use sqlx::PgConnection;

const NAMESPACE: &str = "orders-cluster";
const AGENT: &str = "listener.pg-inbox.orders";
const CONTENDER: &str = "exclusive-shutdown-contender";

#[derive(Debug, sqlx::FromRow)]
struct AssignmentSample {
    sampled_at: DateTime<Utc>,
    owner: Option<Uuid>,
    epoch: i64,
    lease_until: Option<DateTime<Utc>>,
    member_until: Option<DateTime<Utc>>,
}

async fn sample(pool: &PgPool, label: &str) -> AssignmentSample {
    let sample = sqlx::query_as(
        "SELECT clock_timestamp() AS sampled_at, a.owner, a.epoch, a.lease_until,
                m.expires_at AS member_until
         FROM raddle_cluster_agents a LEFT JOIN raddle_cluster_members m
           ON a.namespace=m.namespace AND a.owner=m.instance
         WHERE a.namespace=$1 AND a.name=$2",
    )
    .bind(NAMESPACE)
    .bind(AGENT)
    .fetch_one(pool)
    .await
    .unwrap();
    eprintln!("{label}: {sample:?}");
    sample
}

impl AssignmentSample {
    fn assert_live(&self, owner: Uuid, epoch: i64) {
        assert_eq!((self.owner, self.epoch), (Some(owner), epoch));
        assert!(self.lease_until.unwrap() > self.sampled_at);
        assert!(self.member_until.unwrap() > self.sampled_at);
    }

    fn assert_expired_with_live_member(&self, owner: Uuid, epoch: i64) {
        assert_eq!((self.owner, self.epoch), (Some(owner), epoch));
        assert!(self.lease_until.unwrap() <= self.sampled_at);
        assert!(self.member_until.unwrap() > self.sampled_at);
    }
}

pub(super) async fn expire_assignment(connection: &mut PgConnection) {
    // Force DB-clock expiry at the in-flight fence, without waiting out its TTL.
    let changed = sqlx::query(
        "UPDATE raddle_cluster_agents SET lease_until=clock_timestamp()-interval '1 second'
         WHERE namespace=$1 AND name=$2 AND owner IS NOT NULL",
    )
    .bind(NAMESPACE)
    .bind(AGENT)
    .execute(connection)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
}

async fn contender_pool(pool: &PgPool) -> PgPool {
    PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .application_name(CONTENDER),
        )
        .await
        .unwrap()
}

async fn wait_for_contender_at_fence(pool: &PgPool) {
    time::timeout(WAIT, async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                 WHERE datname=current_database() AND application_name=$1
                   AND cardinality(pg_blocking_pids(pid))>0)",
            )
            .bind(CONTENDER)
            .fetch_one(pool)
            .await
            .unwrap();
            if blocked {
                break;
            }
            time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
}

async fn join_stopped(task: JoinHandle<Result<(), HostError>>) {
    time::timeout(WAIT, task).await.unwrap().unwrap().unwrap();
}

async fn take_over_with_fresh_host(
    pool: &PgPool,
    options: &ClusterOptions,
    sibling: Option<Lease>,
    previous_epoch: i64,
    pending_job: Uuid,
    attempts: u32,
) {
    let (cluster, node, handle, task) = start(pool, options, "fresh", None).await;
    if let Some(sibling) = sibling {
        let initial = heartbeat(&cluster, &node).await;
        time::timeout(WAIT, async {
            while heartbeat(&cluster, &node).await <= initial {
                time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        assert!(!handle.snapshot().ready);
        sample(pool, "fresh Host waits behind sibling")
            .await
            .assert_live(sibling.owner(), sibling.epoch());
        cluster.release(&sibling).await.unwrap();
    }
    wait_ready(&handle).await;
    sample(pool, "fresh Host acquired")
        .await
        .assert_live(node.instance(), previous_epoch + 1);
    let job = wait_status(&Store::new(pool.clone()), pending_job, JobStatus::Completed).await;
    assert_eq!(job.attempts, attempts);
    handle.shutdown();
    join_stopped(task).await;
}

async fn drain_and_release(pool: PgPool, expire: bool, takeover: bool) {
    let options = setup(&pool).await;
    let gate = Arc::new(Gate {
        expire_assignment: expire,
        ..Gate::default()
    });
    let (cluster, owner, handle, task) =
        start(&pool, &options, "draining", Some(gate.clone())).await;
    wait_ready(&handle).await;
    let contender = if takeover {
        let peer = Cluster::connect(contender_pool(&pool).await, options.clone())
            .await
            .unwrap();
        let sibling = peer.register("sibling", &["receiver"]).await.unwrap();
        Some((peer, sibling))
    } else {
        None
    };

    let store = Store::new(pool.clone());
    let (in_flight, _) = stage(&store, DeliveryKind::ExclusiveInbox, 10).await;
    time::timeout(WAIT, gate.entered.notified()).await.unwrap();
    let (pending, _) = stage(&store, DeliveryKind::ExclusiveInbox, 20).await;
    let before = sample(&pool, "in-flight assignment").await;
    before.assert_live(owner.instance(), 1);
    handle.shutdown();

    let acquiring = if let Some((peer, sibling)) = contender {
        let acquiring = tokio::spawn(async move { peer.acquire(&sibling, AGENT).await });
        wait_for_contender_at_fence(&pool).await;
        Some(acquiring)
    } else {
        None
    };
    gate.finish.notify_one();
    let sibling = if let Some(acquiring) = acquiring {
        Some(
            time::timeout(WAIT, acquiring)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .unwrap(),
        )
    } else {
        None
    };
    join_stopped(task).await;
    wait_completed(&store, in_flight).await;
    let after = sample(&pool, "after joined stop").await;
    if let Some(sibling) = &sibling {
        assert_eq!(sibling.epoch(), before.epoch + 1);
        after.assert_live(sibling.owner(), sibling.epoch());
    } else if expire {
        after.assert_expired_with_live_member(owner.instance(), before.epoch);
    } else {
        assert_eq!(
            (after.owner, after.epoch, after.lease_until),
            (None, 1, None)
        );
    }
    assert_eq!(
        store
            .inspect(TENANT, pending)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Ready
    );
    take_over_with_fresh_host(&pool, &options, sibling, after.epoch, pending, 1).await;
    let effects: Vec<(i32, String)> =
        sqlx::query_as("SELECT value, host FROM handled_orders ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [(10, "draining".into()), (20, "fresh".into())]);
    assert!(
        cluster
            .members(8)
            .await
            .unwrap()
            .iter()
            .any(|member| member.instance == owner.instance())
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn joined_stop_releases_live_assignment_after_in_flight_commit(pool: PgPool) {
    drain_and_release(pool, false, false).await;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn joined_stop_leaves_only_inert_expired_assignment_metadata(pool: PgPool) {
    drain_and_release(pool, true, false).await;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn joined_stop_does_not_release_newer_sibling_assignment(pool: PgPool) {
    drain_and_release(pool, true, true).await;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn joined_stop_after_expiry_prevents_stale_rejection_settlement(pool: PgPool) {
    let options = setup(&pool).await;
    let gate = Arc::new(Gate {
        reject: true,
        ..Gate::default()
    });
    let (_, owner, handle, task) = start(&pool, &options, "stale", Some(gate.clone())).await;
    wait_ready(&handle).await;
    let store = Store::new(pool.clone());
    let (job, original) = stage(&store, DeliveryKind::ExclusiveInbox, 10).await;
    time::timeout(WAIT, gate.entered.notified()).await.unwrap();
    let before = sample(&pool, "in-flight rejection assignment").await;
    before.assert_live(owner.instance(), 1);
    let active = store.inspect(TENANT, job).await.unwrap().unwrap();
    assert_eq!((active.status, active.attempts), (JobStatus::Active, 1));
    handle.shutdown();

    // Queue expiry behind the handler's row lock but ahead of the settlement
    // fence. The handler's own rollback must not undo the fixture's expiry.
    let contender = contender_pool(&pool).await;
    let expiring = tokio::spawn(async move {
        expire_assignment(&mut contender.acquire().await.unwrap()).await;
        contender.close().await;
    });
    wait_for_contender_at_fence(&pool).await;
    gate.finish.notify_one();
    time::timeout(WAIT, expiring).await.unwrap().unwrap();
    join_stopped(task).await;
    let after = sample(&pool, "after joined stale rejection").await;
    after.assert_expired_with_live_member(owner.instance(), before.epoch);

    let stranded = store.inspect(TENANT, job).await.unwrap().unwrap();
    assert_eq!((stranded.status, stranded.attempts), (JobStatus::Active, 1));
    assert_eq!(
        (stranded.message_id, stranded.last_error),
        (original.id(), None)
    );
    let effects: i64 = sqlx::query_scalar("SELECT count(*) FROM handled_orders")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(effects, 0);

    // The job claim deadline is independent of the assignment deadline.
    let changed = sqlx::query(
        "UPDATE raddle_jobs SET lease_until=clock_timestamp()-interval '1 second'
         WHERE id=$1 AND status='active' AND generation=1",
    )
    .bind(job)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    take_over_with_fresh_host(&pool, &options, None, after.epoch, job, 2).await;
    let effect: (String, Uuid, Vec<u8>) =
        sqlx::query_as("SELECT host,message_id,envelope FROM handled_orders WHERE value=10")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        effect,
        ("fresh".into(), original.id(), original.to_vec().unwrap())
    );
}
