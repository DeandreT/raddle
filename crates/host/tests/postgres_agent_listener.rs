//! The ordinary START/placement path with a real session-scoped provider fence.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use raddle_host::{
    Host, HostError, PostgresAgentListener, PostgresAgentPlacement, PostgresAgentStart,
    PostgresAgentStopError, ServiceFailure, ServiceState,
};
use raddle_postgres::{
    Scope, Store,
    cluster::{AgentSpec, Cluster, ClusterOptions, Lease, Node},
};
use sqlx::{Connection, PgConnection, PgPool};
use tokio::{
    sync::{Notify, mpsc, watch},
    time::timeout,
};

const NAMESPACE: &str = "listener-placement";
const SHARD: &str = "native-shard-1";
const LOCK: i64 = 961601;
const WAIT: Duration = Duration::from_secs(20);

#[cfg(unix)]
#[path = "postgres_agent_listener/directed.rs"]
mod directed;

#[derive(Default)]
struct Drain {
    attaching: Notify,
    attach: Notify,
    admitted: Notify,
    stopping: Notify,
    settle: Notify,
    closing: Notify,
    close: Notify,
    withdrawal_failure: Option<ServiceFailure>,
}

struct Listener {
    connection: PgConnection,
    cluster: Cluster,
    lease: Lease,
    enabled: mpsc::UnboundedSender<Lease>,
    drain: Option<Arc<Drain>>,
}

impl PostgresAgentListener for Listener {
    async fn run(&mut self, mut stopping: watch::Receiver<bool>) -> Result<(), ServiceFailure> {
        if *stopping.borrow() {
            return Ok(());
        }
        self.enabled.send(self.lease.clone()).unwrap();
        if let Some(drain) = &self.drain {
            drain.admitted.notify_one();
        }
        stopping.wait_for(|stop| *stop).await.unwrap();
        if let Some(drain) = &self.drain {
            drain.stopping.notify_one();
            drain.settle.notified().await;
            let mut scope = Scope::enroll(self.connection.begin().await.unwrap());
            scope
                .enforce_agent(&self.cluster, &self.lease)
                .await
                .unwrap();
            sqlx::query("INSERT INTO effects VALUES ($1)")
                .bind(self.lease.epoch())
                .execute(scope.connection())
                .await
                .unwrap();
            scope.commit(chrono::Utc::now()).await.unwrap();
        }
        Ok(())
    }

    async fn withdraw(mut self) -> Result<(), ServiceFailure> {
        if let Some(drain) = &self.drain {
            drain.closing.notify_one();
            drain.close.notified().await;
        }
        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(LOCK)
            .fetch_one(&mut self.connection)
            .await
            .unwrap();
        assert!(unlocked);
        self.connection.close().await.unwrap();
        // An unconfirmed withdrawal cannot transfer, even if a later attach
        // independently obtains the released session fence.
        self.drain
            .and_then(|drain| drain.withdrawal_failure)
            .map_or(Ok(()), Err)
    }
}

fn register(
    host: &mut Host,
    pool: &PgPool,
    cluster: &Cluster,
    node: &Node,
    enabled: &mpsc::UnboundedSender<Lease>,
    drain: Option<Arc<Drain>>,
) -> PostgresAgentStart {
    let (pool, authority, enabled) = (pool.clone(), cluster.clone(), enabled.clone());
    host.postgres_startable_listener(cluster.clone(), node.clone(), SHARD, move |lease, _| {
        let (pool, cluster, enabled, drain) = (
            pool.clone(),
            authority.clone(),
            enabled.clone(),
            drain.clone(),
        );
        async move {
            if let Some(drain) = &drain {
                drain.attaching.notify_one();
                drain.attach.notified().await;
            }
            // A connection returned to the pool with the lock held could
            // not confirm withdrawal.
            let mut connection = PgConnection::connect_with(pool.connect_options().as_ref())
                .await
                .unwrap();
            let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
                .bind(LOCK)
                .fetch_one(&mut connection)
                .await
                .unwrap();
            if !locked {
                return Err(ServiceFailure::Permanent);
            }
            Ok(Listener {
                connection,
                cluster,
                lease,
                enabled,
                drain,
            })
        }
    })
    .unwrap()
}

async fn cluster(pool: &PgPool) -> (Cluster, Node, Node) {
    Store::new(pool.clone()).migrate().await.unwrap();
    let options = ClusterOptions::new(
        NAMESPACE,
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new(SHARD, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let first = cluster
        .register("first", &["leader", "worker"])
        .await
        .unwrap();
    let second = cluster.register("second", &["worker"]).await.unwrap();
    (cluster, first, second)
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn start_enables_intake_only_after_attachment_and_transfer_joins_withdrawal(pool: PgPool) {
    qualify_joined_placement(pool, None).await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn failed_withdrawal_refuses_joined_transfer_but_allows_fenced_recovery(pool: PgPool) {
    qualify_joined_placement(pool, Some(ServiceFailure::Transient)).await;
}

async fn qualify_joined_placement(pool: PgPool, withdrawal_failure: Option<ServiceFailure>) {
    timeout(WAIT + WAIT, async {
        let (cluster, first, second) = cluster(&pool).await;
        sqlx::query("CREATE TABLE effects(epoch bigint PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        let mut source = Host::new(WAIT).unwrap();
        let mut target = Host::new(WAIT).unwrap();
        let drain = Arc::new(Drain {
            withdrawal_failure,
            ..Drain::default()
        });
        let (enabled, mut intake) = mpsc::unbounded_channel();
        let source_route = register(
            &mut source,
            &pool,
            &cluster,
            &first,
            &enabled,
            Some(drain.clone()),
        );
        let target_route = register(&mut target, &pool, &cluster, &second, &enabled, None);
        let (source_view, target_view) = (source.handle(), target.handle());
        let (source_task, target_task) = (tokio::spawn(source.run()), tokio::spawn(target.run()));

        let overloaded = Arc::new(AtomicBool::new(false));
        let mut placement = PostgresAgentPlacement::new(
            cluster.clone(),
            first.clone(),
            vec![source_route, target_route],
        );
        placement
            .monitor_capacity(1, 2, {
                let overloaded = overloaded.clone();
                let owner = first.instance();
                move |node| match (node.instance() == owner, overloaded.load(Ordering::Relaxed)) {
                    (true, false) | (false, true) => Some(0),
                    (true, true) => Some(2),
                    (false, false) => None,
                }
            })
            .unwrap();
        placement.shed_overloaded(1, WAIT).unwrap();
        assert_eq!(placement.tick().await.unwrap().queued, 1);
        drain.attaching.notified().await;
        assert_eq!(
            source_view.snapshot().services[0].state,
            ServiceState::Starting
        );
        assert!(intake.try_recv().is_err());
        drain.attach.notify_one();
        drain.admitted.notified().await;
        let original = intake.recv().await.unwrap();
        assert_eq!((original.owner(), original.epoch()), (first.instance(), 1));
        assert!(source_view.snapshot().ready);

        overloaded.store(true, Ordering::Relaxed);
        let (pass, ()) = tokio::join!(placement.tick(), async {
            drain.stopping.notified().await;
            assert!(!source_view.snapshot().ready);
            assert!(!target_view.snapshot().ready);
            assert!(intake.try_recv().is_err());
            drain.settle.notify_one();
            drain.closing.notified().await;
            let effects: Vec<i64> = sqlx::query_scalar("SELECT epoch FROM effects")
                .fetch_all(&pool)
                .await
                .unwrap();
            assert_eq!(effects, [original.epoch()]);
            assert!(!target_view.snapshot().ready);
            assert!(intake.try_recv().is_err());
            drain.close.notify_one();
        });
        let pass = pass.unwrap();
        let source_exit = source_task.await.unwrap();
        if let Some(failure) = withdrawal_failure {
            assert_eq!((pass.relocated, pass.queued, pass.shed), (0, 0, 0));
            assert!(matches!(
                pass.relocation_unconfirmed.as_slice(),
                [(agent, PostgresAgentStopError::TaskFailed(observed))]
                    if agent == SHARD && *observed == failure
            ));
            assert!(matches!(
                source_exit,
                Err(HostError::ServiceFailed { failure: observed, .. }) if observed == failure
            ));
            assert_eq!(
                source_view.snapshot().services[0].state,
                ServiceState::Failed
            );
            assert!(!target_view.snapshot().ready);
            assert!(intake.try_recv().is_err());
            let assignment = cluster
                .assignments(16)
                .await
                .unwrap()
                .into_iter()
                .find(|row| row.agent == SHARD)
                .unwrap();
            assert_eq!(
                (assignment.owner, assignment.epoch, assignment.live),
                (Some(original.owner()), original.epoch(), true)
            );

            // This vacancy is separate from the failed cooperative transfer.
            // The successor still has to obtain the real session fence.
            expire_assignment(&pool, &original).await;
            let recovery = placement.tick().await.unwrap();
            assert_eq!(
                (recovery.relocated, recovery.queued, recovery.shed),
                (0, 1, 0)
            );
            assert!(recovery.relocation_unconfirmed.is_empty());
        } else {
            source_exit.unwrap();
            assert_eq!((pass.relocated, pass.queued), (1, 1));
            assert!(pass.relocation_unconfirmed.is_empty());
            assert_eq!(
                source_view.snapshot().services[0].state,
                ServiceState::Stopped
            );
        }
        let resumed = intake.recv().await.unwrap();
        assert_eq!(
            (resumed.owner(), resumed.epoch()),
            (second.instance(), original.epoch() + 1)
        );
        assert!(target_view.snapshot().ready);
        target_view.shutdown();
        target_task.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

async fn expire_assignment(pool: &PgPool, lease: &Lease) {
    let expired = sqlx::query(
        "UPDATE raddle_cluster_agents SET lease_until=clock_timestamp()
         WHERE namespace=$1 AND name=$2 AND owner=$3 AND epoch=$4",
    )
    .bind(lease.namespace())
    .bind(lease.agent())
    .bind(lease.owner())
    .bind(lease.epoch())
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(expired.rows_affected(), 1);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn sql_expiry_cannot_enable_a_second_listener_with_an_unwithdrawn_session(pool: PgPool) {
    timeout(WAIT + WAIT, async {
        let (cluster, first, second) = cluster(&pool).await;
        let leader = cluster.acquire_leadership(&first).await.unwrap().unwrap();
        let (mut source, mut target) = (Host::new(WAIT).unwrap(), Host::new(WAIT).unwrap());
        let (enabled, mut intake) = mpsc::unbounded_channel();
        let original = register(&mut source, &pool, &cluster, &first, &enabled, None);
        let replacement = register(&mut target, &pool, &cluster, &second, &enabled, None);
        let (source_view, target_view) = (source.handle(), target.handle());
        let (source_task, target_task) = (tokio::spawn(source.run()), tokio::spawn(target.run()));
        assert!(original.request(&leader).await.unwrap());
        let lease = intake.recv().await.unwrap();

        // Expire placement while the original provider session still holds
        // its fence. This is not proof that the original process has died.
        expire_assignment(&pool, &lease).await;
        assert!(replacement.request(&leader).await.unwrap());
        assert!(matches!(
            target_task.await.unwrap(),
            Err(HostError::ServiceFailed {
                failure: ServiceFailure::Permanent,
                ..
            })
        ));
        let assignment = cluster
            .assignments(16)
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.agent == SHARD)
            .unwrap();
        assert_eq!(
            (assignment.owner, assignment.epoch),
            (Some(second.instance()), lease.epoch() + 1)
        );
        assert!(!target_view.snapshot().ready);
        assert!(intake.try_recv().is_err());
        assert!(!source_task.is_finished());
        source_view.shutdown();
        source_task.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}
