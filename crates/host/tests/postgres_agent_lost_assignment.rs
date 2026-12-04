//! Repairs one deleted placement from independent authority.
#![allow(clippy::unwrap_used)]

use std::{borrow::Cow, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle_host::{
    Host, HostError, HostHandle, PostgresAgentHandle, PostgresAgentStopError, ServiceState,
};
use raddle_postgres::{
    Error, Scope,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, Lease},
};
use sqlx::PgPool;
use tokio::{
    sync::{Mutex, Notify, mpsc, oneshot},
    task::JoinHandle,
};
use uuid::Uuid;

const AUTHORITY_MIGRATION: i64 = 20261203230000;

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn lost_assignment_is_repaired_only_from_surviving_authority(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify(pool))
        .await
        .unwrap();
}

fn options(namespace: &str) -> ClusterOptions {
    ClusterOptions::new(
        namespace,
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new("cleanup", "worker").unwrap(),
            AgentSpec::new("scheduler", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(10),
    )
    .unwrap()
}

async fn qualify(pool: PgPool) {
    let migrations = sqlx::migrate!("../postgres/migrations");
    let mut prior = sqlx::migrate!("../postgres/migrations");
    prior.migrations = Cow::Owned(
        migrations
            .iter()
            .filter(|m| m.version < AUTHORITY_MIGRATION)
            .cloned()
            .collect(),
    );
    prior.run(&pool).await.unwrap();
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();

    let broken = Cluster::connect(pool.clone(), options("broken"))
        .await
        .unwrap();
    let historical_owner = broken
        .register("before-upgrade", &["worker"])
        .await
        .unwrap();
    let historical = broken
        .acquire(&historical_owner, "cleanup")
        .await
        .unwrap()
        .unwrap();
    delete_placement(&pool, "broken", "cleanup", Some(historical.owner())).await;

    let cluster = Cluster::connect(pool.clone(), options("agents"))
        .await
        .unwrap();
    let owner = cluster.register("follower", &["worker"]).await.unwrap();
    let leader = cluster.register("leader", &["worker"]).await.unwrap();
    let leadership = cluster.acquire_leadership(&leader).await.unwrap().unwrap();
    let lease = cluster.acquire(&owner, "cleanup").await.unwrap().unwrap();
    let gate = Arc::new(ExitGate::default());
    let mut local = RunningAgent::start(&pool, &cluster, &lease, Some(gate.clone())).await;
    assert!(local.write(1).await);
    let held = cluster.acquire(&owner, "scheduler").await.unwrap().unwrap();
    let old_scheduler = RunningAgent::start(&pool, &cluster, &held, None).await;
    assert!(old_scheduler.write(2).await);
    let before = assignment(&cluster, "cleanup").await;
    let checksums = migration_checksums(&pool).await;

    migrations.run(&pool).await.unwrap();
    assert_eq!(migration_checksums(&pool).await, checksums);
    assert!(matches!(
        prior.set_locking(false).run(&pool).await,
        Err(sqlx::migrate::MigrateError::VersionMissing(
            AUTHORITY_MIGRATION
        ))
    ));
    assert_eq!(assignment(&cluster, "cleanup").await, before);
    assert!(matches!(
        Cluster::connect(pool.clone(), options("broken")).await,
        Err(ClusterError::MissingAssignment(agent)) if agent == "cleanup"
    ));
    assert!(
        broken
            .repair_assignment(&historical)
            .await
            .unwrap()
            .is_none()
    );
    assert_legacy_seed_rejected(&pool, "broken").await;
    eprintln!(
        "populated upgrade preserved prior SQLx checksums and live placement; a pre-migration missing row stayed unrepairable"
    );

    // Historical writes are separate from the APIs performing repair.
    assert_eq!(legacy_seed(&pool, "agents").await.unwrap(), 0);
    sqlx::query(
        "UPDATE raddle_cluster_agents SET lease_until=lease_until+interval '5 seconds'
         WHERE namespace='agents' AND name='cleanup' AND owner=$1 AND epoch=$2",
    )
    .bind(lease.owner())
    .bind(lease.epoch())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE raddle_cluster_agents SET paused=true,owner=NULL,lease_until=NULL
         WHERE namespace='agents' AND name='scheduler'",
    )
    .execute(&pool)
    .await
    .unwrap();
    verify_legacy_enrollment(&pool).await;

    // Delete only placement in the disposable fixture, just as the pin does.
    delete_placement(&pool, "agents", "cleanup", Some(lease.owner())).await;
    delete_placement(&pool, "agents", "scheduler", None).await;
    cluster.heartbeat(&owner).await.unwrap();
    assert!(local.handle.is_running());
    assert_eq!(
        local.control.snapshot().services[0].state,
        ServiceState::Ready
    );
    assert!(!local.write(3).await);
    assert!(matches!(
        cluster.renew(&lease).await,
        Err(ClusterError::StaleLease)
    ));
    assert_legacy_seed_rejected(&pool, "agents").await;
    let peer = Cluster::connect(pool.clone(), options("agents"))
        .await
        .unwrap();
    assert!(matches!(
        peer.resume_agent(&leadership, "cleanup").await,
        Err(ClusterError::StaleLease)
    ));
    assert!(cluster.acquire(&owner, "cleanup").await.unwrap().is_none());
    assert!(peer.acquire(&leader, "cleanup").await.unwrap().is_none());
    eprintln!(
        "deleted placement left the eligible follower ready but unable to commit; legacy bootstrap could not reset the epoch"
    );

    let mut held_check = old_scheduler.handle.reconciler();
    for _ in 0..3 {
        assert!(!held_check.tick_lost_assignment().await.unwrap());
    }
    assert!(cluster.is_agent_paused("scheduler").await.unwrap());
    assert!(peer.acquire(&leader, "scheduler").await.unwrap().is_none());
    assert!(!old_scheduler.write(4).await);
    peer.resume_agent(&leadership, "scheduler").await.unwrap();
    let peer_lease = peer.acquire(&leader, "scheduler").await.unwrap().unwrap();
    assert_eq!(peer_lease.epoch(), held.epoch() + 1);
    let peer_task = RunningAgent::start(&pool, &peer, &peer_lease, None).await;
    let peer_row = assignment(&cluster, "scheduler").await;
    for _ in 0..3 {
        assert!(!held_check.tick_lost_assignment().await.unwrap());
    }
    assert_eq!(assignment(&cluster, "scheduler").await, peer_row);
    assert!(peer_task.write(5).await);
    eprintln!(
        "the hold survived loss of its placement; only explicit resume allowed a newer peer claim, which the old reconciler left alone"
    );
    old_scheduler.join().await;

    let mut check = local.handle.reconciler();
    for _ in 0..2 {
        assert!(!check.tick_lost_assignment().await.unwrap());
    }
    assert!(local.handle.is_running());
    assert!(check.tick_lost_assignment().await.unwrap());
    gate.requested.notified().await;
    assert!(local.handle.is_running());
    assert!(local.new_runs.try_recv().is_err());
    assert!(
        !cluster
            .assignments(256)
            .await
            .unwrap()
            .iter()
            .any(|row| row.agent == "cleanup")
    );
    gate.finish.notify_one();

    let fresh = local.new_runs.recv().await.unwrap();
    assert_eq!(fresh.owner(), owner.instance());
    assert_eq!(fresh.epoch(), lease.epoch() + 1);
    assert!(local.handle.is_running());
    assert!(local.write(6).await);
    assert!(!fenced_write(&pool, &cluster, &lease, 7).await);
    assert!(matches!(
        local
            .handle
            .pause(&leadership, Duration::from_secs(1))
            .await,
        Err(PostgresAgentStopError::Lease(ClusterError::StaleLease))
    ));
    let repaired = assignment(&cluster, "cleanup").await;
    assert_eq!(
        (repaired.0, repaired.1, repaired.3),
        (Some(fresh.owner()), fresh.epoch(), true)
    );
    for _ in 0..3 {
        assert!(!check.tick_lost_assignment().await.unwrap());
        assert!(!check.tick_missing().await.unwrap());
    }
    assert!(local.handle.is_running());
    assert!(local.new_runs.try_recv().is_err());
    assert_eq!(assignment(&cluster, "cleanup").await, repaired);
    assert_eq!(assignment(&cluster, "scheduler").await, peer_row);
    let effects: Vec<i32> = sqlx::query_scalar("SELECT value FROM business ORDER BY value")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [1, 2, 5, 6]);
    eprintln!(
        "third scheduled tick awaited old task exit; one epoch-{} replacement committed its first fenced action, epoch {} remained stale, and repeat ticks preserved both placements",
        fresh.epoch(),
        lease.epoch()
    );

    let current = local.handle.running_generation().unwrap();
    current
        .pause(&leadership, Duration::from_secs(2))
        .await
        .unwrap();
    local.join().await;
    peer_task.join().await;
    cluster.leave(&owner).await.unwrap();
    peer.leave(&leader).await.unwrap();
    broken.leave(&historical_owner).await.unwrap();
    eprintln!("all hosts joined and their members left");
}

async fn assignment(
    cluster: &Cluster,
    name: &str,
) -> (Option<Uuid>, i64, Option<DateTime<Utc>>, bool) {
    let row = cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == name)
        .unwrap();
    (row.owner, row.epoch, row.lease_until, row.live)
}

async fn migration_checksums(pool: &PgPool) -> Vec<(i64, Vec<u8>)> {
    sqlx::query_as(
        "SELECT version,checksum FROM _sqlx_migrations WHERE version<$1 ORDER BY version",
    )
    .bind(AUTHORITY_MIGRATION)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn delete_placement(pool: &PgPool, namespace: &str, agent: &str, owner: Option<Uuid>) {
    let result = sqlx::query(
        "DELETE FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2 AND owner IS NOT DISTINCT FROM $3",
    ).bind(namespace).bind(agent).bind(owner).execute(pool).await.unwrap();
    assert_eq!(result.rows_affected(), 1);
}

async fn legacy_seed(pool: &PgPool, namespace: &str) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        "INSERT INTO raddle_cluster_agents(namespace,name,required_role) VALUES($1,'cleanup','worker')
         ON CONFLICT DO NOTHING",
    ).bind(namespace).execute(pool).await?;
    Ok(result.rows_affected())
}

async fn assert_legacy_seed_rejected(pool: &PgPool, namespace: &str) {
    let error = legacy_seed(pool, namespace).await.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
}

async fn verify_legacy_enrollment(pool: &PgPool) {
    sqlx::query(
        "INSERT INTO raddle_cluster_namespaces SELECT 'legacy-new',configuration
         FROM raddle_cluster_namespaces WHERE namespace='agents'",
    )
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(legacy_seed(pool, "legacy-new").await.unwrap(), 1);
    sqlx::query(
        "INSERT INTO raddle_cluster_agents(namespace,name,required_role)
         VALUES('legacy-new','_leader','worker'),('legacy-new','scheduler','worker')",
    )
    .execute(pool)
    .await
    .unwrap();
    let joined = Cluster::connect(pool.clone(), options("legacy-new"))
        .await
        .unwrap();
    let member = joined.register("new-member", &["worker"]).await.unwrap();
    let legacy_epoch: i64 = sqlx::query_scalar(
        "UPDATE raddle_cluster_agents SET owner=$1,epoch=epoch+1,lease_until=clock_timestamp()+interval '1 minute'
         WHERE namespace='legacy-new' AND name='cleanup' AND owner IS NULL RETURNING epoch",
    ).bind(member.instance()).fetch_one(pool).await.unwrap();
    let durable_epoch: i64 = sqlx::query_scalar(
        "SELECT epoch FROM raddle_cluster_agent_authority WHERE namespace='legacy-new' AND name='cleanup'",
    ).fetch_one(pool).await.unwrap();
    assert_eq!(durable_epoch, legacy_epoch);
    assert!(joined.acquire(&member, "cleanup").await.unwrap().is_none());
    sqlx::query(
        "UPDATE raddle_cluster_agents SET owner=NULL,lease_until=NULL
         WHERE namespace='legacy-new' AND name='cleanup' AND owner=$1 AND epoch=$2",
    )
    .bind(member.instance())
    .bind(legacy_epoch)
    .execute(pool)
    .await
    .unwrap();
    let lease = joined.acquire(&member, "cleanup").await.unwrap().unwrap();
    assert_eq!((legacy_epoch, lease.epoch()), (1, 2));
    joined.leave(&member).await.unwrap();
    eprintln!(
        "historical insert, claim, renewal, release and pause SQL were exercised separately from scheduled repair"
    );
}

#[derive(Default)]
struct ExitGate {
    requested: Notify,
    finish: Notify,
}

struct RunningAgent {
    control: HostHandle,
    handle: PostgresAgentHandle,
    run: JoinHandle<Result<(), HostError>>,
    writes: mpsc::Sender<(i32, oneshot::Sender<bool>)>,
    new_runs: mpsc::UnboundedReceiver<Lease>,
}

impl RunningAgent {
    async fn start(
        pool: &PgPool,
        cluster: &Cluster,
        lease: &Lease,
        exit_gate: Option<Arc<ExitGate>>,
    ) -> Self {
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        let control = host.handle();
        let (started, mut new_runs) = mpsc::unbounded_channel();
        let (writes, requests) = mpsc::channel::<(i32, oneshot::Sender<bool>)>(1);
        let requests = Arc::new(Mutex::new(requests));
        let first_epoch = lease.epoch();
        let handle = host.postgres_reconciled_agent(cluster.clone(), lease.clone(), {
            let (pool, cluster) = (pool.clone(), cluster.clone());
            move |mut context, lease| {
                let (pool, cluster) = (pool.clone(), cluster.clone());
                let (requests, started, exit_gate) = (requests.clone(), started.clone(), exit_gate.clone());
                async move {
                    // A second concurrent task is a test failure, not buffered by the fixture.
                    let mut requests = requests.try_lock().unwrap();
                    context.set_ready(true);
                    started.send(lease.clone()).unwrap();
                    loop {
                        tokio::select! {
                            _ = context.cancelled() => break,
                            request = requests.recv() => {
                                let Some((value, result)) = request else { break };
                                result.send(fenced_write(&pool, &cluster, &lease, value).await).unwrap();
                            }
                        }
                    }
                    if let Some(gate) = exit_gate.filter(|_| lease.epoch() == first_epoch) {
                        gate.requested.notify_one();
                        gate.finish.notified().await;
                    }
                    Ok(())
                }
            }
        }).unwrap();
        let run = tokio::spawn(host.run());
        assert_eq!(new_runs.recv().await.unwrap().epoch(), first_epoch);
        Self {
            control,
            handle,
            run,
            writes,
            new_runs,
        }
    }

    async fn write(&self, value: i32) -> bool {
        let (send, result) = oneshot::channel();
        self.writes.send((value, send)).await.unwrap();
        result.await.unwrap()
    }

    async fn join(self) {
        self.control.shutdown();
        self.run.await.unwrap().unwrap();
        assert!(!self.handle.is_running());
    }
}

async fn fenced_write(pool: &PgPool, cluster: &Cluster, lease: &Lease, value: i32) -> bool {
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    let fence = scope.enforce_agent(cluster, lease).await;
    sqlx::query("INSERT INTO business VALUES ($1)")
        .bind(value)
        .execute(scope.connection())
        .await
        .unwrap();
    let result = scope.commit(Utc::now()).await;
    match fence {
        Ok(()) => {
            result.unwrap();
            true
        }
        Err(ClusterError::StaleLease) => {
            assert!(matches!(result, Err(Error::RollbackOnly)));
            false
        }
        Err(other) => panic!("unexpected fence error: {other}"),
    }
}
