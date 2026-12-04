//! A running task does not recover authority if the epoch-bearing row is deleted.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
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

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn lost_assignment_fails_closed_and_retained_epoch_allows_replacement(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify(pool))
        .await
        .unwrap();
}

async fn qualify(pool: PgPool) {
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let options = ClusterOptions::new(
        "agents",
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
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let owner = cluster.register("follower", &["worker"]).await.unwrap();
    let peer = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let leader = peer.register("leader", &["worker"]).await.unwrap();
    let leadership = peer.acquire_leadership(&leader).await.unwrap().unwrap();

    // Exercise ordinary replacement with an intact epoch, separately from row loss.
    let first = cluster.acquire(&owner, "scheduler").await.unwrap().unwrap();
    let running = RunningAgent::start(&pool, &cluster, &first).await;
    assert!(running.write(1).await);
    cluster.release(&first).await.unwrap();
    let tombstone = cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == "scheduler")
        .unwrap();
    assert_eq!(tombstone.epoch, first.epoch());
    assert!(tombstone.owner.is_none() && tombstone.lease_until.is_none() && !tombstone.live);
    assert!(running.handle.is_running());
    assert!(!running.write(2).await);
    let old_handle = running.handle.clone();
    running.join().await;

    let fresh = cluster.acquire(&owner, "scheduler").await.unwrap().unwrap();
    assert_eq!(fresh.epoch(), first.epoch() + 1);
    let replacement = RunningAgent::start(&pool, &cluster, &fresh).await;
    assert!(!fenced_write(&pool, &cluster, &first, 3).await);
    assert!(replacement.write(4).await);
    assert!(matches!(
        old_handle.pause(&leadership, Duration::from_secs(1)).await,
        Err(PostgresAgentStopError::Lease(ClusterError::StaleLease))
    ));
    let healthy = cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == "scheduler")
        .unwrap();
    assert_eq!(healthy.owner, Some(owner.instance()));
    assert_eq!(healthy.epoch, fresh.epoch());
    assert!(healthy.live && replacement.handle.is_running());
    eprintln!(
        "retained row: release revoked epoch {}; after joined exit ordinary acquire issued epoch {} to the same eligible node, one replacement committed and the old lease stayed stale",
        first.epoch(),
        fresh.epoch()
    );

    let lease = cluster.acquire(&owner, "cleanup").await.unwrap().unwrap();
    let damaged = RunningAgent::start(&pool, &cluster, &lease).await;
    assert!(damaged.write(5).await);

    // Mirror the pinned test's owner-scoped removal. This is the only
    // direct mutation of cluster state, and runs on a disposable database.
    let removed = sqlx::query(
        "DELETE FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2 AND owner=$3",
    )
    .bind("agents")
    .bind(lease.agent())
    .bind(owner.instance())
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(removed.rows_affected(), 1);
    cluster.heartbeat(&owner).await.unwrap();
    assert!(damaged.handle.is_running());
    assert_eq!(
        damaged.control.snapshot().services[0].state,
        ServiceState::Ready
    );
    assert!(!damaged.write(6).await);
    assert!(matches!(
        cluster.renew(&lease).await,
        Err(ClusterError::StaleLease)
    ));
    eprintln!(
        "removed cleanup's row only: the follower heartbeated and its task was still running and ready, but its actual scoped write was rejected and rolled back"
    );

    let mut check = damaged.handle.reconciler();
    for _ in 0..4 {
        assert!(!check.tick(Duration::from_secs(1)).await.unwrap());
        assert!(!check.tick_missing().await.unwrap());
    }
    assert!(cluster.acquire(&owner, "cleanup").await.unwrap().is_none());
    assert!(peer.acquire(&leader, "cleanup").await.unwrap().is_none());
    assert!(matches!(
        Cluster::connect(pool.clone(), options).await,
        Err(ClusterError::MissingAssignment(agent)) if agent == "cleanup"
    ));
    cluster.heartbeat(&owner).await.unwrap();
    let rows = cluster.assignments(256).await.unwrap();
    assert!(!rows.iter().any(|row| row.agent == "cleanup"));
    let unaffected = rows.iter().find(|row| row.agent == "scheduler").unwrap();
    assert_eq!(
        (
            unaffected.owner,
            unaffected.epoch,
            unaffected.lease_until,
            unaffected.live
        ),
        (healthy.owner, healthy.epoch, healthy.lease_until, true)
    );
    assert!(damaged.handle.is_running());
    assert!(replacement.write(7).await);
    assert!(fenced_write(&pool, &peer, &leadership, 8).await);
    let effects: Vec<i32> = sqlx::query_scalar("SELECT value FROM business ORDER BY value")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [1, 4, 5, 7, 8]);
    eprintln!(
        "reconciliation, acquisition and reconnect left the lost row absent; the registered sibling and peer leader could still commit"
    );

    damaged.join().await;
    replacement.join().await;
    cluster.leave(&owner).await.unwrap();
    peer.leave(&leader).await.unwrap();
    eprintln!("all host registrations joined and both members left");
}

struct RunningAgent {
    control: HostHandle,
    handle: PostgresAgentHandle,
    run: JoinHandle<Result<(), HostError>>,
    writes: mpsc::Sender<(i32, oneshot::Sender<bool>)>,
}

impl RunningAgent {
    async fn start(pool: &PgPool, cluster: &Cluster, lease: &Lease) -> Self {
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        let control = host.handle();
        let started = Arc::new(Notify::new());
        let (writes, requests) = mpsc::channel::<(i32, oneshot::Sender<bool>)>(1);
        let requests = Arc::new(Mutex::new(requests));
        let handle = host
            .postgres_reconciled_agent(cluster.clone(), lease.clone(), {
                let (pool, cluster, started) = (pool.clone(), cluster.clone(), started.clone());
                move |mut context, lease| {
                    let (pool, cluster) = (pool.clone(), cluster.clone());
                    let (requests, started) = (requests.clone(), started.clone());
                    async move {
                        let mut requests = requests.lock().await;
                        context.set_ready(true);
                        started.notify_one();
                        loop {
                            tokio::select! {
                                _ = context.cancelled() => break,
                                request = requests.recv() => {
                                    let Some((value, result)) = request else { break };
                                    result.send(fenced_write(&pool, &cluster, &lease, value).await).unwrap();
                                }
                            }
                        }
                        Ok(())
                    }
                }
            })
            .unwrap();
        let run = tokio::spawn(host.run());
        started.notified().await;
        Self {
            control,
            handle,
            run,
            writes,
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
    // Even if application SQL is attempted after a fence rejection, the scope cannot commit.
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
