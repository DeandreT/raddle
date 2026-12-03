//! Opt-in test of configured local reconciliation after a normal lease handoff.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle_host::{Host, PostgresAgentHandle};
use raddle_postgres::{
    Scope,
    cluster::{AgentSpec, Assignment, Cluster, ClusterError, ClusterOptions, Lease},
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::Notify;

#[derive(Default)]
struct Probe {
    starts: AtomicUsize,
    started: Notify,
    stopping: Notify,
    work: Notify,
    committed: Notify,
}

fn register_probe(
    host: &mut Host,
    pool: PgPool,
    cluster: Cluster,
    lease: Lease,
    value: i32,
    exit_gate: Option<Arc<Notify>>,
) -> (PostgresAgentHandle, Arc<Probe>) {
    let probe = Arc::new(Probe::default());
    let registration = host
        .postgres_agent(cluster.clone(), lease, {
            let probe = probe.clone();
            move |mut context, lease| {
                let (pool, cluster) = (pool.clone(), cluster.clone());
                let (probe, exit_gate) = (probe.clone(), exit_gate.clone());
                async move {
                    probe.starts.fetch_add(1, Ordering::SeqCst);
                    context.set_ready(true);
                    probe.started.notify_one();
                    loop {
                        tokio::select! {
                            biased;
                            _ = context.cancelled() => {
                                probe.stopping.notify_one();
                                if let Some(gate) = exit_gate {
                                    gate.notified().await;
                                }
                                return Ok(());
                            }
                            _ = probe.work.notified() => {
                                let mut scope = Scope::enroll(pool.begin().await.unwrap());
                                scope.enforce_agent(&cluster, &lease).await.unwrap();
                                sqlx::query("INSERT INTO business VALUES ($1)")
                                    .bind(value)
                                    .execute(scope.connection())
                                    .await
                                    .unwrap();
                                scope.commit(Utc::now()).await.unwrap();
                                probe.committed.notify_one();
                            }
                        }
                    }
                }
            }
        })
        .unwrap();
    (registration, probe)
}

async fn assignment(cluster: &Cluster, name: &str) -> Assignment {
    cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == name)
        .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn follower_reconciliation_stops_only_the_surplus_registered_copy(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify(pool))
        .await
        .unwrap();
}

async fn qualify(pool: PgPool) {
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let peer_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with((*pool.connect_options()).clone())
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
    let peer = Cluster::connect(peer_pool.clone(), options).await.unwrap();
    let old = cluster.register("follower", &["worker"]).await.unwrap();
    let new = peer.register("leader", &["worker"]).await.unwrap();
    let leadership = peer.acquire_leadership(&new).await.unwrap().unwrap();
    let old_lease = cluster.acquire(&old, "cleanup").await.unwrap().unwrap();
    let sibling_lease = cluster.acquire(&old, "scheduler").await.unwrap().unwrap();

    let mut first_host = Host::new(Duration::from_secs(5)).unwrap();
    let first_control = first_host.handle();
    let exit_gate = Arc::new(Notify::new());
    let (surplus, first) = register_probe(
        &mut first_host,
        pool.clone(),
        cluster.clone(),
        old_lease.clone(),
        1,
        Some(exit_gate.clone()),
    );
    let (sibling, second) = register_probe(
        &mut first_host,
        pool.clone(),
        cluster.clone(),
        sibling_lease.clone(),
        2,
        None,
    );
    let mut reconcile = surplus.reconciler();
    let mut reconcile_sibling = sibling.reconciler();
    assert!(!surplus.is_running());
    let first_run = tokio::spawn(first_host.run());
    first.started.notified().await;
    second.started.notified().await;
    let confirmation = Duration::from_secs(15);
    assert!(surplus.is_running() && sibling.is_running());
    assert!(!reconcile.tick(confirmation).await.unwrap());

    // Create the discrepancy through supported ownership operations: the
    // release changes the assignment, but does not stop the live factory.
    cluster.release(&old_lease).await.unwrap();
    let fresh = peer.acquire(&new, "cleanup").await.unwrap().unwrap();
    assert_eq!(fresh.epoch(), old_lease.epoch() + 1);
    let mut second_host = Host::new(Duration::from_secs(5)).unwrap();
    let second_control = second_host.handle();
    let (owner, third) = register_probe(
        &mut second_host,
        peer_pool.clone(),
        peer.clone(),
        fresh.clone(),
        3,
        None,
    );
    let mut reconcile_owner = owner.reconciler();
    let second_run = tokio::spawn(second_host.run());
    third.started.notified().await;
    let post_start = assignment(&cluster, "cleanup").await;
    assert_eq!(post_start.owner, Some(new.instance()));
    assert!(post_start.live && surplus.is_running() && owner.is_running());
    let mut stale = Scope::enroll(pool.begin().await.unwrap());
    assert!(matches!(
        stale.enforce_agent(&cluster, &old_lease).await,
        Err(ClusterError::StaleLease)
    ));
    stale.rollback().await.unwrap();
    eprintln!(
        "cleanup had two running registrations; only peer {} at epoch {} held the database fence",
        new.instance(),
        fresh.epoch()
    );

    for _ in 0..2 {
        assert!(!reconcile.tick(confirmation).await.unwrap());
        assert!(!reconcile_owner.tick(confirmation).await.unwrap());
        assert!(surplus.is_running() && owner.is_running());
    }
    {
        let tick = reconcile.tick(confirmation);
        tokio::pin!(tick);
        tokio::select! {
            result = &mut tick => panic!("reconciliation finished before the local stop: {result:?}"),
            _ = first.stopping.notified() => {}
        }
        assert!(surplus.is_running() && owner.is_running());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut tick)
                .await
                .is_err()
        );
        second.work.notify_one();
        second.committed.notified().await;
        third.work.notify_one();
        third.committed.notified().await;
        exit_gate.notify_one();
        assert!(tick.await.unwrap());
    }
    assert!(!surplus.is_running());
    assert!(owner.is_running() && sibling.is_running());

    for _ in 0..3 {
        assert!(!reconcile.tick(confirmation).await.unwrap());
        assert!(!reconcile_owner.tick(confirmation).await.unwrap());
        assert!(!reconcile_sibling.tick(confirmation).await.unwrap());
    }
    let desired = assignment(&peer, "cleanup").await;
    assert_eq!(
        (
            desired.owner,
            desired.epoch,
            desired.lease_until,
            desired.live
        ),
        (
            Some(new.instance()),
            fresh.epoch(),
            post_start.lease_until,
            true,
        )
    );
    assert_eq!(
        assignment(&cluster, "scheduler").await.epoch,
        sibling_lease.epoch()
    );
    assert_eq!(assignment(&peer, "_leader").await.epoch, leadership.epoch());
    for probe in [&first, &second, &third] {
        assert_eq!(probe.starts.load(Ordering::SeqCst), 1);
    }
    let effects: Vec<i32> = sqlx::query_scalar("SELECT value FROM business ORDER BY value")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [2, 3]);
    eprintln!(
        "the follower joined only its surplus task; sibling and peer committed, and three repeat ticks did not churn either healthy copy"
    );

    first_control.shutdown();
    second_control.shutdown();
    first_run.await.unwrap().unwrap();
    second_run.await.unwrap().unwrap();
    cluster.leave(&old).await.unwrap();
    peer.leave(&new).await.unwrap();
    peer_pool.close().await;
}
