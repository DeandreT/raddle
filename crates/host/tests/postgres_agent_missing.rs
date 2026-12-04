//! Opt-in check of a cleanly exited task that still has a live assignment.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle_host::{Host, ServiceState};
use raddle_postgres::{
    Scope,
    cluster::{AgentSpec, Assignment, Cluster, ClusterOptions},
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::Notify;

async fn assignment(cluster: &Cluster, name: &str) -> Assignment {
    cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|assignment| assignment.agent == name)
        .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn follower_reconciles_a_missing_task_only_under_its_live_lease(pool: PgPool) {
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
    let owner = cluster.register("follower", &["worker"]).await.unwrap();
    let leader = peer.register("leader", &["worker"]).await.unwrap();
    let leadership = peer.acquire_leadership(&leader).await.unwrap().unwrap();
    let lease = cluster.acquire(&owner, "cleanup").await.unwrap().unwrap();
    let sibling_lease = cluster.acquire(&owner, "scheduler").await.unwrap().unwrap();

    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    let control = host.handle();
    let starts = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let end_run = Arc::new(Notify::new());
    let agent = host
        .postgres_reconciled_agent(cluster.clone(), lease.clone(), {
            let (pool, cluster) = (pool.clone(), cluster.clone());
            let (starts, started, end_run) = (starts.clone(), started.clone(), end_run.clone());
            move |mut context, lease| {
                let (pool, cluster) = (pool.clone(), cluster.clone());
                let (starts, started, end_run) = (starts.clone(), started.clone(), end_run.clone());
                async move {
                    let run = starts.fetch_add(1, Ordering::SeqCst);
                    if run == 1 {
                        let mut scope = Scope::enroll(pool.begin().await.unwrap());
                        scope.enforce_agent(&cluster, &lease).await.unwrap();
                        sqlx::query("INSERT INTO business VALUES (1)")
                            .execute(scope.connection())
                            .await
                            .unwrap();
                        scope.commit(Utc::now()).await.unwrap();
                    }
                    context.set_ready(true);
                    started.notify_one();
                    tokio::select! {
                        _ = context.cancelled() => {}
                        _ = end_run.notified() => {}
                    }
                    Ok(())
                }
            }
        })
        .unwrap();
    let sibling_started = Arc::new(Notify::new());
    let sibling_work = Arc::new(Notify::new());
    let sibling_done = Arc::new(Notify::new());
    let sibling = host
        .postgres_agent(cluster.clone(), sibling_lease.clone(), {
            let (pool, cluster) = (pool.clone(), cluster.clone());
            let (started, work, done) = (
                sibling_started.clone(),
                sibling_work.clone(),
                sibling_done.clone(),
            );
            move |mut context, lease| {
                let (pool, cluster) = (pool.clone(), cluster.clone());
                let (started, work, done) = (started.clone(), work.clone(), done.clone());
                async move {
                    context.set_ready(true);
                    started.notify_one();
                    tokio::select! {
                        _ = context.cancelled() => panic!("healthy sibling stopped before work"),
                        _ = work.notified() => {}
                    }
                    let mut scope = Scope::enroll(pool.begin().await.unwrap());
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    sqlx::query("INSERT INTO business VALUES (2)")
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    scope.commit(Utc::now()).await.unwrap();
                    done.notify_one();
                    context.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let mut check = agent.reconciler();
    let run = tokio::spawn(host.run());
    started.notified().await;
    sibling_started.notified().await;
    assert!(agent.is_running() && sibling.is_running());
    assert!(!check.tick_missing().await.unwrap());

    end_run.notify_one();
    wait_for_idle(&control).await;
    assert!(!agent.is_running());
    let before = assignment(&cluster, "cleanup").await;
    let sibling_before = assignment(&cluster, "scheduler").await;
    assert_eq!(
        (before.owner, before.epoch, before.live),
        (Some(owner.instance()), lease.epoch(), true)
    );
    assert!(peer.acquire(&leader, "cleanup").await.unwrap().is_none());
    for _ in 0..2 {
        assert!(!check.tick_missing().await.unwrap());
        assert!(!agent.is_running());
    }
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    eprintln!(
        "the follower's first task exited successfully; its epoch {} assignment stayed live with zero running copies",
        lease.epoch()
    );
    assert!(check.tick_missing().await.unwrap());
    started.notified().await;
    assert!(agent.is_running());
    let recovered = assignment(&cluster, "cleanup").await;
    assert_eq!(
        (recovered.owner, recovered.epoch, recovered.live),
        (before.owner, before.epoch, true)
    );
    for _ in 0..3 {
        assert!(!check.tick_missing().await.unwrap());
    }
    sibling_work.notify_one();
    sibling_done.notified().await;
    let effects: Vec<i32> = sqlx::query_scalar("SELECT value FROM business ORDER BY value")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [1, 2]);
    assert_eq!(starts.load(Ordering::SeqCst), 2);
    assert!(sibling.is_running());
    let sibling_after = assignment(&cluster, "scheduler").await;
    assert_eq!(
        (
            sibling_after.owner,
            sibling_after.epoch,
            sibling_after.lease_until
        ),
        (
            sibling_before.owner,
            sibling_before.epoch,
            sibling_before.lease_until,
        )
    );
    eprintln!(
        "tick three restarted the same desired registration; its first fenced write and sibling work committed, repeat ticks left both healthy"
    );

    end_run.notify_one();
    wait_for_idle(&control).await;
    assert!(!check.tick_missing().await.unwrap());
    assert!(!check.tick_missing().await.unwrap());
    peer.pause_agent(&leadership, "cleanup").await.unwrap();
    for _ in 0..3 {
        assert!(!check.tick_missing().await.unwrap());
    }
    assert!(peer.is_agent_paused("cleanup").await.unwrap());
    assert!(peer.acquire(&leader, "cleanup").await.unwrap().is_none());
    peer.resume_agent(&leadership, "cleanup").await.unwrap();
    assert!(!check.tick_missing().await.unwrap());
    let fresh = peer.acquire(&leader, "cleanup").await.unwrap().unwrap();
    for _ in 0..3 {
        assert!(!check.tick_missing().await.unwrap());
    }
    assert_eq!(fresh.epoch(), lease.epoch() + 1);
    assert_eq!(starts.load(Ordering::SeqCst), 2);
    assert!(!agent.is_running());
    peer.renew(&fresh).await.unwrap();
    eprintln!(
        "operator hold interrupted a pending observation streak; resume alone did not start and the newer peer fence was left intact"
    );

    control.shutdown();
    run.await.unwrap().unwrap();
    cluster.leave(&owner).await.unwrap();
    peer.leave(&leader).await.unwrap();
    peer_pool.close().await;
}

async fn wait_for_idle(control: &raddle_host::HostHandle) {
    loop {
        if control
            .snapshot()
            .services
            .iter()
            .any(|service| service.name == "cleanup" && service.state == ServiceState::Stopped)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
