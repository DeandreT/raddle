//! Opt-in checks through the registered host service and PostgreSQL coordinator.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle_host::{Host, PostgresAgentStopError, ServiceFailure};
use raddle_postgres::{
    Scope,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions},
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::Notify;

#[path = "postgres_agent/reconciliation.rs"]
mod reconciliation;

#[path = "postgres_agent/lost_placement.rs"]
mod lost_placement;

async fn coordinator(pool: PgPool) -> Cluster {
    let options = ClusterOptions::new(
        "hosted",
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
        Duration::from_secs(60),
        Duration::from_secs(10),
    )
    .unwrap();
    Cluster::connect(pool, options).await.unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn registered_named_agent_pause_confirms_only_after_local_task_exits(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(45), async {
        sqlx::query("CREATE TABLE business(value integer PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        let peer_pool = PgPoolOptions::new()
            .max_connections(3)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let cluster = coordinator(pool.clone()).await;
        let peer = coordinator(peer_pool.clone()).await;
        let owner = cluster.register("local", &["worker"]).await.unwrap();
        let standby = peer.register("standby", &["worker"]).await.unwrap();
        let leadership = peer.acquire_leadership(&standby).await.unwrap().unwrap();
        let cleanup = cluster.acquire(&owner, "cleanup").await.unwrap().unwrap();
        let scheduler = cluster.acquire(&owner, "scheduler").await.unwrap().unwrap();

        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        let host_handle = host.handle();
        let start_work = Arc::new(Notify::new());
        let running = Arc::new(Notify::new());
        let cancelling = Arc::new(Notify::new());
        let finish = Arc::new(Notify::new());
        let exited = Arc::new(Notify::new());
        let agent = host
            .postgres_agent(cluster.clone(), cleanup.clone(), {
                let (running, cancelling, finish, exited) =
                    (running.clone(), cancelling.clone(), finish.clone(), exited.clone());
                let (cluster, pool) = (cluster.clone(), pool.clone());
                let start_work = start_work.clone();
                move |mut context, lease| {
                    let (running, cancelling, finish, exited) =
                        (running.clone(), cancelling.clone(), finish.clone(), exited.clone());
                    let (cluster, pool) = (cluster.clone(), pool.clone());
                    let start_work = start_work.clone();
                    async move {
                        start_work.notified().await;
                        let mut scope = Scope::enroll(pool.begin().await.unwrap());
                        scope.enforce_agent(&cluster, &lease).await.unwrap();
                        sqlx::query("INSERT INTO business VALUES (1)")
                            .execute(scope.connection())
                            .await
                            .unwrap();
                        scope.commit(Utc::now()).await.unwrap();
                        context.set_ready(true);
                        running.notify_one();
                        context.cancelled().await;
                        cancelling.notify_one();
                        finish.notified().await;
                        exited.notify_one();
                        Ok(())
                    }
                }
            })
            .unwrap();
        let sibling_work = Arc::new(Notify::new());
        let sibling_running = Arc::new(Notify::new());
        let sibling_committed = Arc::new(Notify::new());
        host.postgres_agent(cluster.clone(), scheduler, {
            let (work, committed) = (sibling_work.clone(), sibling_committed.clone());
            let (cluster, pool) = (cluster.clone(), pool.clone());
            let ready = sibling_running.clone();
            move |mut context, lease| {
                let (work, committed) = (work.clone(), committed.clone());
                let (cluster, pool) = (cluster.clone(), pool.clone());
                let ready = ready.clone();
                async move {
                    ready.notify_one();
                    tokio::select! {
                        biased;
                        _ = context.cancelled() => panic!("sibling stopped before independent work"),
                        _ = work.notified() => {}
                    }
                    let mut scope = Scope::enroll(pool.begin().await.unwrap());
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    sqlx::query("INSERT INTO business VALUES (2)")
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    scope.commit(Utc::now()).await.unwrap();
                    committed.notify_one();
                    context.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
        let run = tokio::spawn(host.run());

        sibling_running.notified().await;
        start_work.notify_one();
        running.notified().await;
        assert!(peer.acquire(&standby, "cleanup").await.unwrap().is_none());
        let pause = agent.pause(&leadership, Duration::from_secs(20));
        tokio::pin!(pause);
        tokio::select! {
            result = &mut pause => panic!("pause confirmed before task shutdown: {result:?}"),
            _ = cancelling.notified() => {}
        }
        assert!(peer.is_agent_paused("cleanup").await.unwrap());
        assert!(peer.acquire(&standby, "cleanup").await.unwrap().is_none());
        sibling_work.notify_one();
        sibling_committed.notified().await;
        assert!(matches!(
            agent.pause(&leadership, Duration::from_millis(100)).await,
            Err(PostgresAgentStopError::Unconfirmed)
        ));
        assert!(peer.acquire(&standby, "cleanup").await.unwrap().is_none());
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut pause).await.is_err());
        eprintln!("task observed cancellation; while exit was gated, stop stayed unconfirmed, peer claim stayed blocked, and sibling committed");

        finish.notify_one();
        pause.await.unwrap();
        tokio::time::timeout(Duration::ZERO, exited.notified()).await.unwrap();
        assert!(host_handle.snapshot().running);
        assert!(peer.acquire(&standby, "cleanup").await.unwrap().is_none());
        peer.resume_agent(&leadership, "cleanup").await.unwrap();
        let fresh = peer.acquire(&standby, "cleanup").await.unwrap().unwrap();
        assert_eq!(fresh.epoch(), cleanup.epoch() + 1);
        assert!(matches!(
            agent.pause(&leadership, Duration::from_secs(1)).await,
            Err(PostgresAgentStopError::Lease(ClusterError::StaleLease))
        ));
        let mut successor = Host::new(Duration::from_secs(5)).unwrap();
        successor.postgres_agent(peer.clone(), fresh, {
            let (peer, pool) = (peer.clone(), peer_pool.clone());
            move |_, lease| {
                let (peer, pool) = (peer.clone(), pool.clone());
                async move {
                    let mut scope = Scope::enroll(pool.begin().await.unwrap());
                    scope.enforce_agent(&peer, &lease).await.unwrap();
                    sqlx::query("INSERT INTO business VALUES (3)")
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    scope.commit(Utc::now()).await.unwrap();
                    Ok(())
                }
            }
        })
        .unwrap();
        successor.run().await.unwrap();
        let effects: Vec<i32> = sqlx::query_scalar("SELECT value FROM business ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(effects, [1, 2, 3]);
        eprintln!("local stop confirmed after exit; explicit resume admitted the peer's fresh fenced hosted task");
        host_handle.shutdown();
        run.await.unwrap().unwrap();
        peer_pool.close().await;
    })
    .await
    .unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn registered_agent_shutdown_failure_keeps_hold_and_is_not_confirmed(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let cluster = coordinator(pool).await;
        let node = cluster.register("local", &["worker"]).await.unwrap();
        let leadership = cluster.acquire_leadership(&node).await.unwrap().unwrap();
        let lease = cluster.acquire(&node, "cleanup").await.unwrap().unwrap();
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        let running = Arc::new(Notify::new());
        let agent = host
            .postgres_agent(cluster.clone(), lease, {
                let running = running.clone();
                move |mut context, _| {
                    let running = running.clone();
                    async move {
                        running.notify_one();
                        context.cancelled().await;
                        Err(ServiceFailure::Permanent)
                    }
                }
            })
            .unwrap();
        let run = tokio::spawn(host.run());
        running.notified().await;
        assert!(matches!(
            agent.pause(&leadership, Duration::from_secs(10)).await,
            Err(PostgresAgentStopError::TaskFailed(
                ServiceFailure::Permanent
            ))
        ));
        assert!(cluster.is_agent_paused("cleanup").await.unwrap());
        assert!(cluster.acquire(&node, "cleanup").await.unwrap().is_none());
        assert!(run.await.unwrap().is_err());
        eprintln!("joined task failure was reported to the caller and the hold remained persisted");
    })
    .await
    .unwrap();
}
