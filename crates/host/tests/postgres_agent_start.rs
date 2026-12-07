//! A delayed named start may only acquire under current leadership.
#![allow(clippy::unwrap_used)]

use std::{process::Command, sync::Arc, time::Duration};

use chrono::Utc;
use raddle_host::{Host, HostHandle, ServiceState};
use raddle_postgres::{
    Scope,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, Lease, Node},
};
use sqlx::{ConnectOptions, PgPool, postgres::PgPoolOptions};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
};

const PROCESS_EXIT_CODE: i32 = 29;
const PROCESS_NAMESPACE: &str = "start-process-loss";
const PROCESS_AGENT: &str = "cleanup";

fn process_options() -> ClusterOptions {
    ClusterOptions::new(
        PROCESS_NAMESPACE,
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new(PROCESS_AGENT, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(60),
        Duration::from_secs(10),
    )
    .unwrap()
}

// The test binary acts as its own child; this case is inert in ordinary runs.
#[tokio::test]
async fn hosted_start_process_loss_child() {
    let Ok(url) = std::env::var("RADDLE_HOST_START_PROCESS_DB") else {
        return;
    };
    tokio::time::timeout(Duration::from_secs(45), async {
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .unwrap();
        let cluster = Cluster::connect(pool.clone(), process_options())
            .await
            .unwrap();
        let node = cluster.register("incumbent", &["worker"]).await.unwrap();
        let leadership = cluster.acquire_leadership(&node).await.unwrap().unwrap();
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        let begin = Arc::new(Notify::new());
        let route = host
            .postgres_startable_agent(cluster.clone(), node.clone(), PROCESS_AGENT, {
                let (begin, cluster, pool) = (begin.clone(), cluster.clone(), pool.clone());
                move |_, lease| {
                    let (begin, cluster, pool) = (begin.clone(), cluster.clone(), pool.clone());
                    async move {
                        begin.notified().await;
                        let mut scope = Scope::enroll(pool.begin().await.unwrap());
                        scope.enforce_agent(&cluster, &lease).await.unwrap();
                        sqlx::query("INSERT INTO effects VALUES ($1,$2)")
                            .bind(lease.agent())
                            .bind(lease.epoch())
                            .execute(scope.connection())
                            .await
                            .unwrap();
                        // The write holds a real database fence and has not committed.
                        std::process::exit(PROCESS_EXIT_CODE)
                    }
                }
            })
            .unwrap();
        let (_handle, running) = spawn(host);
        assert!(route.request(&leadership).await.unwrap());
        let accepted = assignment(&cluster, PROCESS_AGENT).await;
        assert_eq!(
            (accepted.owner, accepted.epoch, accepted.live),
            (Some(node.instance()), 1, true)
        );
        begin.notify_one();
        running.await.unwrap().unwrap();
    })
    .await
    .unwrap();
    panic!("the hosted process never exited from its admitted factory");
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn abrupt_leader_process_exit_after_start_leaves_one_successor_execution(pool: PgPool) {
    sqlx::query("CREATE TABLE effects(agent text PRIMARY KEY, epoch bigint NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let url = pool.connect_options().to_url_lossy().to_string();
    let child = tokio::task::spawn_blocking(move || {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "hosted_start_process_loss_child", "--nocapture"])
            .env("RADDLE_HOST_START_PROCESS_DB", url)
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(
        child.status.code(),
        Some(PROCESS_EXIT_CODE),
        "child exited before the fenced write"
    );

    let pool = independent(&pool).await;
    let cluster = Cluster::connect(pool.clone(), process_options())
        .await
        .unwrap();
    let old_leader = assignment(&cluster, raddle_postgres::cluster::LEADER_AGENT).await;
    let old_work = assignment(&cluster, PROCESS_AGENT).await;
    assert_eq!((old_leader.owner, old_leader.epoch), (old_work.owner, 1));
    assert_eq!(old_work.epoch, 1);
    assert!(old_work.live && old_leader.live);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM effects")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "abrupt exit must roll back the incomplete factory write"
    );
    let node = cluster.register("successor", &["worker"]).await.unwrap();
    assert!(cluster.acquire_leadership(&node).await.unwrap().is_none());

    // Advance only the dead fixture member's deadline after observing that an
    // exit alone did not discard its persisted lease.
    sqlx::query("UPDATE raddle_cluster_members SET expires_at=clock_timestamp()-interval '1 second' WHERE namespace=$1 AND instance=$2")
        .bind(PROCESS_NAMESPACE)
        .bind(old_leader.owner.unwrap())
        .execute(&pool)
        .await
        .unwrap();
    let authority = cluster.acquire_leadership(&node).await.unwrap().unwrap();
    assert_eq!(authority.epoch(), old_leader.epoch + 1);
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    let (started, mut receipts) = mpsc::unbounded_channel();
    let successor = register(
        &mut host,
        &pool,
        &cluster,
        &node,
        PROCESS_AGENT,
        &started,
        None,
    );
    let (handle, running) = spawn(host);
    assert!(successor.request(&authority).await.unwrap());
    let recovered = tokio::time::timeout(Duration::from_secs(15), receipts.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (recovered.owner(), recovered.epoch()),
        (node.instance(), old_work.epoch + 1)
    );
    assert!(!successor.request(&authority).await.unwrap());
    let effects: Vec<(String, i64)> = sqlx::query_as("SELECT agent,epoch FROM effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [(PROCESS_AGENT.into(), recovered.epoch())]);
    handle.shutdown();
    tokio::time::timeout(Duration::from_secs(15), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    cluster.leave(&node).await.unwrap();
    pool.close().await;
    eprintln!(
        "child lost leadership after accepting START; its uncommitted effect rolled back and one successor factory committed under higher epochs"
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn successor_dispatches_a_registered_start_and_delayed_incumbent_is_rejected(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify(pool))
        .await
        .unwrap();
}

async fn qualify(pool: PgPool) {
    sqlx::query("CREATE TABLE effects(agent text PRIMARY KEY, epoch bigint NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let options = ClusterOptions::new(
        "agents",
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new("cleanup", "worker").unwrap(),
            AgentSpec::new("committed", "worker").unwrap(),
            AgentSpec::new("held", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(10),
    )
    .unwrap();
    let old_cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let successor_pool = independent(&pool).await;
    let next_cluster = Cluster::connect(successor_pool.clone(), options.clone())
        .await
        .unwrap();
    let destination_pool = independent(&pool).await;
    let destination = Cluster::connect(destination_pool.clone(), options)
        .await
        .unwrap();

    let incumbent = old_cluster
        .register("incumbent", &["leader"])
        .await
        .unwrap();
    let survivor = next_cluster
        .register("survivor", &["leader", "worker"])
        .await
        .unwrap();
    let takeover_target = destination
        .register("destination", &["worker"])
        .await
        .unwrap();
    let old_authority = old_cluster
        .acquire_leadership(&incumbent)
        .await
        .unwrap()
        .unwrap();
    assert!(
        next_cluster
            .acquire_leadership(&survivor)
            .await
            .unwrap()
            .is_none()
    );
    let (starts, mut started) = mpsc::unbounded_channel();
    let mut old_target_host = Host::new(Duration::from_secs(5)).unwrap();
    let old_route = register(
        &mut old_target_host,
        &destination_pool,
        &destination,
        &takeover_target,
        "cleanup",
        &starts,
        None,
    );
    let gate = Arc::new(StartGate::default());
    let accepted_route = register(
        &mut old_target_host,
        &destination_pool,
        &destination,
        &takeover_target,
        "committed",
        &starts,
        Some(gate.clone()),
    );
    let mut next_host = Host::new(Duration::from_secs(5)).unwrap();
    let next_route = register(
        &mut next_host,
        &successor_pool,
        &next_cluster,
        &survivor,
        "cleanup",
        &starts,
        None,
    );
    let competing_route = register(
        &mut next_host,
        &successor_pool,
        &next_cluster,
        &survivor,
        "committed",
        &starts,
        None,
    );
    let held_route = register(
        &mut next_host,
        &successor_pool,
        &next_cluster,
        &survivor,
        "held",
        &starts,
        None,
    );
    old_cluster
        .pause_agent(&old_authority, "held")
        .await
        .unwrap();
    assert!(!held_route.request(&old_authority).await.unwrap());
    let (old_host, old_run) = spawn(old_target_host);
    let (next_host, next_run) = spawn(next_host);
    assert!(accepted_route.request(&old_authority).await.unwrap());
    gate.entered.notified().await;
    let committed = assignment(&next_cluster, "committed").await;
    assert_eq!(
        (committed.owner, committed.epoch, committed.live),
        (Some(takeover_target.instance()), 1, true)
    );

    // Gate the real request at the destination's pool, before any claim SQL.
    // The incumbent and successor are unaffected on their independent pools.
    let mut connections = Vec::new();
    for _ in 0..4 {
        connections.push(destination_pool.acquire().await.unwrap());
    }
    let contender = old_route.clone();
    let stale_authority = old_authority.clone();
    let mut delayed = Box::pin(async move { contender.request(&stale_authority).await });
    assert!(matches!(
        std::future::poll_fn(|cx| {
            use std::{future::Future, task::Poll};
            Poll::Ready(delayed.as_mut().poll(cx))
        })
        .await,
        std::task::Poll::Pending
    ));
    assert!(!old_route.request(&old_authority).await.unwrap());
    let unplaced = assignment(&next_cluster, "cleanup").await;
    assert_eq!(
        (unplaced.owner, unplaced.epoch, unplaced.live),
        (None, 0, false)
    );
    assert!(started.try_recv().is_err());
    eprintln!(
        "incumbent had one request pending before claim and another with a committed lease but a gated, not-ready factory"
    );

    old_cluster.release(&old_authority).await.unwrap();
    let leadership = next_cluster
        .acquire_leadership(&survivor)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(leadership.epoch(), old_authority.epoch() + 1);
    // Check before the successor places it too: denial is due to leadership,
    // not because an otherwise valid command found the name already owned.
    drop(connections);
    assert!(matches!(delayed.await, Err(ClusterError::StaleLease)));
    assert!(!competing_route.request(&leadership).await.unwrap());
    assert!(next_route.request(&leadership).await.unwrap());
    let lease = started.recv().await.unwrap();
    assert_eq!(
        (lease.agent(), lease.owner(), lease.epoch()),
        ("cleanup", survivor.instance(), 1)
    );
    let row = assignment(&next_cluster, "cleanup").await;
    assert_eq!(
        (row.owner, row.epoch, row.live),
        (Some(lease.owner()), lease.epoch(), true)
    );
    assert!(!next_route.request(&leadership).await.unwrap());
    assert!(matches!(
        old_route.request(&old_authority).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(!old_route.request(&leadership).await.unwrap());
    assert!(next_cluster.is_agent_paused("held").await.unwrap());
    assert!(!held_route.request(&leadership).await.unwrap());
    gate.finish.notify_one();
    let accepted = started.recv().await.unwrap();
    assert_eq!(
        (accepted.agent(), accepted.owner(), accepted.epoch()),
        ("committed", takeover_target.instance(), 1)
    );
    assert!(!competing_route.request(&leadership).await.unwrap());
    let still_committed = assignment(&next_cluster, "committed").await;
    assert_eq!(
        (
            still_committed.owner,
            still_committed.epoch,
            still_committed.lease_until
        ),
        (committed.owner, committed.epoch, committed.lease_until),
    );
    assert!(started.try_recv().is_err());
    assert!(
        next_host
            .snapshot()
            .services
            .iter()
            .any(|status| { status.name == "cleanup" && status.state == ServiceState::Ready })
    );
    assert!(
        old_host
            .snapshot()
            .services
            .iter()
            .any(|status| { status.name == "committed" && status.state == ServiceState::Ready })
    );
    assert_eq!(
        old_host
            .snapshot()
            .services
            .iter()
            .find(|status| status.name == "cleanup")
            .unwrap()
            .state,
        ServiceState::Starting
    );
    let effects: Vec<(String, i64)> =
        sqlx::query_as("SELECT agent,epoch FROM effects ORDER BY agent")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [("cleanup".into(), 1), ("committed".into(), 1)]);
    let unchanged = assignment(&next_cluster, "cleanup").await;
    assert_eq!(
        (unchanged.owner, unchanged.epoch, unchanged.lease_until),
        (row.owner, row.epoch, row.lease_until)
    );
    eprintln!(
        "explicit release elected a higher-epoch leader; its command alone started cleanup and committed a fenced write"
    );
    eprintln!(
        "stale commands could not overwrite placement; the previously committed start finished with its original fence and the hold stayed intact"
    );

    next_host.shutdown();
    old_host.shutdown();
    next_run.await.unwrap().unwrap();
    old_run.await.unwrap().unwrap();
    next_cluster.release(&lease).await.unwrap();
    destination.leave(&takeover_target).await.unwrap();
    next_cluster.leave(&survivor).await.unwrap();
    old_cluster.leave(&incumbent).await.unwrap();
    destination_pool.close().await;
    successor_pool.close().await;
    eprintln!("both hosts joined, all three members left and independent pools closed");
}

async fn assignment(cluster: &Cluster, name: &str) -> raddle_postgres::cluster::Assignment {
    cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == name)
        .unwrap()
}

async fn independent(pool: &PgPool) -> PgPool {
    PgPoolOptions::new()
        .max_connections(4)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

fn register(
    host: &mut Host,
    pool: &PgPool,
    cluster: &Cluster,
    node: &Node,
    name: &str,
    started: &mpsc::UnboundedSender<Lease>,
    gate: Option<Arc<StartGate>>,
) -> raddle_host::PostgresAgentStart {
    let (pool, cluster, started) = (pool.clone(), cluster.clone(), started.clone());
    host.postgres_startable_agent(
        cluster.clone(),
        node.clone(),
        name,
        move |mut context, lease| {
            let (pool, cluster, started, gate) =
                (pool.clone(), cluster.clone(), started.clone(), gate.clone());
            async move {
                if let Some(gate) = gate {
                    gate.entered.notify_one();
                    tokio::select! {
                        _ = context.cancelled() => return Ok(()),
                        _ = gate.finish.notified() => {}
                    }
                }
                let mut scope = Scope::enroll(pool.begin().await.unwrap());
                scope.enforce_agent(&cluster, &lease).await.unwrap();
                sqlx::query("INSERT INTO effects VALUES ($1,$2)")
                    .bind(lease.agent())
                    .bind(lease.epoch())
                    .execute(scope.connection())
                    .await
                    .unwrap();
                scope.commit(Utc::now()).await.unwrap();
                context.set_ready(true);
                started.send(lease).unwrap();
                context.cancelled().await;
                Ok(())
            }
        },
    )
    .unwrap()
}

#[derive(Default)]
struct StartGate {
    entered: Notify,
    finish: Notify,
}

fn spawn(host: Host) -> (HostHandle, JoinHandle<Result<(), raddle_host::HostError>>) {
    (host.handle(), tokio::spawn(host.run()))
}
