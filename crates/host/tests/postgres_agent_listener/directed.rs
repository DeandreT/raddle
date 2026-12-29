use super::*;
use raddle_postgres::cluster::{ClusterError, DatabaseAgentGroup, MovePhase, NodeIdentity};
use sqlx::ConnectOptions;
use std::process::Stdio;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
};

const DB: &str = "RADDLE_DIRECTED_LISTENER_DB";

fn group() -> DatabaseAgentGroup {
    DatabaseAgentGroup::new("orders", "db", "workers").unwrap()
}

async fn connect(pool: &PgPool) -> Cluster {
    let options = ClusterOptions::new(
        NAMESPACE,
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new(SHARD, "worker").unwrap(),
            AgentSpec::new("sibling", "worker").unwrap(),
            AgentSpec::new("extra", "worker").unwrap(),
            AgentSpec::database_group(&group(), "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    Cluster::connect(pool.clone(), options).await.unwrap()
}

// The pipe only schedules placement passes. Neither a local route, a lease
// nor a withdrawal receipt travels through it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "destination process for directed handoff"]
async fn destination() {
    let Ok(url) = std::env::var(DB) else { return };
    let pool = PgPool::connect(&url).await.unwrap();
    let cluster = connect(&pool).await;
    let node = cluster.register("target", &["worker"]).await.unwrap();
    let mut host = Host::new(WAIT).unwrap();
    let (enabled, mut intake) = mpsc::unbounded_channel();
    let route = register(&mut host, &pool, &cluster, &node, &enabled, None);
    let mut placement = PostgresAgentPlacement::new(cluster.clone(), node.clone(), vec![route]);
    placement.enable_listener_handoff(SHARD).unwrap();
    let view = host.handle();
    let running = tokio::spawn(host.run());
    println!("target registered");
    for line in std::io::stdin().lines() {
        let command = line.unwrap();
        if command == "finish" {
            break;
        }
        let pass = placement.tick().await.unwrap();
        assert!(!pass.leader);
        assert!(pass.relocation_unconfirmed.is_empty());
        if command == "attach" {
            assert_eq!((pass.queued, pass.relocated), (1, 1));
            let lease = intake.recv().await.unwrap();
            assert_eq!((lease.owner(), lease.epoch()), (node.instance(), 2));
            assert!(view.snapshot().ready);
            println!("attached");
        } else {
            assert_eq!(command, "blocked");
            assert_eq!((pass.queued, pass.relocated), (0, 0));
            assert!(!view.snapshot().ready && intake.try_recv().is_err());
            println!("blocked");
        }
    }
    view.shutdown();
    running.await.unwrap().unwrap();
    cluster.leave(&node).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL and child process"]
async fn live_move(pool: PgPool) {
    exercise(pool, None).await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL and child process"]
async fn failed_stop(pool: PgPool) {
    exercise(pool, Some(ServiceFailure::Permanent)).await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn only_excess_work_can_move(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    let cluster = connect(&pool).await;
    let source = cluster
        .register("source", &["leader", "worker"])
        .await
        .unwrap();
    let target = cluster.register("target", &["worker"]).await.unwrap();
    let mut placement = PostgresAgentPlacement::new(cluster.clone(), source.clone(), vec![]);
    assert!(placement.tick().await.unwrap().leader);
    cluster.acquire(&source, SHARD).await.unwrap().unwrap();
    let row = cluster
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == SHARD)
        .unwrap();
    let member = cluster
        .members(8)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.instance == target.instance())
        .unwrap();
    let mut leases = Vec::new();
    for agent in ["sibling", "extra"] {
        leases.push(cluster.acquire(&target, agent).await.unwrap().unwrap());
        assert!(matches!(
            placement.direct_listener(&row, &member, WAIT).await,
            Err(ClusterError::Invalid(_))
        ));
        assert!(cluster.listener_moves(&source).await.unwrap().is_empty());
    }
    for lease in leases {
        cluster.release(&lease).await.unwrap();
    }
    // Leadership contributes no unit: 1:0 is still too close.
    assert!(
        placement
            .direct_listener(&row, &member, WAIT)
            .await
            .is_err()
    );
    cluster.acquire(&source, "sibling").await.unwrap().unwrap();
    placement
        .direct_listener(&row, &member, WAIT)
        .await
        .unwrap();
    // Neither participant has ticked: both assignments still read 2:0.
    let second = cluster
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == "sibling")
        .unwrap();
    assert!(matches!(
        placement.direct_listener(&second, &member, WAIT).await,
        Err(ClusterError::StaleLease)
    ));
    let plans = cluster.listener_moves(&target).await.unwrap();
    assert_eq!(plans.len(), 1);
    assert_eq!(
        (plans[0].agent(), plans[0].phase()),
        (SHARD, MovePhase::Offered)
    );
    cluster
        .reserve_listener_move(&plans[0], &target)
        .await
        .unwrap();
    cluster.acquire(&target, "extra").await.unwrap().unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn group_workers_count_toward_surplus(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    let cluster = connect(&pool).await;
    let source = cluster
        .register("source", &["leader", "worker"])
        .await
        .unwrap();
    let target = cluster.register("target", &["worker"]).await.unwrap();
    let group = group();
    let mut host = Host::new(WAIT).unwrap();
    let route = host
        .postgres_startable_agent(
            cluster.clone(),
            source.clone(),
            group.agent(),
            |_, _| async { Ok(()) },
        )
        .unwrap();
    cluster
        .acquire(&source, group.agent())
        .await
        .unwrap()
        .unwrap();
    cluster.acquire(&source, SHARD).await.unwrap().unwrap();
    cluster.acquire(&target, "sibling").await.unwrap().unwrap();
    let mut placement = PostgresAgentPlacement::new(cluster.clone(), source, vec![route]);
    assert!(placement.tick().await.unwrap().leader);
    let row = cluster
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == SHARD)
        .unwrap();
    let member = cluster
        .members(8)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.instance == target.instance())
        .unwrap();
    // Same live assignments, first 2:1, then 3:1 with the group weight.
    assert!(matches!(
        placement.direct_listener(&row, &member, WAIT).await,
        Err(ClusterError::Invalid(_))
    ));
    placement.register_database_group(&group, 2).unwrap();
    placement
        .direct_listener(&row, &member, WAIT)
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL"]
async fn unpin_cannot_revive_a_discarded_mailbox(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    let cluster = connect(&pool).await;
    let logical = uuid::Uuid::new_v4();
    let identity = NodeIdentity::new(logical, "dbcontrol://source", "1.0").unwrap();
    let source = cluster
        .register_identified(&identity, "source", &["leader", "worker"])
        .await
        .unwrap();
    let target = cluster.register("target", &["worker"]).await.unwrap();
    let leader = cluster.acquire_leadership(&source).await.unwrap().unwrap();
    let mut host = Host::new(WAIT).unwrap();
    let mut standby = Host::new(WAIT).unwrap();
    let (enabled, mut intake) = mpsc::unbounded_channel();
    let origin = register(&mut host, &pool, &cluster, &source, &enabled, None);
    let destination = register(&mut standby, &pool, &cluster, &target, &enabled, None);
    let mut receiver =
        PostgresAgentPlacement::new(cluster.clone(), target.clone(), vec![destination]);
    receiver.enable_listener_handoff(SHARD).unwrap();
    let mut sender =
        PostgresAgentPlacement::new(cluster.clone(), source.clone(), vec![origin.clone()]);
    sender.enable_listener_handoff(SHARD).unwrap();
    let view = host.handle();
    let running = tokio::spawn(host.run());
    assert!(origin.request(&leader).await.unwrap());
    let lease = timeout(WAIT, intake.recv()).await.unwrap().unwrap();
    let row = cluster
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == SHARD)
        .unwrap();
    let member = cluster
        .members(8)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.instance == target.instance())
        .unwrap();
    cluster
        .offer_listener_move(&leader, &row, &member, WAIT)
        .await
        .unwrap();
    receiver.tick().await.unwrap();
    let old = cluster
        .listener_moves(&source)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(old.phase(), MovePhase::Reserved);
    cluster
        .set_agent_pin(&leader, SHARD, Some(logical))
        .await
        .unwrap();
    receiver.tick().await.unwrap();
    cluster.set_agent_pin(&leader, SHARD, None).await.unwrap();
    sender.tick().await.unwrap();
    assert!(cluster.listener_moves(&source).await.unwrap().is_empty());
    assert!(matches!(
        cluster.validate_listener_stop(&old, &lease).await,
        Err(ClusterError::StaleLease)
    ));
    cluster
        .offer_listener_move(&leader, &row, &member, WAIT)
        .await
        .unwrap();
    sender.tick().await.unwrap();
    assert!(view.snapshot().ready);
    receiver.tick().await.unwrap();
    let fresh = cluster
        .listener_moves(&source)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(fresh.phase(), MovePhase::Reserved);
    assert!(!fresh.same_plan(&old));
    sender.tick().await.unwrap();
    timeout(WAIT, running).await.unwrap().unwrap().unwrap();
    assert!(
        sender
            .tick()
            .await
            .unwrap()
            .relocation_unconfirmed
            .is_empty()
    );
    assert_eq!(
        cluster.listener_moves(&source).await.unwrap()[0].phase(),
        MovePhase::Joined
    );
}

async fn exercise(pool: PgPool, withdrawal_failure: Option<ServiceFailure>) {
    timeout(WAIT + WAIT, async {
        Store::new(pool.clone()).migrate().await.unwrap();
        sqlx::query("CREATE TABLE effects(epoch bigint PRIMARY KEY)").execute(&pool).await.unwrap();
        let cluster = connect(&pool).await;
        let node = cluster.register("source", &["leader", "worker"]).await.unwrap();
        let mut host = Host::new(WAIT).unwrap();
        let drain = Arc::new(Drain { withdrawal_failure, ..Drain::default() });
        drain.attach.notify_one();
        let (enabled, mut intake) = mpsc::unbounded_channel();
        let route = register(&mut host, &pool, &cluster, &node, &enabled, Some(drain.clone()));
        let (ping, mut pong) = mpsc::unbounded_channel();
        let sibling = host.postgres_startable_agent(cluster.clone(), node.clone(), "sibling", move |mut ctx, lease| {
            let ping = ping.clone();
            async move {
                ctx.set_ready(true);
                let (ask, mut requests) = mpsc::unbounded_channel::<tokio::sync::oneshot::Sender<Lease>>();
                ping.send(ask).unwrap();
                loop {
                    tokio::select! {
                        _ = ctx.cancelled() => return Ok(()),
                        Some(reply) = requests.recv() => reply.send(lease.clone()).unwrap(),
                    }
                }
            }
        }).unwrap();
        let view = host.handle();
        let running = tokio::spawn(host.run());
        let mut placement = PostgresAgentPlacement::new(cluster.clone(), node.clone(), vec![route, sibling]);
        placement.enable_listener_handoff(SHARD).unwrap();
        assert_eq!(placement.tick().await.unwrap().queued, 2);
        let original = intake.recv().await.unwrap();
        let ask = pong.recv().await.unwrap();
        drain.admitted.notified().await;
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "directed::destination", "--ignored", "--nocapture"])
            .env(DB, pool.connect_options().to_url_lossy().as_str())
            .kill_on_drop(true).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        while !lines.next_line().await.unwrap().unwrap().ends_with("target registered") {}
        let mut input = child.stdin.take().unwrap();
        let target = cluster.members(8).await.unwrap().into_iter().find(|m| m.label == "target").unwrap();
        let source = cluster.assignments(8).await.unwrap().into_iter().find(|a| a.agent == SHARD).unwrap();
        placement.direct_listener(&source, &target, WAIT).await.unwrap();
        input.write_all(b"blocked\n").await.unwrap();
        assert_eq!(lines.next_line().await.unwrap().unwrap(), "blocked");
        let abandoned = cluster.listener_moves(&node).await.unwrap().pop().unwrap();
        assert_eq!(abandoned.phase(), MovePhase::Reserved);
        sqlx::query("UPDATE raddle_listener_moves SET expires_at=clock_timestamp() WHERE namespace=$1 AND name=$2")
            .bind(NAMESPACE).bind(SHARD).execute(&pool).await.unwrap();
        placement.direct_listener(&source, &target, WAIT).await.unwrap();
        input.write_all(b"blocked\n").await.unwrap();
        assert_eq!(lines.next_line().await.unwrap().unwrap(), "blocked");
        assert!(matches!(cluster.validate_listener_stop(&abandoned, &original).await, Err(ClusterError::StaleLease)));
        let plan = cluster.listener_moves(&node).await.unwrap().pop().unwrap();
        assert!(!plan.same_plan(&abandoned));
        placement.tick().await.unwrap();
        drain.stopping.notified().await;
        for closing in [false, true] {
            if closing {
                drain.settle.notify_one();
                drain.closing.notified().await;
            }
            assert_eq!(placement.tick().await.unwrap().relocated, 0);
            let (reply, result) = tokio::sync::oneshot::channel();
            ask.send(reply).unwrap();
            cluster.renew(&result.await.unwrap()).await.unwrap();
            cluster.renew(&original).await.unwrap();
            input.write_all(b"blocked\n").await.unwrap();
            assert_eq!(lines.next_line().await.unwrap().unwrap(), "blocked");
        }
        drain.close.notify_one();
        if let Some(reason) = withdrawal_failure {
            assert!(matches!(running.await.unwrap(), Err(HostError::ServiceFailed {failure, ..}) if failure == reason));
            let pass = placement.tick().await.unwrap();
            assert!(matches!(pass.relocation_unconfirmed.as_slice(),
                [(_, PostgresAgentStopError::TaskFailed(failure))] if *failure == reason));
            input.write_all(b"blocked\n").await.unwrap();
            assert_eq!(lines.next_line().await.unwrap().unwrap(), "blocked");
            cluster.renew(&original).await.unwrap();
        } else {
            // Drive normal application ticks while the supervisor joins the task.
            let mut ticks = tokio::time::interval(Duration::from_millis(20));
            loop {
                ticks.tick().await;
                let pass = placement.tick().await.unwrap();
                assert!(pass.relocation_unconfirmed.is_empty());
                if view.snapshot().services[0].state == ServiceState::Stopped { break; }
            }
            placement.tick().await.unwrap();
            input.write_all(b"attach\n").await.unwrap();
            assert_eq!(lines.next_line().await.unwrap().unwrap(), "attached");
            assert!(view.snapshot().running && !running.is_finished());
            assert_eq!(cluster.members(8).await.unwrap().len(), 2);
            assert!(matches!(cluster.renew(&original).await, Err(ClusterError::StaleLease)));
            assert!(matches!(placement.direct_listener(&source, &target, WAIT).await, Err(ClusterError::StaleLease)));
            assert!(cluster.listener_moves(&node).await.unwrap().is_empty());
            view.shutdown();
            running.await.unwrap().unwrap();
        }
        let effects: Vec<i64> = sqlx::query_scalar("SELECT epoch FROM effects").fetch_all(&pool).await.unwrap();
        assert_eq!(effects, [original.epoch()]);
        input.write_all(b"finish\n").await.unwrap();
        assert!(child.wait().await.unwrap().success());
        cluster.leave(&node).await.unwrap();
    }).await.unwrap();
}
