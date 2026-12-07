//! Vacancy placement through the ordinary in-process Host START route.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle_host::{Host, HostHandle, PostgresAgentPlacement, PostgresAgentStart, ServiceState};
use raddle_postgres::{
    Scope,
    cluster::{
        AgentSpec, Assignment, Cluster, ClusterError, ClusterOptions, LEADER_AGENT, Lease, Member,
        MemberMode, Node, NodeEventKind,
    },
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn vacancy_prefers_live_companion_over_less_loaded_eligible_member(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify_companion(pool))
        .await
        .unwrap();
}

async fn qualify_companion(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE effects(agent text, epoch bigint, owner uuid, PRIMARY KEY(agent,epoch))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = ClusterOptions::new(
        "companions",
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new("projection", "worker").unwrap(),
            AgentSpec::new("durability", "worker").unwrap(),
            AgentSpec::new("separate", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let first = FixtureNode::new(&pool, &options, "companion-owner", &["leader", "worker"]).await;
    let second = FixtureNode::new(&pool, &options, "idle-worker", &["leader", "worker"]).await;
    let companion = first
        .cluster
        .acquire(&first.node, "projection")
        .await
        .unwrap()
        .unwrap();
    let (started, mut starts) = mpsc::unbounded_channel();
    let durability_gate = Arc::new(StartGate::default());
    let separate_gate = Arc::new(StartGate::default());
    let mut first_host = Host::new(WAIT).unwrap();
    let mut second_host = Host::new(WAIT).unwrap();
    first_host
        .postgres_agent(first.cluster.clone(), companion, {
            let (pool, cluster, started) =
                (first.pool.clone(), first.cluster.clone(), started.clone());
            move |mut context, lease| {
                let (pool, cluster, started) = (pool.clone(), cluster.clone(), started.clone());
                async move {
                    let mut scope = Scope::enroll(pool.begin().await.unwrap());
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    sqlx::query("INSERT INTO effects VALUES($1,$2,$3)")
                        .bind(lease.agent())
                        .bind(lease.epoch())
                        .bind(lease.owner())
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    scope.commit(Utc::now()).await.unwrap();
                    context.set_ready(true);
                    started.send(lease).unwrap();
                    context.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let routes = vec![
        second.startable(
            &mut second_host,
            "durability",
            Some(durability_gate.clone()),
            &started,
        ),
        first.startable(
            &mut first_host,
            "durability",
            Some(durability_gate.clone()),
            &started,
        ),
        second.startable(
            &mut second_host,
            "separate",
            Some(separate_gate.clone()),
            &started,
        ),
    ];
    let mut evaluator =
        PostgresAgentPlacement::new(first.cluster.clone(), first.node.clone(), routes);
    evaluator
        .prefer_companion("durability", "projection")
        .unwrap();
    evaluator
        .prefer_companion("separate", "projection")
        .unwrap();
    let first_host = first.spawn(first_host);
    let second_host = second.spawn(second_host);

    let projection = starts.recv().await.unwrap();
    assert_eq!(
        (projection.agent(), projection.owner()),
        ("projection", first.node.instance())
    );
    assert_eq!(state(&first_host.0, "projection"), ServiceState::Ready);
    let companion_before = assignment(&first.cluster, "projection").await;
    assert!(companion_before.live);
    assert!(!assignment(&first.cluster, "durability").await.live);
    assert!(starts.try_recv().is_err());

    let pass = evaluator.tick().await.unwrap();
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 2);
    // Open the gates one at a time so the two fenced writes do not race.
    durability_gate.entered.notified().await;
    separate_gate.entered.notified().await;
    durability_gate.finish.notify_one();
    let durability = starts.recv().await.unwrap();
    assert_eq!(
        (durability.agent(), durability.owner(), durability.epoch()),
        ("durability", projection.owner(), 1)
    );
    assert_eq!(state(&first_host.0, "durability"), ServiceState::Ready);
    assert_eq!(state(&second_host.0, "durability"), ServiceState::Starting);
    separate_gate.finish.notify_one();
    let separate = starts.recv().await.unwrap();
    assert_eq!(
        (separate.agent(), separate.owner()),
        ("separate", second.node.instance())
    );
    assert_eq!(state(&second_host.0, "separate"), ServiceState::Ready);
    let chosen = assignment(&first.cluster, "durability").await;
    assert_eq!(
        (chosen.owner, chosen.epoch, chosen.live),
        (Some(projection.owner()), 1, true)
    );
    assert_eq!(evaluator.tick().await.unwrap().queued, 0);
    assert!(starts.try_recv().is_err());
    assert_same_placement(
        &companion_before,
        &assignment(&first.cluster, "projection").await,
    );
    assert_same_placement(&chosen, &assignment(&first.cluster, "durability").await);
    let effects: Vec<(String, Uuid)> =
        sqlx::query_as("SELECT agent,owner FROM effects ORDER BY agent")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        effects,
        [
            ("durability".into(), projection.owner()),
            ("projection".into(), projection.owner()),
            ("separate".into(), second.node.instance()),
        ]
    );
    stop(first_host).await;
    stop(second_host).await;
    assert!(first.cluster.members(1024).await.unwrap().is_empty());
    println!(
        "live companion preference beat ordinary load without bypassing the other agent's route allowlist"
    );
    println!(
        "both Hosts joined; existing companion fence and all three committed effects were preserved"
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn successor_evaluator_places_unfinished_named_work_after_incumbent_host_stops(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify(pool))
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn warmup_member_heartbeats_but_serving_member_gets_ordinary_vacancy(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify_warmup(pool))
        .await
        .unwrap();
}

async fn qualify_warmup(pool: PgPool) {
    const WARMUP_MIGRATION: i64 = 20261204010000;
    const NAMESPACE: &str = "warmup";
    let migrations = sqlx::migrate!("../postgres/migrations");
    let mut prior = sqlx::migrate!("../postgres/migrations");
    prior.migrations = std::borrow::Cow::Owned(
        migrations
            .iter()
            .filter(|migration| migration.version != WARMUP_MIGRATION)
            .cloned()
            .collect(),
    );
    prior.run(&pool).await.unwrap();
    let predecessors: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT version,checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap();
    sqlx::query(
        "CREATE TABLE effects(agent text, epoch bigint, owner uuid, PRIMARY KEY(agent,epoch))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = ClusterOptions::new(
        NAMESPACE,
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new("ordinary", "worker").unwrap(),
            AgentSpec::new("steady", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let serving = FixtureNode::new(&pool, &options, "serving-worker", &["worker"]).await;
    let steady = serving
        .cluster
        .acquire(&serving.node, "steady")
        .await
        .unwrap()
        .unwrap();
    let healthy = assignment(&serving.cluster, "steady").await;
    migrations.run(&pool).await.unwrap();
    let installed: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT version,checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap();
    let (incoming, preserved): (Vec<_>, Vec<_>) = installed
        .into_iter()
        .partition(|(version, _)| *version == WARMUP_MIGRATION);
    assert_eq!(preserved, predecessors);
    assert_eq!(incoming.len(), 1);
    println!(
        "applied only warm-up migration {WARMUP_MIGRATION} after {} current predecessors",
        predecessors.len()
    );
    assert_same_placement(&healthy, &assignment(&serving.cluster, "steady").await);
    assert_eq!(
        live_member(&serving.cluster, &serving.node).await.mode,
        MemberMode::Serving
    );
    let mut scope = Scope::enroll(serving.pool.begin().await.unwrap());
    scope
        .enforce_agent(&serving.cluster, &steady)
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();

    let leader = FixtureNode::new(&pool, &options, "leader", &["leader"]).await;
    let warming = FixtureNode::with_mode(
        &pool,
        &options,
        "warming",
        &["leader", "worker"],
        MemberMode::Warmup,
    )
    .await;
    let registrations = leader.cluster.recent_node_events(16).await.unwrap();
    for node in [&serving.node, &leader.node, &warming.node] {
        assert!(
            registrations
                .iter()
                .any(|event| event.instance == node.instance()
                    && event.kind == NodeEventKind::Registered)
        );
    }
    let (started, mut starts) = mpsc::unbounded_channel();
    let mut serving_host = Host::new(WAIT).unwrap();
    let mut warming_host = Host::new(WAIT).unwrap();
    let warmup_route = warming.startable(&mut warming_host, "ordinary", None, &started);
    let serving_route = serving.startable(&mut serving_host, "ordinary", None, &started);
    let serving_host = serving.spawn(serving_host);
    let warming_host = warming.spawn(warming_host);
    let mut evaluator = PostgresAgentPlacement::new(
        leader.cluster.clone(),
        leader.node.clone(),
        vec![warmup_route, serving_route],
    );
    let mut warming_pass =
        PostgresAgentPlacement::new(warming.cluster.clone(), warming.node.clone(), vec![]);
    let mut worker_pass =
        PostgresAgentPlacement::new(serving.cluster.clone(), serving.node.clone(), vec![]);

    let before = live_member(&leader.cluster, &warming.node).await;
    assert_eq!(before.mode, MemberMode::Warmup);
    assert_eq!(before.roles, ["leader", "worker"]);
    assert!(!warming_pass.tick().await.unwrap().leader);
    assert!(
        live_member(&leader.cluster, &warming.node)
            .await
            .heartbeat_at
            > before.heartbeat_at
    );
    assert!(!worker_pass.tick().await.unwrap().leader);
    assert!(
        assignment(&leader.cluster, LEADER_AGENT)
            .await
            .owner
            .is_none()
    );
    assert!(matches!(
        warming.cluster.acquire_leadership(&warming.node).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        serving.cluster.acquire_leadership(&serving.node).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        warming.cluster.acquire(&warming.node, "ordinary").await,
        Err(ClusterError::Invalid(_))
    ));

    let pass = evaluator.tick().await.unwrap();
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 1);
    let started = starts.recv().await.unwrap();
    assert_eq!(
        (started.agent(), started.owner(), started.epoch()),
        ("ordinary", serving.node.instance(), 1)
    );
    assert_eq!(state(&serving_host.0, "ordinary"), ServiceState::Ready);
    assert_eq!(state(&warming_host.0, "ordinary"), ServiceState::Starting);
    assert_eq!(evaluator.tick().await.unwrap().queued, 0);
    assert!(starts.try_recv().is_err());
    assert_same_placement(&healthy, &assignment(&leader.cluster, "steady").await);
    let effects: Vec<(String, i64, Uuid)> =
        sqlx::query_as("SELECT agent,epoch,owner FROM effects ORDER BY agent,epoch")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [("ordinary".into(), 1, serving.node.instance())]);
    println!(
        "retained pre-migration lease and registration events; warming member heartbeated but serving worker committed the fenced vacancy"
    );

    stop(serving_host).await;
    let denied = sqlx::query(
        "UPDATE raddle_cluster_agents SET owner=$1,epoch=epoch+1,lease_until=clock_timestamp()+interval '1 minute'
         WHERE namespace=$2 AND name='ordinary' AND owner IS NULL",
    ).bind(warming.node.instance()).bind(NAMESPACE).execute(&pool).await.unwrap_err();
    assert_eq!(
        denied.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
    assert!(
        assignment(&leader.cluster, "ordinary")
            .await
            .owner
            .is_none()
    );
    stop(warming_host).await;
    leader.cluster.leave(&leader.node).await.unwrap();
    assert!(leader.cluster.members(1024).await.unwrap().is_empty());
    println!(
        "historical SQL claim of the vacant job refused with 23514; both registered Hosts joined"
    );
}

async fn live_member(cluster: &Cluster, node: &Node) -> Member {
    cluster
        .members(1024)
        .await
        .unwrap()
        .into_iter()
        .find(|member| member.instance == node.instance())
        .unwrap()
}

async fn qualify(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE effects(agent text, epoch bigint, owner uuid, PRIMARY KEY(agent,epoch))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = ClusterOptions::new(
        "agents",
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new("pending", "worker").unwrap(),
            AgentSpec::new("recover", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let old = FixtureNode::new(&pool, &options, "incumbent", &["leader", "worker"]).await;
    let next = FixtureNode::new(&pool, &options, "successor", &["leader", "worker"]).await;
    let peer = FixtureNode::new(&pool, &options, "peer", &["worker"]).await;
    let (started, mut starts) = mpsc::unbounded_channel();
    let pending = Arc::new(StartGate::default());
    let mut old_host = Host::new(WAIT).unwrap();
    let mut next_host = Host::new(WAIT).unwrap();
    let mut peer_host = Host::new(WAIT).unwrap();
    let routes = vec![
        next.startable(&mut next_host, "pending", Some(pending.clone()), &started),
        old.startable(&mut old_host, "recover", None, &started),
        next.startable(&mut next_host, "recover", None, &started),
        peer.startable(&mut peer_host, "recover", None, &started),
    ];
    let mut incumbent =
        PostgresAgentPlacement::new(old.cluster.clone(), old.node.clone(), routes.clone());
    let mut successor =
        PostgresAgentPlacement::new(next.cluster.clone(), next.node.clone(), routes);
    let old_host = old.spawn(old_host);
    let next_host = next.spawn(next_host);
    let peer_host = peer.spawn(peer_host);

    let pass = incumbent.tick().await.unwrap();
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 2);
    pending.entered.notified().await;
    let initial = starts.recv().await.unwrap();
    assert_eq!(
        (initial.agent(), initial.owner(), initial.epoch()),
        ("recover", old.node.instance(), 1)
    );
    let granted = assignment(&next.cluster, "pending").await;
    assert_eq!(
        (granted.owner, granted.epoch, granted.live),
        (Some(next.node.instance()), 1, true)
    );
    assert_eq!(state(&next_host.0, "pending"), ServiceState::Starting);
    assert_eq!(state(&old_host.0, "recover"), ServiceState::Ready);
    let standby = successor.tick().await.unwrap();
    assert!(!standby.leader && standby.queued == 0 && standby.unconfirmed.is_empty());
    assert!(starts.try_recv().is_err());
    let previous_leader = assignment(&next.cluster, LEADER_AGENT).await;

    stop(old_host).await;
    assert!(
        !next
            .cluster
            .members(1024)
            .await
            .unwrap()
            .iter()
            .any(|member| member.instance == old.node.instance())
    );
    let released = assignment(&next.cluster, "recover").await;
    assert_eq!(
        (released.owner, released.epoch, released.live),
        (None, 1, false)
    );

    let pass = successor.tick().await.unwrap();
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 1);
    let leader = assignment(&next.cluster, LEADER_AGENT).await;
    assert_eq!(
        (leader.owner, leader.epoch, leader.live),
        (Some(next.node.instance()), previous_leader.epoch + 1, true)
    );
    let recovered = starts.recv().await.unwrap();
    assert_eq!(
        (recovered.agent(), recovered.owner(), recovered.epoch()),
        ("recover", peer.node.instance(), 2)
    );
    assert_eq!(state(&peer_host.0, "recover"), ServiceState::Ready);
    assert_eq!(state(&next_host.0, "pending"), ServiceState::Starting);
    assert_same_placement(&granted, &assignment(&next.cluster, "pending").await);
    let mut stale = Scope::enroll(pool.begin().await.unwrap());
    assert!(matches!(
        stale.enforce_agent(&next.cluster, &initial).await,
        Err(ClusterError::StaleLease)
    ));
    stale.rollback().await.unwrap();

    pending.finish.notify_one();
    let inherited = starts.recv().await.unwrap();
    assert_eq!(
        (inherited.agent(), inherited.owner(), inherited.epoch()),
        ("pending", next.node.instance(), 1)
    );
    assert_eq!(state(&next_host.0, "pending"), ServiceState::Ready);
    let pass = successor.tick().await.unwrap();
    assert!(pass.leader && pass.queued == 0 && pass.unconfirmed.is_empty());
    assert!(starts.try_recv().is_err());
    assert_same_placement(&granted, &assignment(&next.cluster, "pending").await);
    let committed: Vec<(String, i64, Uuid)> =
        sqlx::query_as("SELECT agent,epoch,owner FROM effects ORDER BY agent,epoch")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        committed,
        [
            ("pending".into(), 1, next.node.instance()),
            ("recover".into(), 1, old.node.instance()),
            ("recover".into(), 2, peer.node.instance()),
        ]
    );
    stop(next_host).await;
    stop(peer_host).await;
    assert!(next.cluster.members(1024).await.unwrap().is_empty());
    println!(
        "incumbent Host joined and departed; successor queued only the vacancy on the lower-load peer at epoch 2"
    );
    println!(
        "a live, unready START kept its original fence; stale work was fenced, later pass was idle, all hosts joined"
    );
}

async fn assignment(cluster: &Cluster, agent: &str) -> Assignment {
    cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == agent)
        .unwrap()
}

fn assert_same_placement(before: &Assignment, after: &Assignment) {
    assert_eq!(
        (before.owner, before.epoch, before.lease_until, before.live),
        (after.owner, after.epoch, after.lease_until, after.live)
    );
}

fn state(host: &HostHandle, service: &str) -> ServiceState {
    host.snapshot()
        .services
        .into_iter()
        .find(|status| status.name == service)
        .unwrap()
        .state
}

async fn stop((handle, task): (HostHandle, JoinHandle<()>)) {
    handle.shutdown();
    task.await.unwrap();
}

#[derive(Default)]
struct StartGate {
    entered: Notify,
    finish: Notify,
}

struct FixtureNode {
    pool: PgPool,
    cluster: Cluster,
    node: Node,
}

impl FixtureNode {
    async fn new(pool: &PgPool, options: &ClusterOptions, label: &str, roles: &[&str]) -> Self {
        Self::with_mode(pool, options, label, roles, MemberMode::Serving).await
    }

    async fn with_mode(
        pool: &PgPool,
        options: &ClusterOptions,
        label: &str,
        roles: &[&str],
        mode: MemberMode,
    ) -> Self {
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let cluster = Cluster::connect(pool.clone(), options.clone())
            .await
            .unwrap();
        let node = match mode {
            MemberMode::Serving => cluster.register(label, roles).await,
            MemberMode::Warmup => cluster.register_with_mode(label, roles, mode).await,
        }
        .unwrap();
        Self {
            pool,
            cluster,
            node,
        }
    }

    fn spawn(&self, host: Host) -> (HostHandle, JoinHandle<()>) {
        let handle = host.handle();
        let (cluster, node) = (self.cluster.clone(), self.node.clone());
        let task = tokio::spawn(async move {
            host.run().await.unwrap();
            cluster.leave(&node).await.unwrap();
        });
        (handle, task)
    }

    fn startable(
        &self,
        host: &mut Host,
        name: &str,
        gate: Option<Arc<StartGate>>,
        started: &mpsc::UnboundedSender<Lease>,
    ) -> PostgresAgentStart {
        let (pool, cluster, started) = (self.pool.clone(), self.cluster.clone(), started.clone());
        host.postgres_startable_agent(
            self.cluster.clone(),
            self.node.clone(),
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
                    sqlx::query("INSERT INTO effects VALUES($1,$2,$3)")
                        .bind(lease.agent())
                        .bind(lease.epoch())
                        .bind(lease.owner())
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
}
