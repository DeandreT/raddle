//! Vacancy placement through the ordinary in-process Host START route.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle_host::{Host, HostHandle, PostgresAgentPlacement, PostgresAgentStart, ServiceState};
use raddle_postgres::{
    Scope,
    cluster::{
        AgentSpec, Assignment, Cluster, ClusterError, ClusterOptions, LEADER_AGENT, Lease, Node,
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
async fn successor_evaluator_places_unfinished_named_work_after_incumbent_host_stops(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify(pool))
        .await
        .unwrap();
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
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let cluster = Cluster::connect(pool.clone(), options.clone())
            .await
            .unwrap();
        let node = cluster.register(label, roles).await.unwrap();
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
