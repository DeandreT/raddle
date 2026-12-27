//! Vacancy placement through the ordinary in-process Host START route.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, HostHandle, PostgresAgentPlacement, PostgresAgentStart, ServiceState};
use raddle_postgres::{
    Scope, Store,
    cluster::{
        AgentSpec, Assignment, Cluster, ClusterError, ClusterOptions, LEADER_AGENT, Lease, Member,
        MemberMode, Node, NodeEventKind, NodeIdentity,
    },
    events::{EventStream, ExpectedRevision},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[path = "postgres_agent_placement/cohort.rs"]
mod cohort;
#[path = "postgres_agent_placement/database_groups.rs"]
mod database_groups;
#[path = "postgres_agent_placement/node_restart.rs"]
mod node_restart;
#[path = "postgres_agent_placement/paused_cohort.rs"]
mod paused_cohort;
#[path = "postgres_agent_placement/projection_warmup.rs"]
mod projection_warmup;

#[derive(Deserialize, Serialize)]
struct AffinityEvent;
impl WireMessage for AffinityEvent {
    const NAME: &'static str = "test.affinity-projected";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn placement_keeps_offline_pins_vacant_and_routes_only_to_the_live_pin(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE effects(agent text, epoch bigint, owner uuid, PRIMARY KEY(agent,epoch))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = ClusterOptions::new(
        "stable-placement",
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new("work", "worker").unwrap(),
        ],
    )
    .unwrap();
    let leader = FixtureNode::new(&pool, &options, "leader", &["leader"]).await;
    let fallback = FixtureNode::new(&pool, &options, "fallback", &["worker"]).await;
    let logical_node = Uuid::new_v4();
    let identity = NodeIdentity::new(logical_node, "dbcontrol://pinned", "1.0").unwrap();
    let register = || {
        leader
            .cluster
            .register_identified(&identity, "pinned", &["worker"])
    };
    let offline = register().await.unwrap();
    leader.cluster.leave(&offline).await.unwrap();
    let leadership = leader
        .cluster
        .acquire_leadership(&leader.node)
        .await
        .unwrap()
        .unwrap();
    leader
        .cluster
        .set_agent_pin(&leadership, "work", Some(logical_node))
        .await
        .unwrap();
    // Leave the pin in place and allow the evaluator to acquire its own fence.
    leader.cluster.release(&leadership).await.unwrap();

    let (started, mut starts) = mpsc::unbounded_channel();
    let mut fallback_host = Host::new(WAIT).unwrap();
    let fallback_route = fallback.startable(&mut fallback_host, "work", None, &started);
    let fallback_host = fallback.spawn(fallback_host);
    let mut placement = PostgresAgentPlacement::new(
        leader.cluster.clone(),
        leader.node.clone(),
        vec![fallback_route],
    );
    placement.monitor_capacity(50, 80, |_| Some(0)).unwrap();
    let pass = placement.tick().await.unwrap();
    assert_eq!(pass.queued, 0);
    assert_eq!(
        pass.unplaced,
        vec![("work".to_owned(), raddle_host::UnplacedAgent::NoCapableNode)]
    );
    assert!(starts.try_recv().is_err());

    let target = FixtureNode {
        pool: pool.clone(),
        cluster: leader.cluster.clone(),
        node: register().await.unwrap(),
    };
    let mut target_host = Host::new(WAIT).unwrap();
    placement
        .register_route(target.startable(&mut target_host, "work", None, &started))
        .unwrap();
    let target_host = target.spawn(target_host);
    assert_eq!(placement.tick().await.unwrap().queued, 1);
    let lease = tokio::time::timeout(WAIT, starts.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.owner(), target.node.instance());
    assert_eq!(lease.epoch(), 1);
    assert!(starts.try_recv().is_err());
    stop(target_host).await;
    stop(fallback_host).await;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn overloaded_owner_sheds_one_joined_agent_per_pass_only_to_a_ready_destination(
    pool: PgPool,
) {
    use std::{collections::BTreeMap, sync::Mutex};

    sqlx::query(
        "CREATE TABLE effects(agent text, epoch bigint, owner uuid, PRIMARY KEY(agent,epoch))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let agents = ["first", "second"];
    let options = ClusterOptions::new(
        "capacity-shedding",
        &["leader", "worker"],
        agents
            .into_iter()
            .map(|name| AgentSpec::new(name, "worker").unwrap())
            .chain([AgentSpec::leader("leader").unwrap()])
            .collect(),
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let source = FixtureNode::new(&pool, &options, "source", &["leader", "worker"]).await;
    let target = FixtureNode::new(&pool, &options, "target", &["worker"]).await;
    let mut source_host = Host::new(WAIT).unwrap();
    source_host
        .cluster_service(
            "member-lifetime",
            raddle_host::RestartPolicy::NEVER,
            |mut context| async move {
                context.cancelled().await;
                Ok(())
            },
        )
        .unwrap();
    let mut target_host = Host::new(WAIT).unwrap();
    let (started, mut starts) = mpsc::unbounded_channel();
    let mut routes = Vec::new();
    for agent in agents {
        routes.push(source.startable(&mut source_host, agent, None, &started));
        routes.push(target.startable(&mut target_host, agent, None, &started));
    }
    let source_host = source.spawn(source_host);
    let target_host = target.spawn(target_host);
    let source_id = source.node.instance();
    let target_id = target.node.instance();
    let loads = Arc::new(Mutex::new(BTreeMap::from([(source_id, 10)])));
    let mut evaluator =
        PostgresAgentPlacement::new(source.cluster.clone(), source.node.clone(), routes);
    assert!(evaluator.shed_overloaded(1, WAIT).is_err());
    evaluator
        .monitor_capacity(50, 80, {
            let loads = loads.clone();
            move |node| loads.lock().unwrap().get(&node.instance()).copied()
        })
        .unwrap();
    assert!(evaluator.shed_overloaded(0, WAIT).is_err());
    evaluator.shed_overloaded(1, WAIT).unwrap();
    assert_eq!(evaluator.tick().await.unwrap().queued, 2);
    let mut originals = BTreeMap::new();
    for _ in agents {
        let lease = tokio::time::timeout(WAIT, starts.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!((lease.owner(), lease.epoch()), (source_id, 1));
        originals.insert(lease.agent().to_owned(), lease);
    }

    loads.lock().unwrap().insert(source_id, 90);
    assert_eq!(evaluator.tick().await.unwrap().shed, 0);
    loads.lock().unwrap().insert(target_id, 65);
    assert_eq!(evaluator.tick().await.unwrap().shed, 0);
    for agent in agents {
        assert_eq!(state(&source_host.0, agent), ServiceState::Ready);
    }
    assert!(starts.try_recv().is_err());

    loads.lock().unwrap().insert(target_id, 50);
    let first_pass = evaluator.tick().await.unwrap();
    assert_eq!(
        (first_pass.queued, first_pass.relocated, first_pass.shed),
        (1, 1, 1)
    );
    let first = tokio::time::timeout(WAIT, starts.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((first.owner(), first.epoch()), (target_id, 2));
    assert_eq!(state(&source_host.0, first.agent()), ServiceState::Stopped);
    let other = agents
        .into_iter()
        .find(|agent| *agent != first.agent())
        .unwrap();
    assert_eq!(state(&source_host.0, other), ServiceState::Ready);
    assert!(starts.try_recv().is_err());

    loads.lock().unwrap().insert(source_id, 65);
    assert_eq!(evaluator.tick().await.unwrap().shed, 0);
    assert_eq!(state(&source_host.0, other), ServiceState::Ready);
    loads.lock().unwrap().insert(source_id, 80);
    let next_pass = evaluator.tick().await.unwrap();
    assert_eq!(
        (next_pass.queued, next_pass.relocated, next_pass.shed),
        (1, 1, 1)
    );
    let second = tokio::time::timeout(WAIT, starts.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (second.agent(), second.owner(), second.epoch()),
        (other, target_id, 2)
    );
    assert_eq!(state(&source_host.0, other), ServiceState::Stopped);
    for original in originals.values() {
        assert!(matches!(
            source.cluster.renew(original).await,
            Err(ClusterError::StaleLease)
        ));
    }
    let effects: i64 = sqlx::query_scalar("SELECT count(*) FROM effects")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(effects, 4);
    stop(source_host).await;
    stop(target_host).await;
    assert!(source.cluster.members(1024).await.unwrap().is_empty());
    println!(
        "capacity shed one joined agent per pass; no move without headroom, and both source fences became stale"
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn monitored_capacity_distinguishes_missing_role_and_load_and_reopens_only_below_resume(
    pool: PgPool,
) {
    use raddle_host::UnplacedAgent;
    use std::{collections::BTreeMap, sync::Mutex};

    sqlx::query(
        "CREATE TABLE effects(agent text, epoch bigint, owner uuid, PRIMARY KEY(agent,epoch))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = ClusterOptions::new(
        "monitored-placement",
        &["leader", "worker", "isolated"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new("isolated-agent", "isolated").unwrap(),
            AgentSpec::new("maintenance", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let first = FixtureNode::new(&pool, &options, "controller", &["leader", "worker"]).await;
    let second = FixtureNode::new(&pool, &options, "standby", &["worker"]).await;
    let (started, mut starts) = mpsc::unbounded_channel();
    let mut first_host = Host::new(WAIT).unwrap();
    let mut second_host = Host::new(WAIT).unwrap();
    let routes = vec![
        first.startable(&mut first_host, "maintenance", None, &started),
        second.startable(&mut second_host, "maintenance", None, &started),
        first.startable(&mut first_host, "isolated-agent", None, &started),
    ];
    let first_host = first.spawn(first_host);
    let second_host = second.spawn(second_host);
    let loads = Arc::new(Mutex::new(BTreeMap::new()));
    let mut evaluator =
        PostgresAgentPlacement::new(first.cluster.clone(), first.node.clone(), routes);
    assert!(evaluator.monitor_capacity(80, 80, |_| Some(0)).is_err());
    evaluator
        .monitor_capacity(50, 80, {
            let loads = loads.clone();
            move |member| loads.lock().unwrap().get(&member.instance()).copied()
        })
        .unwrap();

    let missing = evaluator.tick().await.unwrap();
    assert_eq!(missing.queued, 0);
    assert_eq!(
        missing.unplaced,
        [
            ("isolated-agent".into(), UnplacedAgent::NoCapableNode),
            ("maintenance".into(), UnplacedAgent::MissingMonitor),
        ]
    );
    for load in [90, 65] {
        loads.lock().unwrap().insert(first.node.instance(), load);
        let waiting = evaluator.tick().await.unwrap();
        assert_eq!(waiting.queued, 0);
        assert_eq!(
            waiting.unplaced,
            [
                ("isolated-agent".into(), UnplacedAgent::NoCapableNode),
                ("maintenance".into(), UnplacedAgent::AwaitingCapacity),
            ]
        );
        assert!(starts.try_recv().is_err());
    }
    loads.lock().unwrap().insert(first.node.instance(), 50);
    let placed = evaluator.tick().await.unwrap();
    assert_eq!(placed.queued, 1);
    assert_eq!(
        placed.unplaced,
        [("isolated-agent".into(), UnplacedAgent::NoCapableNode)]
    );
    let owned = tokio::time::timeout(WAIT, starts.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((owned.owner(), owned.epoch()), (first.node.instance(), 1));
    assert_eq!(state(&first_host.0, "maintenance"), ServiceState::Ready);

    loads.lock().unwrap().insert(first.node.instance(), 95);
    assert_eq!(evaluator.tick().await.unwrap().queued, 0);
    assert_eq!(state(&first_host.0, "maintenance"), ServiceState::Ready);
    assert!(starts.try_recv().is_err());
    let committed: i64 = sqlx::query_scalar("SELECT count(*) FROM effects")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(committed, 1);
    stop(first_host).await;
    stop(second_host).await;
    assert!(first.cluster.members(1024).await.unwrap().is_empty());
    println!(
        "missing capability and monitor refused safely; overloaded admission stayed closed in the hysteresis band and opened once at the resume threshold"
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn stronger_store_affinity_waits_for_join_before_replacing_active_factory(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify_joined_relocation(pool))
        .await
        .unwrap();
}

async fn qualify_joined_relocation(pool: PgPool) {
    const STORE: &str = "orders";
    const MAINTENANCE: &str = "orders-maintenance";
    const PROJECTION: &str = "orders-projection";
    let options = ClusterOptions::new(
        "joined-relocation",
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new(MAINTENANCE, "worker").unwrap(),
            AgentSpec::new(PROJECTION, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let source = FixtureNode::new(&pool, &options, "source", &["leader", "worker"]).await;
    let destination = FixtureNode::new(&pool, &options, "destination", &["worker"]).await;
    let stream = EventStream::new(STORE, Uuid::new_v4(), "relocation-counter", 1).unwrap();
    let store = Store::new(pool.clone());
    let mut setup = store.begin().await.unwrap();
    for key in ["first", "second"] {
        setup
            .stage_idempotent(
                "relocation",
                STORE,
                key,
                &Envelope::encode(&AffinityEvent).unwrap(),
                &[],
            )
            .await
            .unwrap();
    }
    setup
        .append_messages(&stream, ExpectedRevision::NoStream, &[AffinityEvent])
        .await
        .unwrap();
    setup.commit(Utc::now()).await.unwrap();
    let cutoff: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT clock_timestamp() + interval '1 second'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let projecting = Arc::new(Notify::new());
    let lease = destination
        .cluster
        .acquire(&destination.node, PROJECTION)
        .await
        .unwrap()
        .unwrap();
    let mut source_host = Host::new(WAIT).unwrap();
    let mut destination_host = Host::new(WAIT).unwrap();
    // The evaluator lives on the source member. Joining its durability
    // factory must not also shut down and unregister the entire member.
    source_host
        .cluster_service(
            "member-lifetime",
            raddle_host::RestartPolicy::NEVER,
            |mut context| async move {
                context.cancelled().await;
                Ok(())
            },
        )
        .unwrap();
    destination_host
        .postgres_agent(destination.cluster.clone(), lease.clone(), {
            let (pool, cluster, projecting) = (
                destination.pool.clone(),
                destination.cluster.clone(),
                projecting.clone(),
            );
            move |mut context, lease| {
                let (pool, cluster, stream, projecting) = (
                    pool.clone(),
                    cluster.clone(),
                    stream.clone(),
                    projecting.clone(),
                );
                async move {
                    let mut scope = Scope::enroll(pool.begin().await.unwrap());
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    let progress = scope
                        .project_events(PROJECTION, &stream, 1, |_, _| Box::pin(async { Ok(()) }))
                        .await
                        .unwrap();
                    assert_eq!(progress.applied, 1);
                    scope.commit(Utc::now()).await.unwrap();
                    context.set_ready(true);
                    projecting.notify_one();
                    context.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let gate = Arc::new(StartGate::default());
    let (started, mut starts) = mpsc::unbounded_channel();
    let routes = [
        (&source, &mut source_host, Some(gate.clone())),
        (&destination, &mut destination_host, None),
    ]
    .map(|(node, host, exit)| {
        let (pool, cluster, started) = (node.pool.clone(), node.cluster.clone(), started.clone());
        host.postgres_startable_agent(
            node.cluster.clone(),
            node.node.clone(),
            MAINTENANCE,
            move |mut context, lease| {
                let (pool, cluster, started, exit) =
                    (pool.clone(), cluster.clone(), started.clone(), exit.clone());
                async move {
                    let mut scope = Scope::enroll(pool.begin().await.unwrap());
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    let pruned = scope.prune_idempotency(STORE, cutoff, 1).await.unwrap();
                    scope.commit(Utc::now()).await.unwrap();
                    context.set_ready(true);
                    started.send((lease, pruned)).unwrap();
                    context.cancelled().await;
                    if let Some(exit) = exit {
                        exit.entered.notify_one();
                        exit.finish.notified().await;
                    }
                    Ok(())
                }
            },
        )
        .unwrap()
    });
    let mut evaluator =
        PostgresAgentPlacement::new(source.cluster.clone(), source.node.clone(), routes.into());
    evaluator
        .prefer_projection_store(MAINTENANCE, STORE)
        .unwrap();
    evaluator
        .relocate_for_projection_store(MAINTENANCE, Duration::from_secs(1))
        .unwrap();
    let source_host = source.spawn(source_host);
    let destination_host = destination.spawn(destination_host);
    projecting.notified().await;
    let first_pass = evaluator.tick().await.unwrap();
    assert_eq!((first_pass.queued, first_pass.relocated), (1, 0));
    let (first, pruned) = starts.recv().await.unwrap();
    assert_eq!(
        (first.owner(), first.epoch(), pruned),
        (source.node.instance(), 1, 1)
    );
    let tied = evaluator.tick().await.unwrap();
    assert_eq!((tied.queued, tied.relocated), (0, 0));
    assert!(tied.relocation_unconfirmed.is_empty());
    evaluator
        .register_projection_store(PROJECTION, STORE)
        .unwrap();
    // A pending return of the projection to the source removes the incentive
    // to stop maintenance, even though the projection lease is at destination.
    let planned = evaluator
        .tick_with_projection_plan(&[(PROJECTION, &source.node)])
        .await
        .unwrap();
    assert_eq!((planned.queued, planned.relocated), (0, 0));
    assert!(planned.relocation_unconfirmed.is_empty());
    assert_eq!(state(&source_host.0, MAINTENANCE), ServiceState::Ready);
    // Without a plan the live projection counts again, including the join gate.
    let blocked = evaluator.tick().await.unwrap();
    gate.entered.notified().await;
    assert_eq!((blocked.queued, blocked.relocated), (0, 0));
    assert!(matches!(
        blocked.relocation_unconfirmed.as_slice(),
        [(_, raddle_host::PostgresAgentStopError::Unconfirmed)]
    ));
    let assignment = source
        .cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == MAINTENANCE)
        .unwrap();
    assert_eq!(
        (assignment.live, assignment.owner, assignment.epoch),
        (true, Some(first.owner()), first.epoch())
    );
    assert_eq!(
        state(&destination_host.0, MAINTENANCE),
        ServiceState::Starting
    );
    assert!(starts.try_recv().is_err());
    let retained: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_idempotency WHERE tenant=$1")
            .bind(STORE)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(retained, 1);

    gate.finish.notify_one();
    let moved = evaluator.tick().await.unwrap();
    assert_eq!((moved.queued, moved.relocated), (1, 1));
    assert!(moved.relocation_unconfirmed.is_empty());
    let (successor, pruned) = starts.recv().await.unwrap();
    assert_eq!(
        (successor.owner(), successor.epoch(), pruned),
        (destination.node.instance(), 2, 1)
    );
    assert_eq!(state(&source_host.0, MAINTENANCE), ServiceState::Stopped);
    let retained: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_idempotency WHERE tenant=$1")
            .bind(STORE)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(retained, 0);
    assert!(matches!(
        source.cluster.renew(&first).await,
        Err(ClusterError::StaleLease)
    ));
    let assignment = destination
        .cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == PROJECTION)
        .unwrap();
    assert_eq!(
        (assignment.owner, assignment.epoch),
        (Some(lease.owner()), lease.epoch())
    );
    assert_eq!(evaluator.tick().await.unwrap().relocated, 0);
    assert!(starts.try_recv().is_err());
    stop(source_host).await;
    stop(destination_host).await;
    assert!(destination.cluster.members(1024).await.unwrap().is_empty());
    println!(
        "equal affinity retained epoch 1; unconfirmed source still held its fence; joined source preceded epoch 2 and the second fenced retention"
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn durability_follows_the_planned_projection_without_transferring_its_lease(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE effects(agent text, epoch bigint, owner uuid, PRIMARY KEY(agent,epoch))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = ClusterOptions::new(
        "planned-affinity",
        &["worker"],
        ["projection", "durability", "extra-a", "extra-b"]
            .into_iter()
            .map(|name| AgentSpec::new(name, "worker").unwrap())
            .chain([AgentSpec::leader("worker").unwrap()])
            .collect(),
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let first = FixtureNode::new(&pool, &options, "first", &["worker"]).await;
    let second = FixtureNode::new(&pool, &options, "second", &["worker"]).await;
    // Both the committed projection and lower load favor first. Only the
    // desired placement favors second, which has no projection lease yet.
    for (member, agent) in [
        (&first, "projection"),
        (&second, "extra-a"),
        (&second, "extra-b"),
    ] {
        member
            .cluster
            .acquire(&member.node, agent)
            .await
            .unwrap()
            .unwrap();
    }
    let before = assignment(&first.cluster, "projection").await;
    let (started, mut starts) = mpsc::unbounded_channel();
    let mut first_host = Host::new(WAIT).unwrap();
    let mut second_host = Host::new(WAIT).unwrap();
    let routes = vec![
        first.startable(&mut first_host, "durability", None, &started),
        second.startable(&mut second_host, "durability", None, &started),
    ];
    let mut evaluator =
        PostgresAgentPlacement::new(first.cluster.clone(), first.node.clone(), routes);
    evaluator
        .register_projection_store("projection", "orders")
        .unwrap();
    evaluator
        .prefer_projection_store("durability", "orders")
        .unwrap();
    let first_host = first.spawn(first_host);
    let second_host = second.spawn(second_host);
    let vote = ("projection", &second.node);
    assert!(matches!(
        evaluator.tick_with_projection_plan(&[vote, vote]).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(!assignment(&first.cluster, "durability").await.live);
    let pass = evaluator.tick_with_projection_plan(&[vote]).await.unwrap();
    assert_eq!((pass.queued, pass.relocated), (1, 0));
    let lease = tokio::time::timeout(WAIT, starts.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((lease.owner(), lease.epoch()), (second.node.instance(), 1));
    assert_same_placement(&before, &assignment(&first.cluster, "projection").await);
    assert_eq!(evaluator.tick().await.unwrap().queued, 0);
    assert!(starts.try_recv().is_err());
    stop(first_host).await;
    stop(second_host).await;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn store_affinity_counts_matching_live_projections_before_load(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(60), qualify_store_affinity(pool))
        .await
        .unwrap();
}

async fn qualify_store_affinity(pool: PgPool) {
    const TARGET: &str = "orders";
    const OTHER: &str = "inventory";
    const MAINTENANCE: &str = "orders-maintenance";
    let options = ClusterOptions::new(
        "store-affinity",
        &["worker"],
        [
            "orders-a",
            "orders-b",
            "orders-c",
            "inventory-a",
            "inventory-b",
            MAINTENANCE,
            "extra-load",
        ]
        .into_iter()
        .map(|agent| AgentSpec::new(agent, "worker").unwrap())
        .chain([AgentSpec::leader("worker").unwrap()])
        .collect(),
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let first = FixtureNode::new(&pool, &options, "first", &["worker"]).await;
    let second = FixtureNode::new(&pool, &options, "second", &["worker"]).await;
    let store = Store::new(pool.clone());
    let mut setup = store.begin().await.unwrap();
    for tenant in [TARGET, OTHER] {
        setup
            .stage_idempotent(
                "qualify",
                tenant,
                "retention",
                &Envelope::encode(&AffinityEvent).unwrap(),
                &[],
            )
            .await
            .unwrap();
    }
    setup.commit(Utc::now()).await.unwrap();
    let cutoff: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT clock_timestamp() + interval '1 second'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut first_host = Host::new(WAIT).unwrap();
    let mut second_host = Host::new(WAIT).unwrap();
    let mut projections = Vec::new();
    for (member, host, jobs) in [
        (
            &first,
            &mut first_host,
            [
                ("orders-a", TARGET),
                ("inventory-a", OTHER),
                ("inventory-b", OTHER),
            ],
        ),
        (
            &second,
            &mut second_host,
            [
                ("orders-b", TARGET),
                ("orders-c", TARGET),
                ("extra-load", OTHER),
            ],
        ),
    ] {
        for (agent, tenant) in jobs {
            let stream = EventStream::new(tenant, Uuid::new_v4(), "affinity-counter", 1).unwrap();
            let mut seed = store.begin().await.unwrap();
            seed.append_messages(&stream, ExpectedRevision::NoStream, &[AffinityEvent])
                .await
                .unwrap();
            seed.commit(Utc::now()).await.unwrap();
            let lease = member
                .cluster
                .acquire(&member.node, agent)
                .await
                .unwrap()
                .unwrap();
            let gate = Arc::new(StartGate::default());
            let committed = Arc::new(Notify::new());
            host.postgres_agent(member.cluster.clone(), lease, {
                let (pool, cluster) = (member.pool.clone(), member.cluster.clone());
                let (gate, committed) = (gate.clone(), committed.clone());
                move |mut context, lease| {
                    let (pool, cluster, stream) = (pool.clone(), cluster.clone(), stream.clone());
                    let (gate, committed) = (gate.clone(), committed.clone());
                    async move {
                        gate.entered.notify_one();
                        tokio::select! {
                            _ = context.cancelled() => return Ok(()),
                            _ = gate.finish.notified() => {}
                        }
                        let mut scope = Scope::enroll(pool.begin().await.unwrap());
                        scope.enforce_agent(&cluster, &lease).await.unwrap();
                        let progress = scope
                            .project_events(agent, &stream, 1, |event, _| {
                                Box::pin(async move {
                                    assert_eq!(event.revision, 1);
                                    Ok(())
                                })
                            })
                            .await
                            .unwrap();
                        assert_eq!(progress.applied, 1);
                        scope.commit(Utc::now()).await.unwrap();
                        context.set_ready(true);
                        committed.notify_one();
                        context.cancelled().await;
                        Ok(())
                    }
                }
            })
            .unwrap();
            projections.push((agent, gate, committed));
        }
    }
    let (started, mut starts) = mpsc::unbounded_channel();
    let routes = [(&first, &mut first_host), (&second, &mut second_host)].map(|(member, host)| {
        let (pool, cluster, started) =
            (member.pool.clone(), member.cluster.clone(), started.clone());
        host.postgres_startable_agent(
            member.cluster.clone(),
            member.node.clone(),
            MAINTENANCE,
            move |mut context, lease| {
                let (pool, cluster, started) = (pool.clone(), cluster.clone(), started.clone());
                async move {
                    let mut scope = Scope::enroll(pool.begin().await.unwrap());
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    let pruned = scope.prune_idempotency(TARGET, cutoff, 1).await.unwrap();
                    scope.commit(Utc::now()).await.unwrap();
                    context.set_ready(true);
                    started.send((lease, pruned)).unwrap();
                    context.cancelled().await;
                    Ok(())
                }
            },
        )
        .unwrap()
    });
    let mut evaluator =
        PostgresAgentPlacement::new(first.cluster.clone(), first.node.clone(), routes.into());
    for agent in ["orders-a", "orders-b", "orders-c"] {
        evaluator.register_projection_store(agent, TARGET).unwrap();
    }
    for agent in ["inventory-a", "inventory-b"] {
        evaluator.register_projection_store(agent, OTHER).unwrap();
    }
    evaluator
        .prefer_projection_store(MAINTENANCE, TARGET)
        .unwrap();
    let first_host = first.spawn(first_host);
    let second_host = second.spawn(second_host);
    // Wait for every startup renewal before any scope takes the fail-fast
    // namespace fence. Then execute one fenced projection at a time.
    for (_, gate, _) in &projections {
        tokio::time::timeout(WAIT, gate.entered.notified())
            .await
            .unwrap();
    }
    let mut pending = None;
    for (agent, gate, committed) in projections {
        if agent == "orders-c" {
            pending = Some((gate, committed));
        } else {
            gate.finish.notify_one();
            committed.notified().await;
        }
    }
    let checkpoints: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_event_checkpoints WHERE revision=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(checkpoints, 5);
    assert_eq!(state(&second_host.0, "orders-c"), ServiceState::Starting);
    let before = first.cluster.assignments(256).await.unwrap();
    let pass = evaluator.tick().await.unwrap();
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 1);
    let (lease, pruned) = starts.recv().await.unwrap();
    assert_eq!(
        (lease.owner(), lease.epoch(), pruned),
        (second.node.instance(), 1, 1)
    );
    assert_eq!(state(&first_host.0, MAINTENANCE), ServiceState::Starting);
    let retained: Vec<String> =
        sqlx::query_scalar("SELECT tenant FROM raddle_idempotency ORDER BY tenant")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(retained, [OTHER]);
    let (gate, committed) = pending.unwrap();
    gate.finish.notify_one();
    committed.notified().await;
    assert_eq!(evaluator.tick().await.unwrap().queued, 0);
    assert!(starts.try_recv().is_err());
    let after = first.cluster.assignments(256).await.unwrap();
    for original in before
        .iter()
        .filter(|row| row.live && row.agent != LEADER_AGENT)
    {
        assert_same_placement(
            original,
            after
                .iter()
                .find(|row| row.agent == original.agent)
                .unwrap(),
        );
    }
    stop(first_host).await;
    stop(second_host).await;
    assert!(first.cluster.members(1024).await.unwrap().is_empty());
    println!(
        "matching live projections counted 2:1 despite equal total load and one unready factory; only the selected tenant's fenced retention committed"
    );
}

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

const PROJECTION_WARMUP: i64 = 20261207100000;

fn migrations_before(version: i64) -> sqlx::migrate::Migrator {
    let catalog = Store::migration_catalog();
    let end = catalog.partition_point(|m| m.version < version);
    sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Borrowed(&catalog[..end]),
        ..sqlx::migrate::Migrator::DEFAULT
    }
}

async fn migrate_to_current(pool: &PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    let installed: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT version, checksum FROM _sqlx_migrations WHERE success ORDER BY version",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let expected: Vec<_> = Store::migration_catalog()
        .iter()
        .filter(|m| !m.migration_type.is_down_migration())
        .map(|m| (m.version, m.checksum.to_vec()))
        .collect();
    assert_eq!(installed, expected);
}

async fn qualify_warmup(pool: PgPool) {
    const WARMUP_MIGRATION: i64 = 20261204010000;
    const NAMESPACE: &str = "warmup";
    // Keep the pin columns used by assignments, but defer the projection
    // migration that replaces the function this upgrade must create.
    let mut prior = migrations_before(PROJECTION_WARMUP);
    prior
        .migrations
        .to_mut()
        .retain(|m| m.version != WARMUP_MIGRATION);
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
    migrations_before(PROJECTION_WARMUP)
        .run(&pool)
        .await
        .unwrap();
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
        "applied only warm-up migration {WARMUP_MIGRATION} after {} predecessors",
        predecessors.len()
    );
    assert_same_placement(&healthy, &assignment(&serving.cluster, "steady").await);
    migrate_to_current(&pool).await;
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
                    // Two starts in one placement pass share the namespace
                    // lock. Retry fail-fast contention in a fresh transaction.
                    let mut scope = tokio::time::timeout(WAIT, async {
                        loop {
                            let mut scope = Scope::enroll(pool.begin().await.unwrap());
                            match scope.enforce_agent(&cluster, &lease).await {
                                Ok(()) => break scope,
                                Err(ClusterError::Database(sqlx::Error::Database(error)))
                                    if error.code().as_deref() == Some("55P03") =>
                                {
                                    scope.rollback().await.unwrap();
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                                Err(error) => panic!("unexpected agent fence error: {error}"),
                            }
                        }
                    })
                    .await
                    .unwrap();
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
