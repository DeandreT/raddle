//! The registered evaluator fills named work after graceful leader shutdown.
#![cfg(feature = "postgres-agent-grpc")]
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{RuntimeBuilder, wire::WireMessage};
use raddle_grpc::{AuthenticationError, ClientError, GrpcBuilder, GrpcClient, Principal};
use raddle_host::{
    Host, HostHandle, PostgresAgentPlacement, PostgresAgentPlacementPass, PostgresStartEndpoint,
    RemotePostgresAgentStart, RestartPolicy, ServiceFailure, ServiceState, StartPostgresAgent,
};
use raddle_postgres::{
    Scope, Store,
    cluster::{
        AgentSpec, Assignment, Cluster, ClusterError, ClusterOptions, Lease, MemberMode, Node,
    },
    events::{EventStream, ExpectedRevision},
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify, mpsc, oneshot},
    task::JoinHandle,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code,
    transport::{Endpoint, Server},
};
use uuid::Uuid;

const NAMESPACE: &str = "agents";
const PERMISSION: &str = "postgres-agent.start";

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn store_affinity_counts_matching_live_projections_before_load(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(75), qualify_store_affinity(pool))
        .await
        .unwrap();
}

async fn qualify_store_affinity(pool: PgPool) {
    const TARGET: &str = "orders";
    const OTHER: &str = "inventory";
    const MAINTENANCE: &str = "orders-maintenance";
    // Keep both declared store workloads in the coordinator database so
    // every checkpoint and retention mutation shares its lease transaction.
    // These fixture tenants model isolated stores; not cross-database fencing.
    let options = ClusterOptions::new(
        NAMESPACE,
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
        .map(|name| AgentSpec::new(name, "worker").unwrap())
        .chain([AgentSpec::leader("worker").unwrap()])
        .collect(),
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(10),
    )
    .unwrap();
    let first = FixtureNode::new(&pool, &options, "first", &["worker"]).await;
    let second = FixtureNode::new(&pool, &options, "second", &["worker"]).await;
    let credentials =
        [first.node.instance(), second.node.instance()].map(|member| (Uuid::new_v4(), member));
    let store = Store::new(pool.clone());
    let mut setup = store.begin().await.unwrap();
    for tenant in [TARGET, OTHER] {
        setup
            .stage_idempotent(
                "qualify",
                tenant,
                "retain-until-maintenance",
                &raddle::wire::Envelope::encode(&AffinityEvent).unwrap(),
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
    let mut first_host = Host::new(Duration::from_secs(10)).unwrap();
    let mut second_host = Host::new(Duration::from_secs(10)).unwrap();
    let projections = [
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
    ];
    let mut completions = Vec::new();
    for (member, host, work) in projections {
        for (agent, tenant) in work {
            let stream = EventStream::new(tenant, Uuid::new_v4(), "affinity-counter", 1).unwrap();
            let mut seed = store.begin().await.unwrap();
            seed.append_messages(&stream, ExpectedRevision::NoStream, &[AffinityEvent])
                .await
                .unwrap();
            seed.commit(Utc::now()).await.unwrap();
            completions.push(register_projection(host, member, agent, stream).await);
        }
    }
    let (started, mut starts) = mpsc::unbounded_channel();
    let first_route = register_maintenance(
        &mut first_host,
        &first,
        MAINTENANCE,
        TARGET,
        cutoff,
        &started,
    );
    let second_route = register_maintenance(
        &mut second_host,
        &second,
        MAINTENANCE,
        TARGET,
        cutoff,
        &started,
    );
    let first_client = start_endpoint(&mut first_host, &credentials, vec![first_route]).await;
    let second_client = start_endpoint(&mut second_host, &credentials, vec![second_route]).await;
    let mut evaluator = PostgresAgentPlacement::new(
        first.cluster.clone(),
        first.node.clone(),
        vec![
            RemotePostgresAgentStart::new(first.node.instance(), MAINTENANCE, first_client),
            RemotePostgresAgentStart::new(second.node.instance(), MAINTENANCE, second_client),
        ],
    );
    for agent in ["orders-a", "orders-b", "orders-c"] {
        evaluator.register_projection_store(agent, TARGET).unwrap();
    }
    for agent in ["inventory-a", "inventory-b"] {
        evaluator.register_projection_store(agent, OTHER).unwrap();
    }
    evaluator
        .prefer_projection_store(MAINTENANCE, TARGET)
        .unwrap();
    let ticks = register_evaluator(&mut first_host, evaluator);
    let first_host = first.spawn(first_host);
    let second_host = second.spawn(second_host);

    // Keep orders-c gated through placement: its committed lease counts
    // even though the task has not projected an event yet.
    for (_, _, entered, _) in &mut completions {
        entered.await.unwrap();
    }
    let mut pending = None;
    for (agent, resume, _, completed) in completions {
        if agent == "orders-c" {
            pending = Some((resume, completed));
        } else {
            resume.notify_one();
            completed.await.unwrap();
        }
    }
    let checkpoints: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_event_checkpoints WHERE revision=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(checkpoints, 5);
    assert_eq!(second_host.state("orders-c"), ServiceState::Starting);
    let before = first.cluster.assignments(256).await.unwrap();
    let owned = |agent: &str, owner: Uuid| {
        before
            .iter()
            .any(|row| row.agent == agent && row.live && row.owner == Some(owner))
    };
    for agent in ["orders-a", "inventory-a", "inventory-b"] {
        assert!(owned(agent, first.node.instance()));
    }
    for agent in ["orders-b", "orders-c", "extra-load"] {
        assert!(owned(agent, second.node.instance()));
    }
    assert!(!assignment(&first.cluster, MAINTENANCE).await.live);

    let pass = tick(&ticks, credentials[0].0).await;
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 1);
    let (lease, pruned) = starts.recv().await.unwrap();
    assert_eq!(
        (lease.owner(), lease.epoch(), pruned),
        (second.node.instance(), 1, 1)
    );
    assert_eq!(second_host.state(MAINTENANCE), ServiceState::Ready);
    assert_eq!(first_host.state(MAINTENANCE), ServiceState::Starting);
    let placed = assignment(&first.cluster, MAINTENANCE).await;
    assert_eq!(
        (placed.owner, placed.epoch, placed.live),
        (Some(lease.owner()), 1, true)
    );
    let retained: Vec<String> =
        sqlx::query_scalar("SELECT tenant FROM raddle_idempotency ORDER BY tenant")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(retained, [OTHER]);
    eprintln!(
        "orders counts 2:1 beat the first-listed global-load tie and inventory's two unrelated votes; the selected owner committed scoped idempotency retention for orders only"
    );

    let (resume, completed) = pending.unwrap();
    resume.notify_one();
    completed.await.unwrap();
    let pass = tick(&ticks, credentials[0].0).await;
    assert_eq!(pass.queued, 0);
    assert!(pass.unconfirmed.is_empty() && starts.try_recv().is_err());
    let after = first.cluster.assignments(256).await.unwrap();
    for original in before
        .iter()
        .filter(|row| row.live && row.agent != "_leader")
    {
        assert_same_placement(
            original,
            after
                .iter()
                .find(|row| row.agent == original.agent)
                .unwrap(),
        );
    }
    assert_same_placement(&placed, &assignment(&first.cluster, MAINTENANCE).await);
    eprintln!(
        "the gated orders projection's live lease counted before readiness; its later checkpoint committed and the next pass left every live lease in place"
    );
    first_host.stop().await;
    second_host.stop().await;
    assert!(first.cluster.members(1024).await.unwrap().is_empty());
    first.pool.close().await;
    second.pool.close().await;
    eprintln!("both hosts joined, members departed and independent pools closed");
}

#[derive(serde::Serialize, serde::Deserialize)]
struct AffinityEvent;

impl WireMessage for AffinityEvent {
    const NAME: &'static str = "affinity.counted";
    const VERSION: u32 = 1;
}

async fn register_projection(
    host: &mut Host,
    member: &FixtureNode,
    agent: &'static str,
    stream: EventStream,
) -> (
    &'static str,
    Arc<Notify>,
    oneshot::Receiver<()>,
    oneshot::Receiver<()>,
) {
    let lease = member
        .cluster
        .acquire(&member.node, agent)
        .await
        .unwrap()
        .unwrap();
    let resume = Arc::new(Notify::new());
    let (enter, entered) = oneshot::channel();
    let (complete, completed) = oneshot::channel();
    let signals = Arc::new(Mutex::new(Some((enter, complete))));
    host.postgres_agent(member.cluster.clone(), lease, {
        let (pool, cluster, resume) = (member.pool.clone(), member.cluster.clone(), resume.clone());
        move |mut context, lease| {
            let (pool, cluster, stream) = (pool.clone(), cluster.clone(), stream.clone());
            let (resume, signals) = (resume.clone(), signals.clone());
            async move {
                let (enter, complete) = signals.lock().await.take().unwrap();
                enter.send(()).unwrap();
                tokio::select! {
                    _ = context.cancelled() => return Ok(()),
                    _ = resume.notified() => {}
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
                assert_eq!((progress.revision, progress.applied), (1, 1));
                scope.commit(Utc::now()).await.unwrap();
                context.set_ready(true);
                complete.send(()).unwrap();
                context.cancelled().await;
                Ok(())
            }
        }
    })
    .unwrap();
    (agent, resume, entered, completed)
}

fn register_maintenance(
    host: &mut Host,
    member: &FixtureNode,
    agent: &str,
    tenant: &'static str,
    cutoff: chrono::DateTime<Utc>,
    started: &mpsc::UnboundedSender<(Lease, u64)>,
) -> raddle_host::PostgresAgentStart {
    let (pool, cluster, started) = (member.pool.clone(), member.cluster.clone(), started.clone());
    host.postgres_startable_agent(
        member.cluster.clone(),
        member.node.clone(),
        agent,
        move |mut context, lease| {
            let (pool, cluster, started) = (pool.clone(), cluster.clone(), started.clone());
            async move {
                let mut scope = Scope::enroll(pool.begin().await.unwrap());
                scope.enforce_agent(&cluster, &lease).await.unwrap();
                let pruned = scope.prune_idempotency(tenant, cutoff, 1).await.unwrap();
                scope.commit(Utc::now()).await.unwrap();
                context.set_ready(true);
                started.send((lease, pruned)).unwrap();
                context.cancelled().await;
                Ok(())
            }
        },
    )
    .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn successor_evaluator_places_unfinished_named_work_after_incumbent_host_stops(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(75), qualify(pool))
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn warmup_member_heartbeats_but_serving_member_gets_ordinary_vacancy(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(75), qualify_warmup(pool))
        .await
        .unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn vacancy_prefers_live_companion_over_less_loaded_eligible_member(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(75), qualify_affinity(pool))
        .await
        .unwrap();
}

async fn qualify_affinity(pool: PgPool) {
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
            AgentSpec::new("projection", "worker").unwrap(),
            AgentSpec::new("durability", "worker").unwrap(),
            AgentSpec::new("separate", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(10),
    )
    .unwrap();
    let a = FixtureNode::new(&pool, &options, "worker-a", &["leader", "worker"]).await;
    let b = FixtureNode::new(&pool, &options, "worker-b", &["leader", "worker"]).await;
    let (left, right) = tokio::join!(
        a.cluster.acquire(&a.node, "projection"),
        b.cluster.acquire(&b.node, "projection"),
    );
    let (first, second, companion) = match (left.unwrap(), right.unwrap()) {
        (Some(lease), None) => (a, b, lease),
        (None, Some(lease)) => (b, a, lease),
        _ => panic!("ordinary acquisition must produce exactly one companion owner"),
    };
    let credentials =
        [first.node.instance(), second.node.instance()].map(|member| (Uuid::new_v4(), member));
    let (started, mut starts) = mpsc::unbounded_channel();
    let durability_gate = Arc::new(StartGate::default());
    let separate_gate = Arc::new(StartGate::default());
    let mut first_host = Host::new(Duration::from_secs(10)).unwrap();
    let first_client = first
        .endpoint(
            &mut first_host,
            &credentials,
            &[("durability", Some(durability_gate.clone()))],
            &started,
        )
        .await;
    let mut second_host = Host::new(Duration::from_secs(10)).unwrap();
    let second_client = second
        .endpoint(
            &mut second_host,
            &credentials,
            &[
                ("durability", Some(durability_gate.clone())),
                ("separate", Some(separate_gate.clone())),
            ],
            &started,
        )
        .await;
    first_host
        .postgres_agent(first.cluster.clone(), companion, {
            let (pool, cluster, started) =
                (first.pool.clone(), first.cluster.clone(), started.clone());
            move |mut context, lease| {
                let (pool, cluster, started) = (pool.clone(), cluster.clone(), started.clone());
                async move {
                    commit_effect(&pool, &cluster, &lease).await;
                    context.set_ready(true);
                    started.send(lease).unwrap();
                    context.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let mut evaluator = PostgresAgentPlacement::new(
        first.cluster.clone(),
        first.node.clone(),
        vec![
            RemotePostgresAgentStart::new(
                second.node.instance(),
                "durability",
                second_client.clone(),
            ),
            RemotePostgresAgentStart::new(first.node.instance(), "durability", first_client),
            RemotePostgresAgentStart::new(second.node.instance(), "separate", second_client),
        ],
    );
    evaluator
        .prefer_companion("durability", "projection")
        .unwrap();
    evaluator
        .prefer_companion("separate", "projection")
        .unwrap();
    let ticks = register_evaluator(&mut first_host, evaluator);
    let first_host = first.spawn(first_host);
    let second_host = second.spawn(second_host);

    // The existing companion is real hosted work. The vacant destination
    // is chosen by the evaluator, with both factories registered.
    let projection = starts.recv().await.unwrap();
    assert_eq!(
        (projection.agent(), projection.owner()),
        ("projection", first.node.instance())
    );
    let companion_before = assignment(&first.cluster, "projection").await;
    assert!(companion_before.live);
    assert!(!assignment(&first.cluster, "durability").await.live);
    assert!(starts.try_recv().is_err());
    assert_eq!(first_host.state("projection"), ServiceState::Ready);
    eprintln!(
        "the existing companion committed before evaluating the vacancy; both destination factories were registered"
    );
    let pass = tick(&ticks, credentials[0].0).await;
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 2);
    // Business scopes intentionally fail fast on namespace lock overlap.
    // Open their gates after dispatch, then let each actual task commit.
    durability_gate.entered.notified().await;
    separate_gate.entered.notified().await;
    durability_gate.finish.notify_one();
    let durability = starts.recv().await.unwrap();
    assert_eq!(
        (durability.agent(), durability.owner(), durability.epoch()),
        ("durability", projection.owner(), 1)
    );
    assert_eq!(first_host.state("durability"), ServiceState::Ready);
    assert_eq!(second_host.state("durability"), ServiceState::Starting);
    separate_gate.finish.notify_one();
    let separate = starts.recv().await.unwrap();
    assert_eq!(
        (separate.agent(), separate.owner()),
        ("separate", second.node.instance())
    );
    assert_eq!(second_host.state("separate"), ServiceState::Ready);
    let chosen = assignment(&first.cluster, "durability").await;
    assert_eq!(
        (chosen.owner, chosen.epoch, chosen.live),
        (Some(projection.owner()), 1, true)
    );
    assert_eq!(tick(&ticks, credentials[0].0).await.queued, 0);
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
    eprintln!(
        "affinity beat load for the vacancy with two eligible routes, but did not bypass the separate agent's route allowlist; all fenced writes committed and the repeat pass was idle"
    );

    first_host.stop().await;
    second_host.stop().await;
    assert!(first.cluster.members(1024).await.unwrap().is_empty());
    first.pool.close().await;
    second.pool.close().await;
    eprintln!("both hosts joined, members departed and independent pools closed");
}

async fn qualify_warmup(pool: PgPool) {
    const WARMUP_MIGRATION: i64 = 20261204010000;
    let migrations = sqlx::migrate!("../postgres/migrations");
    let mut prior = sqlx::migrate!("../postgres/migrations");
    prior.migrations = std::borrow::Cow::Owned(
        migrations
            .iter()
            .filter(|m| m.version < WARMUP_MIGRATION)
            .cloned()
            .collect(),
    );
    prior.run(&pool).await.unwrap();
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
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(10),
    )
    .unwrap();
    // A serving member can run work without being elected. Populate before
    // migrating to prove existing registrations and leases are preserved.
    let serving = FixtureNode::new(&pool, &options, "serving-worker", &["worker"]).await;
    let steady = serving
        .cluster
        .acquire(&serving.node, "steady")
        .await
        .unwrap()
        .unwrap();
    let old_row = assignment(&serving.cluster, "steady").await;
    migrations.run(&pool).await.unwrap();
    assert_same_placement(&old_row, &assignment(&serving.cluster, "steady").await);
    assert_eq!(
        serving.cluster.members(1024).await.unwrap()[0].mode,
        MemberMode::Serving
    );
    let leader = FixtureNode::new(&pool, &options, "placement-leader", &["leader"]).await;
    let warmup = FixtureNode::with_mode(
        &pool,
        &options,
        "warmup",
        &["leader", "worker"],
        MemberMode::Warmup,
    )
    .await;

    let credentials = [
        serving.node.instance(),
        leader.node.instance(),
        warmup.node.instance(),
    ]
    .map(|member| (Uuid::new_v4(), member));
    let (started, mut starts) = mpsc::unbounded_channel();
    let mut serving_host = Host::new(Duration::from_secs(10)).unwrap();
    let (keeping, kept) = oneshot::channel();
    let keeping = Arc::new(Mutex::new(Some(keeping)));
    serving_host
        .postgres_agent(serving.cluster.clone(), steady, {
            let (pool, cluster) = (serving.pool.clone(), serving.cluster.clone());
            move |mut context, lease| {
                let (pool, cluster, keeping) = (pool.clone(), cluster.clone(), keeping.clone());
                async move {
                    commit_effect(&pool, &cluster, &lease).await;
                    context.set_ready(true);
                    keeping.lock().await.take().unwrap().send(()).unwrap();
                    context.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let serving_client = serving
        .endpoint(
            &mut serving_host,
            &credentials,
            &[("ordinary", None)],
            &started,
        )
        .await;
    let worker_ticks = serving.evaluator(&mut serving_host, vec![]);
    let mut warmup_host = Host::new(Duration::from_secs(10)).unwrap();
    let warmup_client = warmup
        .endpoint(
            &mut warmup_host,
            &credentials,
            &[("ordinary", None)],
            &started,
        )
        .await;
    let warmup_ticks = warmup.evaluator(&mut warmup_host, vec![]);
    let mut leader_host = Host::new(Duration::from_secs(10)).unwrap();
    let leader_ticks = leader.evaluator(
        &mut leader_host,
        vec![
            RemotePostgresAgentStart::new(warmup.node.instance(), "ordinary", warmup_client),
            RemotePostgresAgentStart::new(serving.node.instance(), "ordinary", serving_client),
        ],
    );
    let serving_host = serving.spawn(serving_host);
    let warmup_host = warmup.spawn(warmup_host);
    let leader_host = leader.spawn(leader_host);
    kept.await.unwrap();
    let healthy = assignment(&leader.cluster, "steady").await;

    let before = live_member(&leader.cluster, &warmup.node).await;
    assert_eq!(before.mode, MemberMode::Warmup);
    assert_eq!(before.roles, ["leader", "worker"]);
    assert!(!tick(&warmup_ticks, credentials[2].0).await.leader);
    assert!(
        live_member(&leader.cluster, &warmup.node)
            .await
            .heartbeat_at
            > before.heartbeat_at
    );
    assert!(!tick(&worker_ticks, credentials[0].0).await.leader);
    assert!(assignment(&leader.cluster, "_leader").await.owner.is_none());
    assert!(matches!(
        warmup.cluster.acquire_leadership(&warmup.node).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        serving.cluster.acquire_leadership(&serving.node).await,
        Err(ClusterError::Invalid(_))
    ));
    eprintln!(
        "warm-up heartbeat kept both declared roles, but neither the warm-up member nor the serving worker without the leader role took vacant leadership"
    );

    let pass = tick(&leader_ticks, credentials[1].0).await;
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 1);
    let ordinary = starts.recv().await.unwrap();
    assert_eq!(
        (ordinary.agent(), ordinary.owner(), ordinary.epoch()),
        ("ordinary", serving.node.instance(), 1)
    );
    assert_eq!(serving_host.state("ordinary"), ServiceState::Ready);
    assert_eq!(warmup_host.state("ordinary"), ServiceState::Starting);
    let chosen = assignment(&leader.cluster, "ordinary").await;
    assert_eq!(
        (chosen.owner, chosen.epoch, chosen.live),
        (Some(ordinary.owner()), 1, true)
    );
    assert_eq!(tick(&leader_ticks, credentials[1].0).await.queued, 0);
    assert!(starts.try_recv().is_err());
    assert_same_placement(&healthy, &assignment(&leader.cluster, "steady").await);
    assert_same_placement(&chosen, &assignment(&leader.cluster, "ordinary").await);
    let effects: Vec<(String, Uuid)> =
        sqlx::query_as("SELECT agent,owner FROM effects ORDER BY agent")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        effects,
        [
            ("ordinary".into(), serving.node.instance()),
            ("steady".into(), serving.node.instance())
        ]
    );
    eprintln!(
        "the evaluator skipped the first-listed, idle warm-up factory; the more-loaded serving worker committed the new fenced effect with its healthy lease undisturbed"
    );

    // Boundary probe only: a historical writer lacking the mode check may
    // not claim even a vacant placement for the warm-up incarnation.
    serving_host.stop().await;
    let denied = sqlx::query(
        "UPDATE raddle_cluster_agents SET owner=$1,epoch=epoch+1,lease_until=clock_timestamp()+interval '1 minute'
         WHERE namespace=$2 AND name='ordinary' AND owner IS NULL",
    ).bind(warmup.node.instance()).bind(NAMESPACE).execute(&pool).await.unwrap_err();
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
    eprintln!("the database refused a historical claim for the warm-up member");
    warmup_host.stop().await;
    leader_host.stop().await;
    assert!(leader.cluster.members(1024).await.unwrap().is_empty());
    serving.pool.close().await;
    warmup.pool.close().await;
    leader.pool.close().await;
    eprintln!("all three hosts joined, members departed and pools closed");
}

async fn live_member(cluster: &Cluster, node: &Node) -> raddle_postgres::cluster::Member {
    cluster
        .members(1024)
        .await
        .unwrap()
        .into_iter()
        .find(|member| member.instance == node.instance())
        .unwrap()
}

async fn commit_effect(pool: &PgPool, cluster: &Cluster, lease: &Lease) {
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    scope.enforce_agent(cluster, lease).await.unwrap();
    sqlx::query("INSERT INTO effects VALUES($1,$2,$3)")
        .bind(lease.agent())
        .bind(lease.epoch())
        .bind(lease.owner())
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
}

async fn qualify(pool: PgPool) {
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
            AgentSpec::new("pending", "worker").unwrap(),
            AgentSpec::new("recover", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(10),
    )
    .unwrap();
    let old = FixtureNode::new(&pool, &options, "incumbent", &["leader", "worker"]).await;
    let successor = FixtureNode::new(&pool, &options, "successor", &["leader", "worker"]).await;
    let peer = FixtureNode::new(&pool, &options, "peer", &["worker"]).await;
    let credentials = [
        old.node.instance(),
        successor.node.instance(),
        peer.node.instance(),
    ]
    .map(|member| (Uuid::new_v4(), member));
    let (started, mut starts) = mpsc::unbounded_channel();
    let pending = Arc::new(StartGate::default());

    let mut incumbent_host = Host::new(Duration::from_secs(12)).unwrap();
    let old_client = old
        .endpoint(
            &mut incumbent_host,
            &credentials,
            &[("recover", None)],
            &started,
        )
        .await;
    let mut successor_host = Host::new(Duration::from_secs(12)).unwrap();
    let next_client = successor
        .endpoint(
            &mut successor_host,
            &credentials,
            &[("pending", Some(pending.clone())), ("recover", None)],
            &started,
        )
        .await;
    let mut peer_host = Host::new(Duration::from_secs(12)).unwrap();
    let peer_client = peer
        .endpoint(&mut peer_host, &credentials, &[("recover", None)], &started)
        .await;
    let routes = || {
        vec![
            RemotePostgresAgentStart::new(
                successor.node.instance(),
                "pending",
                next_client.clone(),
            ),
            RemotePostgresAgentStart::new(old.node.instance(), "recover", old_client.clone()),
            RemotePostgresAgentStart::new(
                successor.node.instance(),
                "recover",
                next_client.clone(),
            ),
            RemotePostgresAgentStart::new(peer.node.instance(), "recover", peer_client.clone()),
        ]
    };
    let old_ticks = old.evaluator(&mut incumbent_host, routes());
    let next_ticks = successor.evaluator(&mut successor_host, routes());
    let incumbent_host = old.spawn(incumbent_host);
    let successor_host = successor.spawn(successor_host);
    let peer_host = peer.spawn(peer_host);

    // A recognized member's credentials cannot stand in for the elected one.
    let refused = tick(&old_ticks, credentials[2].0).await;
    assert!(refused.leader);
    assert_eq!((refused.queued, refused.unconfirmed.len()), (0, 2));
    for (_, error) in refused.unconfirmed {
        assert!(
            matches!(error, ClientError::Rpc(status) if status.code() == Code::FailedPrecondition)
        );
    }
    assert!(starts.try_recv().is_err());
    assert!(!assignment(&old.cluster, "pending").await.live);
    assert!(!assignment(&old.cluster, "recover").await.live);

    let pass = tick(&old_ticks, credentials[0].0).await;
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 2);
    pending.entered.notified().await;
    let initial = starts.recv().await.unwrap();
    assert_eq!(
        (initial.agent(), initial.owner(), initial.epoch()),
        ("recover", old.node.instance(), 1)
    );
    let granted = assignment(&successor.cluster, "pending").await;
    assert_eq!(
        (granted.owner, granted.epoch, granted.live),
        (Some(successor.node.instance()), 1, true)
    );
    assert_eq!(successor_host.state("pending"), ServiceState::Starting);
    assert_eq!(incumbent_host.state("recover"), ServiceState::Ready);
    assert!(starts.try_recv().is_err());
    assert!(!tick(&next_ticks, credentials[1].0).await.leader);
    let previous_leader = assignment(&successor.cluster, "_leader").await;
    eprintln!(
        "incumbent evaluation queued two starts: recover was ready on the incumbent and pending held a lease on the successor candidate without readiness"
    );

    // This awaits ordinary cooperative Host shutdown and its member leave,
    // rather than releasing the leadership assignment in the assertion.
    incumbent_host.stop().await;
    assert!(
        !successor
            .cluster
            .members(1024)
            .await
            .unwrap()
            .iter()
            .any(|member| member.instance == old.node.instance())
    );
    let released = assignment(&successor.cluster, "recover").await;
    assert_eq!(
        (released.owner, released.epoch, released.live),
        (None, 1, false)
    );
    eprintln!("incumbent host joined and departed normally while its remote start was still gated");

    let pass = tick(&next_ticks, credentials[1].0).await;
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 1);
    let leader = assignment(&successor.cluster, "_leader").await;
    assert_eq!(
        (leader.owner, leader.epoch, leader.live),
        (
            Some(successor.node.instance()),
            previous_leader.epoch + 1,
            true
        )
    );
    let recovered = starts.recv().await.unwrap();
    assert_eq!(
        (recovered.agent(), recovered.owner(), recovered.epoch()),
        ("recover", peer.node.instance(), 2)
    );
    assert_eq!(peer_host.state("recover"), ServiceState::Ready);
    assert_eq!(successor_host.state("recover"), ServiceState::Starting);
    assert_eq!(successor_host.state("pending"), ServiceState::Starting);
    let recovered_row = assignment(&successor.cluster, "recover").await;
    assert_eq!(
        (recovered_row.owner, recovered_row.epoch, recovered_row.live),
        (Some(recovered.owner()), recovered.epoch(), true)
    );
    let mut stale = Scope::enroll(pool.begin().await.unwrap());
    assert!(matches!(
        stale.enforce_agent(&successor.cluster, &initial).await,
        Err(ClusterError::StaleLease)
    ));
    stale.rollback().await.unwrap();
    assert_same_placement(&granted, &assignment(&successor.cluster, "pending").await);

    pending.finish.notify_one();
    let inherited = starts.recv().await.unwrap();
    assert_eq!(
        (inherited.agent(), inherited.owner(), inherited.epoch()),
        ("pending", successor.node.instance(), 1)
    );
    assert_eq!(successor_host.state("pending"), ServiceState::Ready);
    let pass = tick(&next_ticks, credentials[1].0).await;
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 0);
    assert!(starts.try_recv().is_err());
    assert_same_placement(&granted, &assignment(&successor.cluster, "pending").await);
    assert_same_placement(
        &recovered_row,
        &assignment(&successor.cluster, "recover").await,
    );
    let committed: Vec<(String, i64, Uuid)> =
        sqlx::query_as("SELECT agent,epoch,owner FROM effects ORDER BY agent,epoch")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        committed,
        [
            ("pending".into(), 1, successor.node.instance()),
            ("recover".into(), 1, old.node.instance()),
            ("recover".into(), 2, peer.node.instance()),
        ]
    );
    eprintln!(
        "successor kept its in-flight epoch-1 assignment and dispatched recover at epoch 2 to the less-loaded peer; both committed fenced work and the later pass queued nothing"
    );

    successor_host.stop().await;
    peer_host.stop().await;
    assert!(successor.cluster.members(1024).await.unwrap().is_empty());
    old.pool.close().await;
    successor.pool.close().await;
    peer.pool.close().await;
    eprintln!("all three hosts joined, members departed and independent pools closed");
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

#[derive(Default)]
struct StartGate {
    entered: Notify,
    finish: Notify,
}

struct Tick {
    bearer: Uuid,
    reply: oneshot::Sender<PostgresAgentPlacementPass>,
}

async fn tick(ticks: &mpsc::Sender<Tick>, bearer: Uuid) -> PostgresAgentPlacementPass {
    let (reply, outcome) = oneshot::channel();
    ticks.send(Tick { bearer, reply }).await.unwrap();
    outcome.await.unwrap()
}

struct RunningHost {
    control: HostHandle,
    run: JoinHandle<()>,
}

impl RunningHost {
    fn state(&self, service: &str) -> ServiceState {
        self.control
            .snapshot()
            .services
            .into_iter()
            .find(|status| status.name == service)
            .unwrap()
            .state
    }

    async fn stop(self) {
        self.control.shutdown();
        self.run.await.unwrap();
    }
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
        let node = cluster
            .register_with_mode(label, roles, mode)
            .await
            .unwrap();
        Self {
            pool,
            cluster,
            node,
        }
    }

    fn spawn(&self, host: Host) -> RunningHost {
        let control = host.handle();
        let (cluster, node) = (self.cluster.clone(), self.node.clone());
        let run = tokio::spawn(async move {
            host.run().await.unwrap();
            cluster.leave(&node).await.unwrap();
        });
        RunningHost { control, run }
    }

    fn evaluator(
        &self,
        host: &mut Host,
        routes: Vec<RemotePostgresAgentStart>,
    ) -> mpsc::Sender<Tick> {
        let evaluator =
            PostgresAgentPlacement::new(self.cluster.clone(), self.node.clone(), routes);
        register_evaluator(host, evaluator)
    }

    async fn endpoint(
        &self,
        host: &mut Host,
        credentials: &[(Uuid, Uuid)],
        factories: &[(&str, Option<Arc<StartGate>>)],
        started: &mpsc::UnboundedSender<Lease>,
    ) -> GrpcClient {
        let routes = self.effect_factories(host, factories, started);
        start_endpoint(host, credentials, routes).await
    }

    fn effect_factories(
        &self,
        host: &mut Host,
        factories: &[(&str, Option<Arc<StartGate>>)],
        started: &mpsc::UnboundedSender<Lease>,
    ) -> Vec<raddle_host::PostgresAgentStart> {
        let mut routes = Vec::new();
        for (name, gate) in factories {
            let (pool, cluster, started) =
                (self.pool.clone(), self.cluster.clone(), started.clone());
            let gate = gate.clone();
            routes.push(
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
                            commit_effect(&pool, &cluster, &lease).await;
                            context.set_ready(true);
                            started.send(lease).unwrap();
                            context.cancelled().await;
                            Ok(())
                        }
                    },
                )
                .unwrap(),
            );
        }
        routes
    }
}

async fn start_endpoint(
    host: &mut Host,
    credentials: &[(Uuid, Uuid)],
    routes: Vec<raddle_host::PostgresAgentStart>,
) -> GrpcClient {
    let mut runtime = RuntimeBuilder::default();
    PostgresStartEndpoint::new(routes)
        .unwrap()
        .register(&mut runtime)
        .unwrap();
    let credentials = credentials.to_vec();
    let mut grpc = GrpcBuilder::new(runtime.build(), move |credential: String| {
        let authenticated = credential.parse::<Uuid>().ok().and_then(|bearer| {
            credentials
                .iter()
                .find(|(token, _)| *token == bearer)
                .map(|(_, owner)| *owner)
        });
        async move {
            let owner = authenticated.ok_or(AuthenticationError::Rejected)?;
            Ok(Principal::new(NAMESPACE, &owner.to_string(), &[PERMISSION]).unwrap())
        }
    });
    grpc.request::<StartPostgresAgent>(PERMISSION).unwrap();
    let service = grpc.build();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let listener = Arc::new(Mutex::new(Some(listener)));
    host.service(
        "start-endpoint",
        RestartPolicy::NEVER,
        move |mut context| {
            let (listener, service) = (listener.clone(), service.clone());
            async move {
                let listener = listener.lock().await.take().unwrap();
                Server::builder()
                    .add_service(service)
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                        context.cancelled().await;
                    })
                    .await
                    .map_err(|_| ServiceFailure::Permanent)
            }
        },
    )
    .unwrap();
    GrpcClient::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy(),
    )
}

fn register_evaluator(host: &mut Host, evaluator: PostgresAgentPlacement) -> mpsc::Sender<Tick> {
    let (ticks, commands) = mpsc::channel::<Tick>(1);
    let work = Arc::new(Mutex::new(Some((evaluator, commands))));
    host.service("placement", RestartPolicy::NEVER, move |mut context| {
        let work = work.clone();
        async move {
            let (mut evaluator, mut commands) = work.lock().await.take().unwrap();
            loop {
                let tick = tokio::select! {
                    _ = context.cancelled() => break,
                    tick = commands.recv() => tick,
                };
                let Some(tick) = tick else { break };
                let outcome = evaluator
                    .tick(&tick.bearer.to_string(), Duration::from_secs(3))
                    .await
                    .unwrap();
                tick.reply.send(outcome).unwrap();
            }
            Ok(())
        }
    })
    .unwrap();
    ticks
}
