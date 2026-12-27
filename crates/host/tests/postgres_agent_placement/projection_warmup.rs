use std::{
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use chrono::Utc;
use raddle_host::{Host, PostgresAgentPlacement, RestartPolicy, RuntimeMode, ServiceState};
use raddle_postgres::{
    Store,
    cluster::{AgentSpec, Cluster, ClusterOptions, MemberMode},
    events::{EventStream, ExpectedRevision, ProjectionVersion},
};
use sqlx::PgPool;
use tokio::sync::{Notify, mpsc};
use uuid::Uuid;

use super::{AffinityEvent, FixtureNode, WAIT, state, stop};

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn warmup_starts_only_new_view_version_and_resumes_its_own_checkpoint(pool: PgPool) {
    upgrade_with_existing_cluster_authority(&pool).await;

    let old = ProjectionVersion::new("order-summary", NonZeroU32::new(1).unwrap()).unwrap();
    let new = ProjectionVersion::new("order-summary", NonZeroU32::new(2).unwrap()).unwrap();
    let old_role = old.agent_capability();
    let new_role = new.agent_capability();
    let options = ClusterOptions::new(
        "view-warmup",
        &["leader", "messaging", &old_role, &new_role],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new("recurring", "messaging").unwrap(),
            AgentSpec::projection_view(&old),
            AgentSpec::projection_view(&new),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let blue = FixtureNode::new(&pool, &options, "blue", &["leader", "messaging", &old_role]).await;
    let green_roles = ["leader", "messaging", old_role.as_str(), new_role.as_str()];
    let green =
        FixtureNode::with_mode(&pool, &options, "green", &green_roles, MemberMode::Warmup).await;
    assert!(green.cluster.acquire_leadership(&green.node).await.is_err());
    assert!(green.cluster.acquire(&green.node, &new_role).await.is_err());
    for forbidden in ["_leader", "recurring", old_role.as_str()] {
        let sql = sqlx::query(
            "UPDATE raddle_cluster_agents SET owner=$1, epoch=1, lease_until=clock_timestamp()+interval '1 minute'
             WHERE namespace='view-warmup' AND name=$2",
        )
        .bind(green.node.instance())
        .bind(forbidden)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            sql.as_database_error().unwrap().code().as_deref(),
            Some("23514")
        );
    }

    sqlx::query(
        "CREATE TABLE view_rows(version integer, revision bigint, PRIMARY KEY(version, revision))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    let stream = EventStream::new("orders", Uuid::new_v4(), "warmup-event", 1).unwrap();
    let mut seed = store.begin().await.unwrap();
    seed.append_messages(&stream, ExpectedRevision::NoStream, &[AffinityEvent])
        .await
        .unwrap();
    seed.commit(Utc::now()).await.unwrap();

    let (progress, mut observed) = mpsc::unbounded_channel();
    let blue_gate = Arc::new(Notify::new());
    let green_gate = Arc::new(Notify::new());
    let attach = |node: &FixtureNode,
                  host: &mut Host,
                  view: ProjectionVersion,
                  version: i32,
                  gate: Arc<Notify>| {
        let stream = stream.clone();
        let progress = progress.clone();
        host.postgres_startable_projection_view(
            node.cluster.clone(),
            node.node.clone(),
            Store::new(node.pool.clone()),
            view,
            move |mut context, assigned| {
                let (stream, progress, gate) = (stream.clone(), progress.clone(), gate.clone());
                async move {
                    tokio::select! {
                        _ = context.cancelled() => return Ok(()),
                        _ = gate.notified() => {}
                    }
                    assigned.renew().await.unwrap();
                    let page = assigned
                        .project_stream(&stream, 8, move |event, connection| {
                            Box::pin(async move {
                                sqlx::query("INSERT INTO view_rows VALUES($1,$2)")
                                    .bind(version)
                                    .bind(event.revision as i64)
                                    .execute(connection)
                                    .await?;
                                Ok(())
                            })
                        })
                        .await
                        .unwrap()
                        .unwrap();
                    context.set_ready(true);
                    progress
                        .send((
                            context.mode(),
                            version,
                            page.previous_revision,
                            page.revision,
                        ))
                        .unwrap();
                    context.cancelled().await;
                    Ok(())
                }
            },
        )
        .unwrap()
    };

    let mut blue_host = Host::new(WAIT).unwrap();
    let blue_route = attach(&blue, &mut blue_host, old.clone(), 1, blue_gate.clone());
    let blue_host = blue.spawn(blue_host);
    let mut green_host = Host::with_mode(RuntimeMode::ProjectionWarmup, WAIT).unwrap();
    assert!(
        green_host
            .messaging_service("app-listener", RestartPolicy::NEVER, |_| async { Ok(()) })
            .is_err()
    );
    assert!(
        green_host
            .cluster_service("recurring", RestartPolicy::NEVER, |_| async { Ok(()) })
            .is_err()
    );
    assert!(
        green_host
            .postgres_startable_agent(
                green.cluster.clone(),
                green.node.clone(),
                "recurring",
                |_, _| async { Ok(()) },
            )
            .is_err()
    );
    let routes = vec![
        attach(&green, &mut green_host, old, 1, Arc::new(Notify::new())),
        attach(&green, &mut green_host, new.clone(), 2, green_gate.clone()),
        blue_route,
    ];
    let green_host = green.spawn(green_host);
    let mut warm_evaluator =
        PostgresAgentPlacement::new(green.cluster.clone(), green.node.clone(), Vec::new());
    assert!(!warm_evaluator.tick().await.unwrap().leader);
    let mut evaluator =
        PostgresAgentPlacement::new(blue.cluster.clone(), blue.node.clone(), routes);
    let warm_id = green.node.instance();
    let warm_load = Arc::new(AtomicU32::new(90));
    evaluator
        .monitor_capacity(50, 80, {
            let warm_load = warm_load.clone();
            move |node| {
                Some(if node.instance() == warm_id {
                    warm_load.load(Ordering::Relaxed)
                } else {
                    10
                })
            }
        })
        .unwrap();
    let pass = evaluator.tick().await.unwrap();
    assert!(pass.leader);
    assert_eq!(pass.queued, 1);
    assert!(pass.unconfirmed.is_empty());
    assert_eq!(state(&green_host.0, &new_role), ServiceState::Starting);
    blue_gate.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, observed.recv())
            .await
            .unwrap()
            .unwrap(),
        (RuntimeMode::Balanced, 1, 0, 1)
    );
    warm_load.store(50, Ordering::Relaxed);
    assert_eq!(evaluator.tick().await.unwrap().queued, 1);
    green_gate.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, observed.recv())
            .await
            .unwrap()
            .unwrap(),
        (RuntimeMode::ProjectionWarmup, 2, 0, 1)
    );
    assert_eq!(state(&green_host.0, &old_role), ServiceState::Starting);
    assert!(observed.try_recv().is_err());
    stop(green_host).await;

    let mut next = store.begin().await.unwrap();
    next.append_messages(&stream, ExpectedRevision::Exact(1), &[AffinityEvent])
        .await
        .unwrap();
    next.commit(Utc::now()).await.unwrap();
    let restarted = FixtureNode::with_mode(
        &pool,
        &options,
        "green-restart",
        &green_roles,
        MemberMode::Warmup,
    )
    .await;
    let mut restart_host = Host::with_mode(RuntimeMode::ProjectionWarmup, WAIT).unwrap();
    let restart_gate = Arc::new(Notify::new());
    let route = attach(&restarted, &mut restart_host, new, 2, restart_gate.clone());
    let restart_host = restarted.spawn(restart_host);
    evaluator.register_route(route).unwrap();
    assert_eq!(evaluator.tick().await.unwrap().queued, 1);
    restart_gate.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, observed.recv())
            .await
            .unwrap()
            .unwrap(),
        (RuntimeMode::ProjectionWarmup, 2, 1, 2)
    );
    let rows: Vec<(i32, i64)> =
        sqlx::query_as("SELECT version,revision FROM view_rows ORDER BY version,revision")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows, [(1, 1), (2, 1), (2, 2)]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert!(observed.try_recv().is_err());
    stop(restart_host).await;
    stop(blue_host).await;
    println!(
        "serving v1 and warming v2 advanced separate checkpoints; warm restart resumed v2 without replay or messaging custody"
    );
}

async fn upgrade_with_existing_cluster_authority(pool: &PgPool) {
    const VERSION: i64 = super::PROJECTION_WARMUP;
    let predecessor = super::migrations_before(VERSION);
    predecessor.run(pool).await.unwrap();
    let applied = "SELECT version, checksum FROM _sqlx_migrations ORDER BY version";
    let previous: Vec<(i64, Vec<u8>)> = sqlx::query_as(applied).fetch_all(pool).await.unwrap();
    assert!(
        previous
            .iter()
            .any(|(version, _)| *version == 20261204010000)
    );

    let options = ClusterOptions::new(
        "upgrade-authority",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new("ordinary", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let blue = cluster.register("blue", &["worker"]).await.unwrap();
    let green = cluster
        .register_with_mode("green", &["worker"], MemberMode::Warmup)
        .await
        .unwrap();
    let leadership = cluster.acquire_leadership(&blue).await.unwrap().unwrap();
    let ordinary = cluster.acquire(&blue, "ordinary").await.unwrap().unwrap();
    let snapshot = r#"
        SELECT jsonb_build_object(
            'configuration', (SELECT configuration FROM raddle_cluster_namespaces
                WHERE namespace='upgrade-authority'),
            'members', (SELECT jsonb_agg(to_jsonb(m) ORDER BY instance)
                FROM raddle_cluster_members m WHERE namespace='upgrade-authority'),
            'assignments', (SELECT jsonb_agg(to_jsonb(a) ORDER BY name)
                FROM raddle_cluster_agents a WHERE namespace='upgrade-authority'),
            'events', (SELECT jsonb_agg(to_jsonb(e) ORDER BY id)
                FROM raddle_cluster_node_events e WHERE namespace='upgrade-authority')
        )::text
        "#;
    let before: String = sqlx::query_scalar(snapshot).fetch_one(pool).await.unwrap();
    super::migrations_before(VERSION + 1)
        .run(pool)
        .await
        .unwrap();
    let after: String = sqlx::query_scalar(snapshot).fetch_one(pool).await.unwrap();
    assert_eq!(before, after);
    let upgraded: Vec<(i64, Vec<u8>)> = sqlx::query_as(applied).fetch_all(pool).await.unwrap();
    let (added, retained): (Vec<_>, Vec<_>) = upgraded
        .into_iter()
        .partition(|(version, _)| *version == VERSION);
    assert_eq!(retained, previous);
    assert_eq!(added.len(), 1);
    // Reconnect uses the authority table introduced after the projection upgrade.
    super::migrate_to_current(pool).await;
    let current: String = sqlx::query_scalar(snapshot).fetch_one(pool).await.unwrap();
    assert_eq!(before, current);
    let reopened = Cluster::connect(pool.clone(), options).await.unwrap();
    reopened.renew(&leadership).await.unwrap();
    reopened.renew(&ordinary).await.unwrap();
    reopened.heartbeat(&green).await.unwrap();
    let bypass = sqlx::query(
        "UPDATE raddle_cluster_agents SET owner=$1
         WHERE namespace='upgrade-authority' AND name='ordinary'",
    )
    .bind(green.instance())
    .execute(pool)
    .await
    .unwrap_err();
    assert_eq!(
        bypass.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
    println!(
        "applied only {VERSION} over {} predecessors; existing membership, leases, authority and checksums survived",
        previous.len()
    );
}
