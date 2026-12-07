use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::Utc;
use raddle_host::{Host, PostgresAgentPlacement, RestartPolicy, ServiceState};
use raddle_postgres::{
    Store,
    cluster::{AgentSpec, ClusterError, ClusterOptions, DatabaseAgentGroup, MemberMode},
    events::{EventStream, ExpectedRevision},
};
use sqlx::PgPool;
use tokio::sync::{Notify, mpsc};
use uuid::Uuid;

use super::{AffinityEvent, FixtureNode, WAIT, state, stop};

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn overload_moves_the_whole_database_group_only_to_a_serving_member(pool: PgPool) {
    let group = DatabaseAgentGroup::new("orders", "pg/orders", "v1").unwrap();
    let options = ClusterOptions::new(
        "joined-group-shedding",
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::database_group(&group, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let source = FixtureNode::new(&pool, &options, "serving-source", &["leader", "worker"]).await;
    let target = FixtureNode::new(&pool, &options, "serving-target", &["worker"]).await;
    let warm = FixtureNode::with_mode(
        &pool,
        &options,
        "warming",
        &["leader", "worker"],
        MemberMode::Warmup,
    )
    .await;
    sqlx::query(
        "CREATE TABLE group_effects(projection text, revision bigint, owner uuid, epoch bigint,
             PRIMARY KEY(projection,revision))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let stream = EventStream::new("orders", Uuid::new_v4(), "group-event", 1).unwrap();
    let store = Store::new(pool.clone());
    let mut seed = store.begin().await.unwrap();
    seed.append_messages(&stream, ExpectedRevision::NoStream, &[AffinityEvent])
        .await
        .unwrap();
    seed.commit(Utc::now()).await.unwrap();

    let (entered, mut starts) = mpsc::unbounded_channel();
    let launch = Arc::new(Notify::new());
    let startable = |node: &FixtureNode, host: &mut Host| {
        let (store, cluster, stream, entered, launch) = (
            Store::new(node.pool.clone()),
            node.cluster.clone(),
            stream.clone(),
            entered.clone(),
            launch.clone(),
        );
        host.postgres_startable_agent(
            node.cluster.clone(),
            node.node.clone(),
            group.agent(),
            move |mut context, lease| {
                let (store, cluster, stream, entered, launch) = (
                    store.clone(),
                    cluster.clone(),
                    stream.clone(),
                    entered.clone(),
                    launch.clone(),
                );
                async move {
                    if lease.epoch() == 1 {
                        tokio::select! {
                            _ = context.cancelled() => return Ok(()),
                            _ = launch.notified() => {}
                        }
                    }
                    let mut scope = store.begin().await.unwrap();
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    let (owner, epoch) = (lease.owner(), lease.epoch());
                    for projection in ["orders-balance", "orders-totals"] {
                        scope
                            .project_events(projection, &stream, 8, move |event, scope| {
                                Box::pin(async move {
                                    sqlx::query("INSERT INTO group_effects VALUES($1,$2,$3,$4)")
                                        .bind(projection)
                                        .bind(event.revision as i64)
                                        .bind(owner)
                                        .bind(epoch)
                                        .execute(scope.connection())
                                        .await?;
                                    Ok(())
                                })
                            })
                            .await
                            .unwrap();
                    }
                    scope.commit(Utc::now()).await.unwrap();
                    context.set_ready(true);
                    entered.send(lease).unwrap();
                    context.cancelled().await;
                    Ok(())
                }
            },
        )
        .unwrap()
    };
    let mut source_host = Host::new(WAIT).unwrap();
    source_host
        .cluster_service(
            "member-lifetime",
            RestartPolicy::NEVER,
            |mut context| async move {
                context.cancelled().await;
                Ok(())
            },
        )
        .unwrap();
    let mut target_host = Host::new(WAIT).unwrap();
    let mut warm_host = Host::new(WAIT).unwrap();
    let warm_route = warm_host
        .postgres_startable_agent(
            warm.cluster.clone(),
            warm.node.clone(),
            group.agent(),
            |_, _| async { panic!("warm-up must not run an ordinary database group") },
        )
        .unwrap();
    let routes = vec![
        warm_route,
        startable(&target, &mut target_host),
        startable(&source, &mut source_host),
    ];
    let source_host = source.spawn(source_host);
    let target_host = target.spawn(target_host);
    let warm_host = warm.spawn(warm_host);
    let source_id = source.node.instance();
    let target_id = target.node.instance();
    let loads = Arc::new(Mutex::new(BTreeMap::from([
        (warm.node.instance(), 0),
        (target_id, 85),
        (source_id, 10),
    ])));
    let mut evaluator =
        PostgresAgentPlacement::new(source.cluster.clone(), source.node.clone(), routes);
    evaluator.register_database_group(&group, 2).unwrap();
    evaluator
        .monitor_capacity(50, 80, {
            let loads = loads.clone();
            move |node| loads.lock().unwrap().get(&node.instance()).copied()
        })
        .unwrap();
    evaluator.shed_overloaded(1, WAIT).unwrap();
    assert_eq!(evaluator.tick().await.unwrap().queued, 1);
    launch.notify_one();
    let first = tokio::time::timeout(WAIT, starts.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((first.owner(), first.epoch()), (source_id, 1));
    loads.lock().unwrap().insert(source_id, 90);
    let held = evaluator.tick().await.unwrap();
    assert_eq!((held.queued, held.shed), (0, 0));
    assert_eq!(state(&source_host.0, group.agent()), ServiceState::Ready);
    assert_eq!(state(&warm_host.0, group.agent()), ServiceState::Starting);

    let mut next = store.begin().await.unwrap();
    next.append_messages(&stream, ExpectedRevision::Exact(1), &[AffinityEvent])
        .await
        .unwrap();
    next.commit(Utc::now()).await.unwrap();
    loads.lock().unwrap().insert(target_id, 50);
    let moved = evaluator.tick().await.unwrap();
    assert_eq!((moved.queued, moved.relocated, moved.shed), (1, 1, 1));
    let second = tokio::time::timeout(WAIT, starts.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (second.agent(), second.owner(), second.epoch()),
        (group.agent(), target_id, 2)
    );
    assert_eq!(state(&source_host.0, group.agent()), ServiceState::Stopped);
    assert_eq!(state(&warm_host.0, group.agent()), ServiceState::Starting);
    assert!(matches!(
        source.cluster.renew(&first).await,
        Err(ClusterError::StaleLease)
    ));
    let rows: Vec<(i64, Uuid, i64, i64)> = sqlx::query_as(
        "SELECT revision,owner,epoch,count(*) FROM group_effects GROUP BY revision,owner,epoch ORDER BY revision",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(rows, [(1, source_id, 1, 2), (2, target_id, 2, 2)]);
    assert!(starts.try_recv().is_err());
    stop(source_host).await;
    stop(target_host).await;
    stop(warm_host).await;
    println!(
        "the idle warm-up member never owned either projection; one joined shed moved the whole database group"
    );
}
