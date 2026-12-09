//! Typed family startup through real role-filtered PostgreSQL registration.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use chrono::Utc;
use raddle_host::{Host, PostgresAgentFamily, PostgresAgentPlacement, RestartPolicy, ServiceState};
use raddle_postgres::{
    Scope,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions},
};
use sqlx::PgPool;
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Default)]
struct Gate {
    entered: Notify,
    run: Notify,
    committed: Notify,
    verify_loss: Notify,
    lost: Notify,
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn composed_family_enrolls_only_supported_factories_and_joins_its_lost_assignment(
    pool: PgPool,
) {
    sqlx::query("CREATE TABLE agent_family_effect(agent text PRIMARY KEY, epoch bigint NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let cluster = Arc::new(OnceLock::<Cluster>::new());
    let alpha = Arc::new(Gate::default());
    let beta = Arc::new(Gate::default());
    let mut family = PostgresAgentFamily::default();
    for (name, capability, gate) in [
        ("alpha-agent", "alpha", alpha.clone()),
        ("beta-agent", "beta", beta.clone()),
    ] {
        let (cluster, pool) = (cluster.clone(), pool.clone());
        family.add(name, capability, move |mut context, lease| {
            let (cluster, pool, gate) = (cluster.clone(), pool.clone(), gate.clone());
            async move {
                let cluster = cluster.get().unwrap();
                gate.entered.notify_one();
                gate.run.notified().await;
                let mut scope = Scope::enroll(pool.begin().await.unwrap());
                scope.enforce_agent(cluster, &lease).await.unwrap();
                sqlx::query("INSERT INTO agent_family_effect VALUES ($1,$2)")
                    .bind(lease.agent()).bind(lease.epoch()).execute(scope.connection()).await.unwrap();
                scope.commit(Utc::now()).await.unwrap();
                context.set_ready(true);
                gate.committed.notify_one();
                tokio::select! {
                    () = context.cancelled() => {}
                    () = gate.verify_loss.notified() => {
                        assert!(matches!(cluster.renew(&lease).await, Err(ClusterError::StaleLease)));
                        gate.lost.notify_one();
                    }
                }
                Ok(())
            }
        }).unwrap();
    }
    assert!(
        family
            .add("alpha-agent", "beta", |_, _| async { Ok(()) })
            .is_err()
    );
    assert_eq!(
        family.agents().collect::<Vec<_>>(),
        [("alpha-agent", "alpha"), ("beta-agent", "beta"),]
    );
    let options = ClusterOptions::new(
        "agent-family",
        &["leader", "alpha", "beta"],
        std::iter::once(AgentSpec::leader("leader").unwrap())
            .chain(family.specifications())
            .collect(),
    )
    .unwrap();
    let coordinator = Cluster::connect(pool.clone(), options).await.unwrap();
    assert!(cluster.set(coordinator.clone()).is_ok());
    let both = coordinator
        .register("both", &["alpha", "beta"])
        .await
        .unwrap();
    let mut conflicting = Host::new(WAIT).unwrap();
    conflicting
        .service("beta-agent", RestartPolicy::NEVER, |_| async { Ok(()) })
        .unwrap();
    assert!(
        family
            .install(&mut conflicting, &coordinator, &both)
            .await
            .is_err()
    );
    let snapshot = conflicting.handle().snapshot();
    assert_eq!(snapshot.services.len(), 1);
    assert_eq!(snapshot.services[0].name, "beta-agent");
    coordinator.leave(&both).await.unwrap();
    let first = coordinator
        .register("first", &["leader", "alpha"])
        .await
        .unwrap();
    let second = coordinator.register("second", &["beta"]).await.unwrap();
    let mut first_host = Host::new(WAIT).unwrap();
    let mut second_host = Host::new(WAIT).unwrap();
    let mut routes = family
        .install(&mut first_host, &coordinator, &first)
        .await
        .unwrap();
    assert_eq!(
        routes.iter().map(|route| route.agent()).collect::<Vec<_>>(),
        ["alpha-agent"]
    );
    let next = family
        .install(&mut second_host, &coordinator, &second)
        .await
        .unwrap();
    assert_eq!(
        next.iter().map(|route| route.agent()).collect::<Vec<_>>(),
        ["beta-agent"]
    );
    assert!(
        family
            .install(&mut first_host, &coordinator, &first)
            .await
            .is_err()
    );
    routes.extend(next);
    let mut evaluator = PostgresAgentPlacement::new(coordinator.clone(), first.clone(), routes);
    let (stop_first, stop_second) = (first_host.handle(), second_host.handle());
    assert_eq!(stop_first.snapshot().services.len(), 1);
    assert_eq!(stop_second.snapshot().services.len(), 1);
    let (joined_first, joined_second) = (
        tokio::spawn(first_host.run()),
        tokio::spawn(second_host.run()),
    );
    let placed = evaluator.tick().await.unwrap();
    assert_eq!((placed.leader, placed.queued), (true, 2));
    assert!(placed.unconfirmed.is_empty());
    for gate in [&alpha, &beta] {
        tokio::time::timeout(WAIT, gate.entered.notified())
            .await
            .unwrap();
    }
    for gate in [&alpha, &beta] {
        gate.run.notify_one();
        tokio::time::timeout(WAIT, gate.committed.notified())
            .await
            .unwrap();
    }
    assert_eq!(stop_first.snapshot().services[0].state, ServiceState::Ready);
    assert_eq!(
        stop_second.snapshot().services[0].state,
        ServiceState::Ready
    );
    assert_eq!(evaluator.tick().await.unwrap().queued, 0);

    coordinator.leave(&second).await.unwrap();
    beta.verify_loss.notify_one();
    tokio::time::timeout(WAIT, beta.lost.notified())
        .await
        .unwrap();
    tokio::time::timeout(WAIT, joined_second)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        stop_second.snapshot().services[0].state,
        ServiceState::Stopped
    );
    let after_loss = evaluator.tick().await.unwrap();
    assert_eq!((after_loss.leader, after_loss.queued), (true, 0));
    assert!(after_loss.unconfirmed.is_empty());
    assert_eq!(stop_first.snapshot().services[0].state, ServiceState::Ready);
    let effects: Vec<(String, i64)> =
        sqlx::query_as("SELECT agent, epoch FROM agent_family_effect ORDER BY agent")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        effects,
        [("alpha-agent".into(), 1), ("beta-agent".into(), 1)]
    );
    stop_first.shutdown();
    joined_first.await.unwrap().unwrap();
    coordinator.leave(&first).await.unwrap();
    assert!(coordinator.members(1024).await.unwrap().is_empty());
    println!(
        "two known family factories selected by registered roles; each committed once and the lost owner stopped and joined"
    );
}
