//! Upgrade live authority and reject stale participants at each transition.
#![allow(clippy::unwrap_used)]

use raddle_postgres::{
    Store,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions},
};
use sqlx::PgPool;
use std::{borrow::Cow, time::Duration};

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn live_upgrade_and_replaced_incarnations(pool: PgPool) {
    let mut previous = sqlx::migrate!();
    previous.migrations = Cow::Owned(
        previous
            .iter()
            .filter(|m| m.version < 20261212030000)
            .cloned()
            .collect(),
    );
    previous.run(&pool).await.unwrap();
    let options = ClusterOptions::new(
        "moves",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new("input", "worker").unwrap(),
        ],
    )
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let source = cluster.register("source", &["worker"]).await.unwrap();
    let target = cluster.register("target", &["worker"]).await.unwrap();
    let leader = cluster.acquire_leadership(&source).await.unwrap().unwrap();
    let original = cluster.acquire(&source, "input").await.unwrap().unwrap();
    Store::new(pool).migrate().await.unwrap();
    cluster.renew(&leader).await.unwrap();
    cluster.renew(&original).await.unwrap();
    assert!(cluster.listener_moves(&source).await.unwrap().is_empty());
    let assignment = cluster
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == "input")
        .unwrap();
    let destination = cluster
        .members(8)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.instance == target.instance())
        .unwrap();
    let ttl = Duration::from_secs(30);
    cluster
        .offer_listener_move(&leader, &assignment, &destination, ttl)
        .await
        .unwrap();
    let plan = cluster
        .listener_moves(&target)
        .await
        .unwrap()
        .pop()
        .unwrap();
    cluster.reserve_listener_move(&plan, &target).await.unwrap();
    assert!(matches!(
        cluster.accept_listener_move(&plan, &target).await,
        Err(ClusterError::StaleLease)
    ));
    cluster.release(&leader).await.unwrap();
    let next = cluster.acquire_leadership(&source).await.unwrap().unwrap();
    assert!(next.epoch() > leader.epoch());
    assert!(matches!(
        cluster.validate_listener_stop(&plan, &original).await,
        Err(ClusterError::StaleLease)
    ));
    cluster
        .offer_listener_move(&next, &assignment, &destination, ttl)
        .await
        .unwrap();
    let current = cluster
        .listener_moves(&target)
        .await
        .unwrap()
        .pop()
        .unwrap();
    cluster
        .reserve_listener_move(&current, &target)
        .await
        .unwrap();
    // No listener task was started for this bare lease.
    cluster
        .confirm_listener_stop(&current, &original)
        .await
        .unwrap();
    cluster.leave(&target).await.unwrap();
    let replacement = cluster.register("target", &["worker"]).await.unwrap();
    for invalid in [&target, &replacement] {
        assert!(matches!(
            cluster.accept_listener_move(&current, invalid).await,
            Err(ClusterError::StaleLease)
        ));
    }
    cluster.renew(&original).await.unwrap();
    cluster.release(&original).await.unwrap();
    let fresh = cluster.acquire(&source, "input").await.unwrap().unwrap();
    assert!(!current.matches_source(&fresh));
    assert!(matches!(
        cluster.confirm_listener_stop(&current, &fresh).await,
        Err(ClusterError::StaleLease)
    ));
}
