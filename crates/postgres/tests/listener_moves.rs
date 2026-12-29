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
    let alternate = cluster.register("alternate", &["worker"]).await.unwrap();
    let redirect = cluster
        .members(8)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.instance == alternate.instance())
        .unwrap();
    assert!(matches!(
        cluster
            .offer_listener_move(&next, &assignment, &redirect, ttl)
            .await,
        Err(ClusterError::StaleLease)
    ));
    cluster.leave(&target).await.unwrap();
    cluster
        .offer_listener_move(&next, &assignment, &redirect, ttl)
        .await
        .unwrap();
    let redirected = cluster
        .listener_moves(&alternate)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(!current.same_plan(&redirected));
    cluster
        .reserve_listener_move(&redirected, &alternate)
        .await
        .unwrap();
    assert!(matches!(
        cluster.validate_listener_stop(&current, &original).await,
        Err(ClusterError::StaleLease)
    ));
    // No listener task was started for this bare lease.
    cluster
        .confirm_listener_stop(&redirected, &original)
        .await
        .unwrap();
    cluster.leave(&alternate).await.unwrap();
    let replacement = cluster.register("alternate", &["worker"]).await.unwrap();
    let new_member = cluster
        .members(8)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.instance == replacement.instance())
        .unwrap();
    assert!(matches!(
        cluster
            .offer_listener_move(&next, &assignment, &new_member, ttl)
            .await,
        Err(ClusterError::StaleLease)
    ));
    for invalid in [&alternate, &replacement] {
        assert!(matches!(
            cluster.accept_listener_move(&redirected, invalid).await,
            Err(ClusterError::StaleLease)
        ));
    }
    cluster.renew(&original).await.unwrap();
    cluster.release(&original).await.unwrap();
    let fresh = cluster.acquire(&source, "input").await.unwrap().unwrap();
    assert!(!redirected.matches_source(&fresh));
    assert!(matches!(
        cluster.confirm_listener_stop(&redirected, &fresh).await,
        Err(ClusterError::StaleLease)
    ));
}
