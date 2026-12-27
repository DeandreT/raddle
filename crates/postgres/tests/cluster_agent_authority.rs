//! A missing placement is not evidence of a never-issued fence.
#![allow(clippy::unwrap_used)]

use std::borrow::Cow;

use raddle_postgres::{
    Store,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, NodeIdentity},
};
use sqlx::PgPool;
use uuid::Uuid;

fn options(namespace: &str) -> ClusterOptions {
    ClusterOptions::new(
        namespace,
        &["worker", "guest"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new("work", "worker").unwrap(),
            AgentSpec::new("held", "worker").unwrap(),
        ],
    )
    .unwrap()
}

async fn lose(pool: &PgPool, namespace: &str, name: &str) {
    let deleted = sqlx::query("DELETE FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2")
        .bind(namespace)
        .bind(name)
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(deleted.rows_affected(), 1);
}

async fn legacy_seed(pool: &PgPool, namespace: &str, name: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO raddle_cluster_agents(namespace,name,required_role)
                 VALUES($1,$2,'worker') ON CONFLICT DO NOTHING",
    )
    .bind(namespace)
    .bind(name)
    .execute(pool)
    .await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn populated_upgrade_keeps_intact_fences_and_refuses_unknown_history(pool: PgPool) {
    let mut previous = sqlx::migrate!();
    previous.migrations = Cow::Owned(
        previous
            .iter()
            .filter(|m| m.version < 20261212010000)
            .cloned()
            .collect(),
    );
    previous.run(&pool).await.unwrap();
    let journal = || {
        sqlx::query_as::<_, (i64, Vec<u8>)>(
            "SELECT version,checksum FROM _sqlx_migrations WHERE success ORDER BY version",
        )
        .fetch_all(&pool)
    };
    let before = journal().await.unwrap();
    let intact = Cluster::connect(pool.clone(), options("intact"))
        .await
        .unwrap();
    let member = intact.register("member", &["worker"]).await.unwrap();
    let leader = intact.acquire_leadership(&member).await.unwrap().unwrap();
    let live = intact.acquire(&member, "work").await.unwrap().unwrap();
    let held = intact.acquire(&member, "held").await.unwrap().unwrap();
    intact.pause_agent_if_owned(&leader, &held).await.unwrap();
    let incomplete = Cluster::connect(pool.clone(), options("incomplete"))
        .await
        .unwrap();
    let old = incomplete.register("old", &["worker"]).await.unwrap();
    let stale = incomplete.acquire(&old, "work").await.unwrap().unwrap();
    lose(&pool, "incomplete", "work").await;

    Store::new(pool.clone()).migrate().await.unwrap();
    let after = journal().await.unwrap();
    assert_eq!(&after[..before.len()], before.as_slice());
    assert_eq!(after[before.len()].0, 20261212010000);
    let upgraded = Cluster::connect(pool.clone(), options("intact"))
        .await
        .unwrap();
    assert_eq!(
        upgraded.paused_agent_epoch("held").await.unwrap(),
        Some(held.epoch())
    );
    legacy_seed(&pool, "intact", "work").await.unwrap();
    lose(&pool, "intact", "work").await;
    assert!(upgraded.can_restore_agent(&live).await.unwrap());
    assert!(!incomplete.can_restore_agent(&stale).await.unwrap());
    assert!(matches!(
        incomplete.restore_joined_agent(&stale).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        Cluster::connect(pool.clone(), options("incomplete")).await,
        Err(ClusterError::ConfigurationConflict)
    ));
    assert!(matches!(
        incomplete.leave(&old).await,
        Err(ClusterError::ConfigurationConflict)
    ));
    assert!(matches!(
        incomplete.clear_inactive_node_records().await,
        Err(ClusterError::LiveMembers)
    ));
    let error = legacy_seed(&pool, "incomplete", "work").await.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn reconnect_preserves_paused_pin_and_does_not_revive_previous_owner(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("pinned"))
        .await
        .unwrap();
    let leader = cluster.register("leader", &["worker"]).await.unwrap();
    let authority = cluster.acquire_leadership(&leader).await.unwrap().unwrap();
    let logical = Uuid::new_v4();
    let identity = NodeIdentity::new(logical, "dbcontrol://worker", "1.0").unwrap();
    let old = cluster
        .register_identified(&identity, "old", &["worker"])
        .await
        .unwrap();
    cluster
        .set_agent_pin(&authority, "held", Some(logical))
        .await
        .unwrap();
    let original = cluster.acquire(&old, "held").await.unwrap().unwrap();
    cluster
        .pause_agent_if_owned(&authority, &original)
        .await
        .unwrap();
    lose(&pool, "pinned", "held").await;
    assert!(legacy_seed(&pool, "pinned", "held").await.is_err());
    assert!(!cluster.can_restore_agent(&original).await.unwrap());
    cluster.leave(&old).await.unwrap();
    let current = cluster
        .register_identified(&identity, "current", &["worker"])
        .await
        .unwrap();
    let reader = Cluster::connect(pool.clone(), options("pinned"))
        .await
        .unwrap();
    assert_eq!(reader.agent_pin("held").await.unwrap(), Some(logical));
    assert_eq!(
        reader.paused_agent_epoch("held").await.unwrap(),
        Some(original.epoch())
    );
    assert!(reader.acquire(&current, "held").await.unwrap().is_none());
    reader.resume_agent(&authority, "held").await.unwrap();
    assert!(reader.acquire(&leader, "held").await.unwrap().is_none());
    let fresh = reader.acquire(&current, "held").await.unwrap().unwrap();
    assert_eq!(
        (fresh.owner(), fresh.epoch()),
        (current.instance(), original.epoch() + 1)
    );
    assert!(matches!(
        reader.renew(&original).await,
        Err(ClusterError::StaleLease)
    ));
    let guest = reader.register("guest", &["guest"]).await.unwrap();
    assert!(matches!(
        reader.acquire(&guest, "work").await,
        Err(ClusterError::Invalid(_))
    ));
    let active = reader.acquire(&current, "work").await.unwrap().unwrap();
    lose(&pool, "pinned", "work").await;
    assert!(reader.can_restore_agent(&active).await.unwrap());
    reader.leave(&guest).await.unwrap();
    assert!(reader.can_restore_agent(&active).await.unwrap());
    lose(&pool, "pinned", "held").await;
    reader.leave(&current).await.unwrap();
    assert!(matches!(
        reader.restore_joined_agent(&active).await,
        Err(ClusterError::StaleLease)
    ));
    let next = Cluster::connect(pool.clone(), options("pinned"))
        .await
        .unwrap();
    let successor = next.acquire(&leader, "work").await.unwrap().unwrap();
    assert_eq!(successor.epoch(), active.epoch() + 1);
    assert_eq!(next.agent_pin("held").await.unwrap(), Some(logical));
    assert!(next.acquire(&leader, "held").await.unwrap().is_none());
    assert!(matches!(
        next.leave(&current).await,
        Err(ClusterError::DeadMember)
    ));
    next.renew(&successor).await.unwrap();
    assert!(matches!(
        next.renew(&active).await,
        Err(ClusterError::StaleLease)
    ));
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn retirement_clears_only_the_inactive_namespaces_lost_pin(pool: PgPool) {
    let logical = Uuid::new_v4();
    let identity = NodeIdentity::new(logical, "dbcontrol://worker", "1.0").unwrap();
    let mut epochs = Vec::new();
    for namespace in ["neighbor", "retiring"] {
        let cluster = Cluster::connect(pool.clone(), options(namespace))
            .await
            .unwrap();
        let node = cluster
            .register_identified(&identity, "worker", &["worker"])
            .await
            .unwrap();
        let leader = cluster.acquire_leadership(&node).await.unwrap().unwrap();
        cluster
            .set_agent_pin(&leader, "held", Some(logical))
            .await
            .unwrap();
        let held = cluster.acquire(&node, "held").await.unwrap().unwrap();
        cluster.pause_agent_if_owned(&leader, &held).await.unwrap();
        epochs.push(held.epoch());
        cluster.leave(&node).await.unwrap();
        lose(&pool, namespace, "held").await;
        if namespace == "retiring" {
            cluster.clear_inactive_node_records().await.unwrap();
        }
    }
    for (namespace, epoch) in ["neighbor", "retiring"].into_iter().zip(epochs) {
        let cluster = Cluster::connect(pool.clone(), options(namespace))
            .await
            .unwrap();
        let kept = namespace == "neighbor";
        assert_eq!(cluster.node_record(logical).await.unwrap().is_some(), kept);
        assert_eq!(
            cluster.agent_pin("held").await.unwrap(),
            kept.then_some(logical)
        );
        assert_eq!(
            cluster.paused_agent_epoch("held").await.unwrap(),
            Some(epoch)
        );
        let node = cluster.register("new", &["worker"]).await.unwrap();
        assert!(cluster.acquire(&node, "held").await.unwrap().is_none());
        let leader = cluster.acquire_leadership(&node).await.unwrap().unwrap();
        cluster.resume_agent(&leader, "held").await.unwrap();
        let acquired = cluster.acquire(&node, "held").await.unwrap();
        assert_eq!(
            acquired.map(|lease| lease.epoch()),
            (!kept).then_some(epoch + 1)
        );
    }
}
