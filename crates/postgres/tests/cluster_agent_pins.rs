//! Stable node pins must never substitute for an incarnation or a lease.
#![allow(clippy::unwrap_used)]

use std::borrow::Cow;

use raddle_postgres::{
    Store,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, NodeIdentity},
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pin_follows_logical_identity_without_stealing_or_restoring_a_fence(pool: PgPool) {
    let namespace = "agent-pin";
    let prefix = "event-subscriptions://postgresql/";
    let agent = format!("{prefix}{}", "x".repeat(500 - prefix.len()));
    let options = ClusterOptions::new(
        namespace,
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::from_uri(&agent, "worker").unwrap(),
        ],
    )
    .unwrap();
    let independent = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let first = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let next = Cluster::connect(independent.clone(), options)
        .await
        .unwrap();
    let logical_id = Uuid::new_v4();
    let identity = NodeIdentity::new(logical_id, "dbcontrol://preferred", "1.0").unwrap();
    let operator = first.register("leader", &["worker"]).await.unwrap();
    let standby = next.register("standby", &["worker"]).await.unwrap();
    let target = first
        .register_identified(&identity, "preferred", &["worker"])
        .await
        .unwrap();
    let leader = first.acquire_leadership(&operator).await.unwrap().unwrap();
    let existing = next.acquire(&standby, &agent).await.unwrap().unwrap();

    assert!(matches!(
        first.set_agent_pin(&leader, &agent, Some(logical_id)).await,
        Err(ClusterError::AgentPinBusy)
    ));
    assert_eq!(next.agent_pin(&agent).await.unwrap(), None);
    next.renew(&existing).await.unwrap();
    next.release(&existing).await.unwrap();

    first
        .set_agent_pin(&leader, &agent, Some(logical_id))
        .await
        .unwrap();
    assert_eq!(next.agent_pin(&agent).await.unwrap(), Some(logical_id));
    assert!(next.acquire(&standby, &agent).await.unwrap().is_none());
    assert!(
        next.acquire_for_start_from(leader.owner(), leader.epoch(), &standby, &agent)
            .await
            .unwrap()
            .is_none()
    );
    let legacy = sqlx::query(
        "UPDATE raddle_cluster_agents SET owner=$3, epoch=epoch+1,
            lease_until=clock_timestamp()+interval '30 seconds'
         WHERE namespace=$1 AND name=$2 AND owner IS NULL",
    )
    .bind(namespace)
    .bind(&agent)
    .bind(standby.instance())
    .execute(&pool)
    .await
    .unwrap_err();
    assert!(
        matches!(legacy, sqlx::Error::Database(error) if error.code().as_deref() == Some("23514"))
    );
    let first_pin = first.acquire(&target, &agent).await.unwrap().unwrap();
    assert_eq!(first_pin.epoch(), existing.epoch() + 1);
    assert!(matches!(
        first
            .validate_relocation(&leader, &first_pin, &standby)
            .await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        first
            .transfer_joined_agent(&leader, &first_pin, &standby)
            .await,
        Err(ClusterError::StaleLease)
    ));
    first.renew(&first_pin).await.unwrap();

    first
        .pause_agent_if_owned(&leader, &first_pin)
        .await
        .unwrap();
    assert!(first.acquire(&target, &agent).await.unwrap().is_none());
    assert_eq!(next.agent_pin(&agent).await.unwrap(), Some(logical_id));
    first.resume_agent(&leader, &agent).await.unwrap();
    let renewed = first.acquire(&target, &agent).await.unwrap().unwrap();
    assert_eq!(renewed.epoch(), first_pin.epoch() + 1);

    first.leave(&target).await.unwrap();
    assert!(next.acquire(&standby, &agent).await.unwrap().is_none());
    let replacement = next
        .register_identified(&identity, "preferred", &["worker"])
        .await
        .unwrap();
    assert_ne!(replacement.instance(), target.instance());
    let active = next.acquire(&replacement, &agent).await.unwrap().unwrap();
    assert_eq!(active.epoch(), renewed.epoch() + 1);
    assert!(matches!(
        first.renew(&renewed).await,
        Err(ClusterError::StaleLease)
    ));
    first.leave(&operator).await.unwrap();
    let successor = next.acquire_leadership(&standby).await.unwrap().unwrap();
    assert_eq!(first.agent_pin(&agent).await.unwrap(), Some(logical_id));
    assert!(matches!(
        first.set_agent_pin(&leader, &agent, None).await,
        Err(ClusterError::StaleLease)
    ));
    next.set_agent_pin(&successor, &agent, None).await.unwrap();
    assert_eq!(first.agent_pin(&agent).await.unwrap(), None);
    next.renew(&active).await.unwrap();
    next.release(&active).await.unwrap();
    let fallback = next.acquire(&standby, &agent).await.unwrap().unwrap();
    assert_eq!(
        (fallback.owner(), fallback.epoch()),
        (standby.instance(), active.epoch() + 1)
    );
    next.leave(&replacement).await.unwrap();
    next.leave(&standby).await.unwrap();
    independent.close().await;
    eprintln!(
        "a 500-byte agent pin persisted through pause and leadership change, followed only the intended logical node, and never restored a prior fence"
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pin_upgrade_and_retirement_preserve_fences_and_neighbor_pins(pool: PgPool) {
    const PIN_MIGRATION: i64 = 20261206010000;
    let mut predecessor = sqlx::migrate!();
    predecessor.migrations = Cow::Owned(
        predecessor
            .iter()
            .filter(|migration| migration.version != PIN_MIGRATION)
            .cloned()
            .collect(),
    );
    predecessor.run(&pool).await.unwrap();
    let journal = || {
        sqlx::query_as::<_, (i64, Vec<u8>)>(
            "SELECT version,checksum FROM _sqlx_migrations WHERE success ORDER BY version",
        )
        .fetch_all(&pool)
    };
    let installed = journal().await.unwrap();
    assert!(
        installed
            .iter()
            .any(|(version, _)| *version > PIN_MIGRATION)
    );

    let options = |namespace| {
        ClusterOptions::new(
            namespace,
            &["worker"],
            vec![
                AgentSpec::leader("worker").unwrap(),
                AgentSpec::new("work", "worker").unwrap(),
            ],
        )
        .unwrap()
    };
    let cluster = Cluster::connect(pool.clone(), options("retiring"))
        .await
        .unwrap();
    let neighbor = Cluster::connect(pool.clone(), options("neighbor"))
        .await
        .unwrap();
    let original = cluster
        .register("before-upgrade", &["worker"])
        .await
        .unwrap();
    let deadline: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "UPDATE raddle_cluster_agents
         SET owner=$1,epoch=7,lease_until=clock_timestamp()+interval '90 seconds'
         WHERE namespace='retiring' AND name='work' RETURNING lease_until",
    )
    .bind(original.instance())
    .fetch_one(&pool)
    .await
    .unwrap();

    Store::new(pool.clone()).migrate().await.unwrap();
    let upgraded = journal().await.unwrap();
    assert_eq!(upgraded.len(), installed.len() + 1);
    assert!(
        upgraded
            .iter()
            .any(|(version, _)| *version == PIN_MIGRATION)
    );
    assert!(
        upgraded
            .iter()
            .filter(|(version, _)| *version != PIN_MIGRATION)
            .eq(&installed)
    );
    let original_assignment = cluster.assignments_with_pins(2).await.unwrap().remove(1);
    assert_eq!(original_assignment.0.owner, Some(original.instance()));
    assert_eq!(original_assignment.0.epoch, 7);
    assert_eq!(original_assignment.0.lease_until, Some(deadline));
    assert!(original_assignment.0.live);
    assert!(original_assignment.1.is_none());
    cluster.leave(&original).await.unwrap();

    let logical_node = Uuid::new_v4();
    let identity = NodeIdentity::new(logical_node, "dbcontrol://pin-target", "1.0").unwrap();
    let target = cluster
        .register_identified(&identity, "retiring", &["worker"])
        .await
        .unwrap();
    let peer = neighbor
        .register_identified(&identity, "neighbor", &["worker"])
        .await
        .unwrap();
    let leader = cluster.acquire_leadership(&target).await.unwrap().unwrap();
    let peer_leader = neighbor.acquire_leadership(&peer).await.unwrap().unwrap();
    cluster
        .set_agent_pin(&leader, "work", Some(logical_node))
        .await
        .unwrap();
    neighbor
        .set_agent_pin(&peer_leader, "work", Some(logical_node))
        .await
        .unwrap();
    let active = cluster.acquire(&target, "work").await.unwrap().unwrap();
    let peer_active = neighbor.acquire(&peer, "work").await.unwrap().unwrap();
    assert_eq!(active.epoch(), 8);
    assert!(matches!(
        cluster.clear_inactive_node_records().await,
        Err(ClusterError::LiveMembers)
    ));
    assert_eq!(cluster.agent_pin("work").await.unwrap(), Some(logical_node));

    cluster.leave(&target).await.unwrap();
    let (_, offline) = cluster.assignments_with_pins(2).await.unwrap().remove(1);
    let offline = offline.unwrap();
    assert_eq!(offline.logical_node, logical_node);
    assert!(offline.instance.is_none());
    cluster.clear_inactive_node_records().await.unwrap();
    assert!(cluster.agent_pin("work").await.unwrap().is_none());
    assert!(cluster.node_record(logical_node).await.unwrap().is_none());
    assert_eq!(
        neighbor.agent_pin("work").await.unwrap(),
        Some(logical_node)
    );
    neighbor.renew(&peer_active).await.unwrap();

    let replacement = cluster.register("replacement", &["worker"]).await.unwrap();
    let replacement_lease = cluster
        .acquire(&replacement, "work")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replacement_lease.epoch(), active.epoch() + 1);
    assert!(matches!(
        cluster.renew(&active).await,
        Err(ClusterError::StaleLease)
    ));
}
