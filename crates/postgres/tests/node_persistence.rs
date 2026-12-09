//! Native node and assignment records through independent coordinator pools.
#![allow(clippy::unwrap_used)]

use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, NodeIdentity};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn persisted_members_and_assignments_are_visible_and_owner_scoped(pool: PgPool) {
    let full_name = "a".repeat(64);
    let label = "é".repeat(64);
    let options = ClusterOptions::new(
        "node-persistence",
        &["listener", "worker"],
        vec![
            AgentSpec::new(&full_name, "worker").unwrap(),
            AgentSpec::new("local-listener", "listener").unwrap(),
        ],
    )
    .unwrap();
    let owner = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    assert!(owner.members(16).await.unwrap().is_empty());
    assert_eq!(owner.expire_dead(16).await.unwrap(), 0);
    let first = owner
        .register(&label, &["worker", "listener"])
        .await
        .unwrap();
    let local = owner
        .acquire(&first, "local-listener")
        .await
        .unwrap()
        .unwrap();
    let lease = owner.acquire(&first, &full_name).await.unwrap().unwrap();

    let reader_pool = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let reader = Cluster::connect(reader_pool.clone(), options)
        .await
        .unwrap();
    let persisted = reader.members(16).await.unwrap();
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].instance, first.instance());
    assert_eq!(persisted[0].label.as_bytes(), label.as_bytes());
    assert_eq!(persisted[0].roles, ["listener", "worker"]);
    assert!(persisted[0].expires_at > persisted[0].heartbeat_at);
    let observed = reader.assignments(16).await.unwrap();
    let long = observed
        .iter()
        .find(|assignment| assignment.agent == full_name)
        .unwrap();
    assert_eq!(long.agent.as_bytes(), full_name.as_bytes());
    assert_eq!(
        (long.owner, long.epoch, long.live),
        (Some(first.instance()), 1, true)
    );
    let second = reader.register("peer", &["worker"]).await.unwrap();
    assert!(reader.acquire(&second, &full_name).await.unwrap().is_none());
    owner.renew(&lease).await.unwrap();
    owner.heartbeat(&first).await.unwrap();

    owner.release(&lease).await.unwrap();
    let moved = reader.acquire(&second, &full_name).await.unwrap().unwrap();
    assert_eq!(
        (moved.owner(), moved.epoch()),
        (second.instance(), lease.epoch() + 1)
    );
    assert!(matches!(
        owner.release(&lease).await,
        Err(ClusterError::StaleLease)
    ));
    owner.leave(&first).await.unwrap();
    assert!(matches!(
        owner.heartbeat(&first).await,
        Err(ClusterError::DeadMember)
    ));
    let members = reader.members(16).await.unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].instance, second.instance());
    let assignments = reader.assignments(16).await.unwrap();
    let peer = assignments
        .iter()
        .find(|assignment| assignment.agent == full_name)
        .unwrap();
    let tombstone = assignments
        .iter()
        .find(|assignment| assignment.agent == "local-listener")
        .unwrap();
    assert_eq!(
        (peer.owner, peer.epoch, peer.live),
        (Some(second.instance()), 2, true)
    );
    assert_eq!(
        (tombstone.owner, tombstone.epoch, tombstone.live),
        (None, local.epoch(), false)
    );

    let replacement = owner
        .register(&label, &["worker", "listener"])
        .await
        .unwrap();
    assert_ne!(replacement.instance(), first.instance());
    let replacement_lease = owner
        .acquire(&replacement, "local-listener")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replacement_lease.epoch(), local.epoch() + 1);
    assert!(matches!(
        owner.renew(&local).await,
        Err(ClusterError::StaleLease)
    ));
    owner.leave(&replacement).await.unwrap();
    reader.leave(&second).await.unwrap();
    assert!(reader.members(16).await.unwrap().is_empty());
    reader_pool.close().await;
    eprintln!(
        "independent reader loaded byte-exact native bounds, live peer ownership survived another departure, and the same label re-registered only with a fresh fence"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn stable_node_profile_outlives_ejection_without_restoring_the_old_fence(pool: PgPool) {
    let namespace = "identified-nodes";
    let options = ClusterOptions::new(
        namespace,
        &["worker"],
        vec![AgentSpec::new("projection", "worker").unwrap()],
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
    let successor = Cluster::connect(independent.clone(), options)
        .await
        .unwrap();
    let logical = Uuid::new_v4();
    let prefix = "wolverinedb://postgresql/host/";
    let full_uri = format!("{prefix}{}", "x".repeat(500 - prefix.len()));
    assert!(NodeIdentity::new(logical, &format!("{full_uri}x"), "1.0").is_err());
    assert!(NodeIdentity::new(logical, "https://user:secret@host/", "1.0").is_err());
    let profile = NodeIdentity::new(logical, &full_uri, "1.0").unwrap();
    assert!(successor.node_record(logical).await.unwrap().is_none());
    let original = first
        .register_identified(&profile, "original", &["worker"])
        .await
        .unwrap();
    let lease = first
        .acquire(&original, "projection")
        .await
        .unwrap()
        .unwrap();
    let recorded = successor.node_record(logical).await.unwrap().unwrap();
    assert_eq!(recorded.control_uri, full_uri);
    assert_eq!(recorded.version, "1.0");
    assert_eq!(recorded.label, "original");
    assert_eq!(recorded.roles, ["worker"]);
    assert_eq!(recorded.active_instance, Some(original.instance()));
    assert!(matches!(
        successor
            .register_identified(&profile, "duplicate", &["worker"])
            .await,
        Err(ClusterError::NodeAlreadyRegistered)
    ));
    assert_eq!(
        successor.node_record(logical).await.unwrap(),
        Some(recorded)
    );

    // Set only this fixture's deadline to the past instead of sleeping for a TTL.
    sqlx::query(
        "UPDATE raddle_cluster_members SET expires_at=clock_timestamp()-interval '1 second'
         WHERE namespace=$1 AND instance=$2",
    )
    .bind(namespace)
    .bind(original.instance())
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(successor.expire_dead(1).await.unwrap(), 1);
    let ejected = successor.node_record(logical).await.unwrap().unwrap();
    assert_eq!(ejected.active_instance, None);
    assert_eq!(ejected.control_uri, full_uri);
    assert_eq!(ejected.label, "original");
    assert!(matches!(
        first.renew(&lease).await,
        Err(ClusterError::StaleLease)
    ));

    let updated_uri = "wolverinedb://postgresql/replacement/projection";
    let replacement = successor
        .register_identified(
            &NodeIdentity::new(logical, updated_uri, "2.0").unwrap(),
            "replacement",
            &["worker"],
        )
        .await
        .unwrap();
    let current = first.node_record(logical).await.unwrap().unwrap();
    assert_eq!(current.number, ejected.number);
    assert_eq!(
        (current.label.as_str(), current.version.as_str()),
        ("replacement", "2.0")
    );
    assert_eq!(current.control_uri, updated_uri);
    assert_eq!(current.active_instance, Some(replacement.instance()));
    assert_ne!(replacement.instance(), original.instance());
    assert!(!first.assignments(1).await.unwrap()[0].live);
    let fresh = successor
        .acquire(&replacement, "projection")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.epoch(), lease.epoch() + 1);
    assert!(matches!(
        first.release(&lease).await,
        Err(ClusterError::StaleLease)
    ));
    successor.leave(&replacement).await.unwrap();
    assert_eq!(
        first
            .node_record(logical)
            .await
            .unwrap()
            .unwrap()
            .active_instance,
        None
    );
    independent.close().await;
    eprintln!(
        "round-tripped a 500-byte URI, retained the node number through ejection, and required a fresh incarnation and fence"
    );
}
