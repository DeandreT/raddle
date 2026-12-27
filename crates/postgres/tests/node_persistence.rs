//! Native node and assignment records through independent coordinator pools.
#![allow(clippy::unwrap_used)]

use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, NodeIdentity};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn previous_live_owner_cannot_release_its_peers_assignment(pool: PgPool) {
    let options = ClusterOptions::new(
        "release-ownership",
        &["worker"],
        vec![AgentSpec::new("work", "worker").unwrap()],
    )
    .unwrap();
    let previous = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let peer_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let peer = Cluster::connect(peer_pool.clone(), options).await.unwrap();
    let previous_member = previous.register("previous", &["worker"]).await.unwrap();
    let peer_member = peer.register("peer", &["worker"]).await.unwrap();
    let old = previous
        .acquire(&previous_member, "work")
        .await
        .unwrap()
        .unwrap();
    previous.release(&old).await.unwrap();
    let current = peer.acquire(&peer_member, "work").await.unwrap().unwrap();

    let before = peer.assignments(1).await.unwrap().remove(0);
    assert_eq!(before.owner, Some(peer_member.instance()));
    assert_eq!(before.epoch, old.epoch() + 1);
    assert!(before.live);
    previous.heartbeat(&previous_member).await.unwrap();
    assert!(matches!(
        previous.release(&old).await,
        Err(ClusterError::StaleLease)
    ));

    let after = peer.assignments(1).await.unwrap().remove(0);
    assert_eq!(
        (
            after.agent,
            after.owner,
            after.epoch,
            after.lease_until,
            after.live
        ),
        (
            before.agent,
            before.owner,
            before.epoch,
            before.lease_until,
            before.live
        )
    );
    peer.renew(&current).await.unwrap();
    previous.leave(&previous_member).await.unwrap();
    peer.leave(&peer_member).await.unwrap();
    peer_pool.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn node_record_health_reports_profile_presence_without_requiring_live_membership(
    pool: PgPool,
) {
    let options = |namespace| {
        ClusterOptions::new(
            namespace,
            &["worker"],
            vec![AgentSpec::new("work", "worker").unwrap()],
        )
        .unwrap()
    };
    let writer = Cluster::connect(pool.clone(), options("health"))
        .await
        .unwrap();
    let reader_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let reader = Cluster::connect(reader_pool.clone(), options("health"))
        .await
        .unwrap();
    let neighbor = Cluster::connect(pool.clone(), options("neighbor"))
        .await
        .unwrap();
    let logical = Uuid::new_v4();
    let identity = NodeIdentity::new(logical, "dbcontrol://node-health", "1.0").unwrap();
    let present_in_neighbor = neighbor
        .register_identified(&identity, "neighbor", &["worker"])
        .await
        .unwrap();

    assert!(reader.node_record(logical).await.unwrap().is_none());
    let member = writer
        .register_identified(&identity, "health", &["worker"])
        .await
        .unwrap();
    let live = reader.node_record(logical).await.unwrap().unwrap();
    assert_eq!(
        (live.id, live.active_instance),
        (logical, Some(member.instance()))
    );
    assert!(reader.node_record(Uuid::new_v4()).await.unwrap().is_none());

    writer.leave(&member).await.unwrap();
    assert!(reader.members(1).await.unwrap().is_empty());
    let retained = reader.node_record(logical).await.unwrap().unwrap();
    assert_eq!(
        (retained.number, retained.active_instance),
        (live.number, None)
    );
    neighbor.leave(&present_in_neighbor).await.unwrap();
    reader_pool.close().await;
}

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

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn a_successor_clears_inactive_records_without_resetting_fences_or_touching_neighbors(
    pool: PgPool,
) {
    let options = |namespace| {
        ClusterOptions::new(
            namespace,
            &["worker"],
            vec![
                AgentSpec::new("first", "worker").unwrap(),
                AgentSpec::new("second", "worker").unwrap(),
            ],
        )
        .unwrap()
    };
    let stopped = options("stopped-cluster");
    let cluster = Cluster::connect(pool.clone(), stopped.clone())
        .await
        .unwrap();
    let neighbor = Cluster::connect(pool.clone(), options("other-cluster"))
        .await
        .unwrap();
    cluster.clear_inactive_node_records().await.unwrap();
    let first_id = Uuid::new_v4();
    let second_id = Uuid::new_v4();
    let first_profile = NodeIdentity::new(first_id, "dbcontrol://first", "1.0").unwrap();
    let second_profile = NodeIdentity::new(second_id, "dbcontrol://second", "1.0").unwrap();
    let first = cluster
        .register_identified(&first_profile, "first", &["worker"])
        .await
        .unwrap();
    let second = cluster
        .register_identified(&second_profile, "second", &["worker"])
        .await
        .unwrap();
    let survives = neighbor
        .register_identified(&first_profile, "neighbor", &["worker"])
        .await
        .unwrap();
    let first_lease = cluster.acquire(&first, "first").await.unwrap().unwrap();
    let second_lease = cluster.acquire(&second, "second").await.unwrap().unwrap();
    let peer_lease = neighbor.acquire(&survives, "first").await.unwrap().unwrap();
    assert!(matches!(
        cluster.clear_inactive_node_records().await,
        Err(ClusterError::LiveMembers)
    ));
    assert_eq!(cluster.members(2).await.unwrap().len(), 2);
    assert!(
        cluster
            .assignments(2)
            .await
            .unwrap()
            .iter()
            .all(|row| row.live)
    );

    sqlx::query("UPDATE raddle_cluster_members SET expires_at=clock_timestamp()-interval '1 second' WHERE namespace=$1")
        .bind("stopped-cluster")
        .execute(&pool)
        .await
        .unwrap();
    let independent = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let successor = Cluster::connect(independent.clone(), stopped)
        .await
        .unwrap();
    successor.clear_inactive_node_records().await.unwrap();
    successor.clear_inactive_node_records().await.unwrap();
    assert!(cluster.node_record(first_id).await.unwrap().is_none());
    assert!(cluster.node_record(second_id).await.unwrap().is_none());
    assert_eq!(cluster.expire_dead(2).await.unwrap(), 0);
    let assignments = cluster.assignments(2).await.unwrap();
    assert_eq!(
        assignments
            .iter()
            .map(|row| (row.owner, row.epoch))
            .collect::<Vec<_>>(),
        [(None, first_lease.epoch()), (None, second_lease.epoch())],
    );
    assert_eq!(
        neighbor
            .node_record(first_id)
            .await
            .unwrap()
            .unwrap()
            .active_instance,
        Some(survives.instance())
    );
    neighbor.renew(&peer_lease).await.unwrap();
    let registered = successor
        .register_identified(&first_profile, "replacement", &["worker"])
        .await
        .unwrap();
    assert!(
        successor
            .assignments(2)
            .await
            .unwrap()
            .iter()
            .all(|row| row.owner.is_none())
    );
    let lease = successor
        .acquire(&registered, "first")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.epoch(), first_lease.epoch() + 1);
    assert!(matches!(
        cluster.release(&first_lease).await,
        Err(ClusterError::StaleLease)
    ));
    successor.leave(&registered).await.unwrap();
    neighbor.leave(&survives).await.unwrap();
    independent.close().await;
    eprintln!(
        "refused a live cluster, cleared both inactive profiles and assignment owners, preserved neighbor and retained the epoch"
    );
}
