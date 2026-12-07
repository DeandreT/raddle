//! Native node and assignment records through independent coordinator pools.
#![allow(clippy::unwrap_used)]

use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions};
use sqlx::{PgPool, postgres::PgPoolOptions};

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
