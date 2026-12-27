//! Opt-in multi-node tests against isolated databases on disposable PostgreSQL.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::process::{self, Command};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle_postgres::cluster::{
    AgentSpec, Cluster, ClusterError, ClusterOptions, LEADER_AGENT, NodeEventKind,
};
use raddle_postgres::{Error, Scope, Store};
use sqlx::{
    ConnectOptions, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::sync::{Barrier, Notify};

fn options(namespace: &str) -> ClusterOptions {
    ClusterOptions::new(
        namespace,
        &["worker", "observer"],
        vec![
            AgentSpec::new("cleanup", "worker").unwrap(),
            AgentSpec::new("scheduler", "worker").unwrap(),
            AgentSpec::leader("worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(600),
        Duration::from_secs(300),
        Duration::from_secs(10),
    )
    .unwrap()
}

async fn peer_pool(pool: &PgPool) -> PgPool {
    PgPoolOptions::new()
        .max_connections(3)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

async fn expire_member(pool: &PgPool, instance: uuid::Uuid) {
    sqlx::query("UPDATE raddle_cluster_members SET expires_at=clock_timestamp()-interval '1 second' WHERE instance=$1")
        .bind(instance).execute(pool).await.unwrap();
}

async fn expire_agent(pool: &PgPool, agent: &str) {
    sqlx::query("UPDATE raddle_cluster_agents SET lease_until=clock_timestamp()-interval '1 second' WHERE name=$1")
        .bind(agent).execute(pool).await.unwrap();
}

async fn synchronize_namespace(pool: &PgPool) {
    // A rejected coordinator queues rollback through SQLx Drop. Await a real
    // root-lock round trip before asserting the stale capability's exact error;
    // otherwise NOWAIT validation may correctly observe that pending cleanup.
    let mut barrier = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM raddle_cluster_namespaces WHERE namespace='test' FOR UPDATE")
        .fetch_one(&mut *barrier)
        .await
        .unwrap();
    barrier.rollback().await.unwrap();
}

#[test]
fn names_roles_and_budgets_are_validated_before_database_work() {
    for name in [
        "",
        "Tenant",
        "bad/name",
        "a\n",
        "_leader",
        "x'; DROP TABLE users; --",
    ] {
        assert!(AgentSpec::new(name, "worker").is_err());
        assert!(
            ClusterOptions::new(
                name,
                &["worker"],
                vec![AgentSpec::leader("worker").unwrap()]
            )
            .is_err()
        );
    }
    assert!(AgentSpec::new(&"a".repeat(65), "worker").is_err());
    assert!(AgentSpec::new("agent", "Admin").is_err());
    assert!(
        ClusterOptions::new(
            "test",
            &["worker"],
            vec![AgentSpec::leader("unknown").unwrap()]
        )
        .is_err()
    );
    assert!(
        ClusterOptions::new(
            "test",
            &["worker", "worker"],
            vec![AgentSpec::leader("worker").unwrap()]
        )
        .is_err()
    );
    assert!(ClusterOptions::new("test", &["worker"], vec![]).is_err());
    assert!(
        ClusterOptions::new(
            "test",
            &["worker"],
            vec![AgentSpec::leader("worker").unwrap(); 257]
        )
        .is_err()
    );
    assert!(options("test").with_max_members(0).is_err());
    assert!(options("test").with_max_members(1025).is_err());
    for invalid in [
        Duration::ZERO,
        Duration::from_nanos(1),
        Duration::from_secs(7201),
    ] {
        assert!(
            options("test")
                .with_timing(invalid, Duration::from_secs(1), Duration::from_secs(1))
                .is_err()
        );
    }
    assert!(
        options("test")
            .with_timing(
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(31)
            )
            .is_err()
    );
    assert!(
        options("test")
            .with_stale_node_policy(Duration::from_secs(600))
            .is_err()
    );
    assert!(
        options("test")
            .with_stale_node_policy(Duration::from_secs(60))
            .unwrap()
            .with_timing(
                Duration::from_secs(60),
                Duration::from_secs(30),
                Duration::from_secs(10)
            )
            .is_err()
    );
}

// Move only the target peer into the desired phase of the 600-second TTL.
// The coordinator still samples PostgreSQL's clock and does all policy work.
async fn set_heartbeat_age(pool: &PgPool, instance: uuid::Uuid, age_seconds: i64) {
    sqlx::query(
        "WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS now)
         UPDATE raddle_cluster_members
         SET heartbeat_at = instant.now - $2::bigint * interval '1 second',
             expires_at = instant.now + (600 - $2::bigint) * interval '1 second'
         FROM instant WHERE instance = $1",
    )
    .bind(instance)
    .bind(age_seconds)
    .execute(pool)
    .await
    .unwrap();
}

async fn membership_row_exists(pool: &PgPool, instance: uuid::Uuid) -> bool {
    // The public members() view already hides expired peers; verify custody
    // of the actual membership row independently of that live view.
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM raddle_cluster_members WHERE instance = $1)")
        .bind(instance)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn wait_past_database_deadline(pool: &PgPool, deadline: DateTime<Utc>) {
    // Use the persisted deadline and the same server clock as the coordinator.
    // No current time, expiry or ownership fields are written by this helper.
    tokio::time::timeout(
        Duration::from_secs(45),
        sqlx::query(
            "SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM
                ($1::timestamptz - clock_timestamp() + interval '1 millisecond')))::double precision)",
        )
        .bind(deadline)
        .execute(pool),
    )
    .await
    .unwrap()
    .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn stale_node_ticks_require_consecutive_observations_from_one_live_observer(pool: PgPool) {
    let policy = options("test").with_max_members(3).unwrap();
    let opted_in = policy
        .clone()
        .with_stale_node_policy(Duration::from_secs(60))
        .unwrap();
    let cluster = Cluster::connect(pool.clone(), opted_in.clone())
        .await
        .unwrap();
    let other = Cluster::connect(peer_pool(&pool).await, opted_in)
        .await
        .unwrap();
    assert!(matches!(
        Cluster::connect(pool.clone(), policy).await,
        Err(ClusterError::ConfigurationConflict)
    ));
    let first = cluster.register("first", &["observer"]).await.unwrap();
    let second = other.register("second", &["observer"]).await.unwrap();
    let peer = cluster.register("peer", &["worker"]).await.unwrap();
    let mut first = cluster.stale_node_observer(&first).unwrap();
    let mut second = other.stale_node_observer(&second).unwrap();
    let mut dead = cluster.stale_node_observer(&peer).unwrap();

    set_heartbeat_age(&pool, peer.instance(), 90).await;
    assert!(first.tick().await.unwrap().is_empty());
    assert!(first.tick().await.unwrap().is_empty()); // Stale, still within its hard TTL.
    cluster.heartbeat(&peer).await.unwrap();
    assert!(first.tick().await.unwrap().is_empty()); // Observe the live heartbeat.
    assert!(membership_row_exists(&pool, peer.instance()).await);

    set_heartbeat_age(&pool, peer.instance(), 660).await;
    assert!(
        cluster
            .members(3)
            .await
            .unwrap()
            .iter()
            .all(|member| member.instance != peer.instance())
    );
    assert!(matches!(dead.tick().await, Err(ClusterError::DeadMember)));
    assert!(first.tick().await.unwrap().is_empty());
    assert!(second.tick().await.unwrap().is_empty()); // Another observer's first tick.
    assert!(matches!(
        cluster.expire_dead(3).await,
        Err(ClusterError::Invalid(_))
    ));
    let replacement = cluster.register("replacement", &["worker"]).await.unwrap();
    assert!(membership_row_exists(&pool, peer.instance()).await);
    assert_eq!(first.tick().await.unwrap(), vec![peer.instance()]);
    assert!(!membership_row_exists(&pool, peer.instance()).await);
    assert!(membership_row_exists(&pool, replacement.instance()).await);
    assert!(first.tick().await.unwrap().is_empty());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn stale_node_ticks_protect_recorded_leader_until_fenced_takeover(pool: PgPool) {
    let policy = options("test")
        .with_max_members(2)
        .unwrap()
        .with_stale_node_policy(Duration::from_secs(60))
        .unwrap();
    let cluster = Cluster::connect(pool.clone(), policy.clone())
        .await
        .unwrap();
    let other = Cluster::connect(peer_pool(&pool).await, policy)
        .await
        .unwrap();
    let leader = cluster.register("leader", &["worker"]).await.unwrap();
    let follower = other.register("follower", &["observer"]).await.unwrap();
    let previous = cluster.acquire_leadership(&leader).await.unwrap().unwrap();
    let mut health = other.stale_node_observer(&follower).unwrap();

    set_heartbeat_age(&pool, leader.instance(), 660).await;
    assert!(health.tick().await.unwrap().is_empty());
    assert!(health.tick().await.unwrap().is_empty());
    assert!(membership_row_exists(&pool, leader.instance()).await);
    let persisted = cluster.assignments(3).await.unwrap().remove(0);
    assert_eq!(persisted.agent, LEADER_AGENT);
    assert_eq!(persisted.owner, Some(leader.instance()));
    assert_eq!(persisted.epoch, previous.epoch());
    assert!(!persisted.live);
    let lease_time_remaining: bool =
        sqlx::query_scalar("SELECT $1::timestamptz > clock_timestamp()")
            .bind(persisted.lease_until.unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(lease_time_remaining);
    assert!(matches!(
        other.acquire_leadership(&follower).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        cluster.renew(&previous).await,
        Err(ClusterError::StaleLease)
    ));

    let successor = cluster.register("successor", &["worker"]).await.unwrap();
    assert!(membership_row_exists(&pool, leader.instance()).await);
    let current = cluster
        .acquire_leadership(&successor)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.epoch(), previous.epoch() + 1);
    assert!(membership_row_exists(&pool, leader.instance()).await);
    assert_eq!(health.tick().await.unwrap(), vec![leader.instance()]);
    assert!(!membership_row_exists(&pool, leader.instance()).await);
    assert!(membership_row_exists(&pool, successor.instance()).await);
    let persisted = cluster.assignments(3).await.unwrap().remove(0);
    assert_eq!(persisted.owner, Some(successor.instance()));
    assert_eq!(persisted.epoch, current.epoch());
    assert!(persisted.live);
    let events = cluster.recent_node_events(4).await.unwrap();
    let observed: Vec<_> = events
        .iter()
        .map(|event| (event.instance, event.kind))
        .collect();
    assert_eq!(
        observed,
        [
            (successor.instance(), NodeEventKind::Registered),
            (follower.instance(), NodeEventKind::Registered),
            (leader.instance(), NodeEventKind::Registered),
        ]
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn two_contenders_replace_one_expired_leader_and_only_winner_commits(pool: PgPool) {
    let policy = options("test")
        .with_stale_node_policy(Duration::from_secs(60))
        .unwrap();
    let first = Cluster::connect(pool.clone(), policy.clone())
        .await
        .unwrap();
    let second = Cluster::connect(peer_pool(&pool).await, policy)
        .await
        .unwrap();
    let old = first.register("old", &["worker"]).await.unwrap();
    let previous = first.acquire_leadership(&old).await.unwrap().unwrap();
    let a = first.register("a", &["worker"]).await.unwrap();
    let b = second.register("b", &["worker"]).await.unwrap();
    let mut health = first.stale_node_observer(&a).unwrap();
    set_heartbeat_age(&pool, old.instance(), 660).await;
    assert!(health.tick().await.unwrap().is_empty());
    let (left, right) = tokio::join!(first.acquire_leadership(&a), second.acquire_leadership(&b));
    let (left, right) = (left.unwrap(), right.unwrap());
    let expected = if left.is_some() {
        a.instance()
    } else {
        b.instance()
    };
    let winner = left.xor(right).expect("exactly one successor");
    assert_eq!(winner.owner(), expected);
    assert_eq!(winner.epoch(), previous.epoch() + 1);
    assert_eq!(health.tick().await.unwrap(), vec![old.instance()]);
    assert!(!membership_row_exists(&pool, old.instance()).await);

    sqlx::query("CREATE TABLE leader_effect(epoch bigint NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut stale = Scope::enroll(pool.begin().await.unwrap());
    sqlx::query("INSERT INTO leader_effect VALUES ($1)")
        .bind(previous.epoch())
        .execute(stale.connection())
        .await
        .unwrap();
    assert!(matches!(
        stale.enforce_agent(&first, &previous).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        stale.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    let mut current = Scope::enroll(pool.begin().await.unwrap());
    current.enforce_agent(&first, &winner).await.unwrap();
    sqlx::query("INSERT INTO leader_effect VALUES ($1)")
        .bind(winner.epoch())
        .execute(current.connection())
        .await
        .unwrap();
    current.commit(Utc::now()).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT epoch FROM leader_effect")
            .fetch_all(&pool)
            .await
            .unwrap(),
        vec![winner.epoch()]
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn former_member_cleanup_preserves_inside_window_successor_lease(pool: PgPool) {
    let policy = options("test")
        .with_stale_node_policy(Duration::from_secs(60))
        .unwrap();
    let cluster = Cluster::connect(pool.clone(), policy).await.unwrap();
    let old = cluster.register("old", &["worker"]).await.unwrap();
    let previous = cluster.acquire_leadership(&old).await.unwrap().unwrap();
    let next = cluster.register("next", &["worker"]).await.unwrap();
    let mut health = cluster.stale_node_observer(&next).unwrap();
    set_heartbeat_age(&pool, old.instance(), 360).await;
    expire_agent(&pool, LEADER_AGENT).await;
    assert!(health.tick().await.unwrap().is_empty());
    let winner = cluster.acquire_leadership(&next).await.unwrap().unwrap();
    assert!(
        cluster
            .members(2)
            .await
            .unwrap()
            .iter()
            .any(|m| m.instance == old.instance())
    );
    let before = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(before.agent, LEADER_AGENT);
    assert_eq!(before.owner, Some(next.instance()));
    assert_eq!(before.epoch, previous.epoch() + 1);
    assert!(before.live && before.lease_until.is_some());

    // Advance only the former member's hard deadline, not its sampled heartbeat.
    expire_member(&pool, old.instance()).await;
    assert_eq!(health.tick().await.unwrap(), vec![old.instance()]);
    assert!(!membership_row_exists(&pool, old.instance()).await);
    let after = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(after.agent, LEADER_AGENT);
    assert_eq!(after.owner, before.owner);
    assert_eq!(after.epoch, before.epoch);
    assert_eq!(after.lease_until, before.lease_until);
    assert!(after.live);
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    scope.enforce_agent(&cluster, &winner).await.unwrap();
    scope.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn stale_node_ticks_keep_lapsed_recorded_leader_until_public_takeover(pool: PgPool) {
    let policy = options("test")
        .with_timing(
            Duration::from_secs(25),
            Duration::from_secs(8),
            Duration::from_secs(10),
        )
        .unwrap()
        .with_stale_node_policy(Duration::from_millis(100))
        .unwrap();
    let cluster = Cluster::connect(pool.clone(), policy).await.unwrap();
    let leader = cluster.register("leader", &["worker"]).await.unwrap();
    let follower = cluster.register("observer", &["observer"]).await.unwrap();
    let contender = cluster.register("contender", &["worker"]).await.unwrap();
    let mut health = cluster.stale_node_observer(&follower).unwrap();
    let membership = cluster
        .members(3)
        .await
        .unwrap()
        .into_iter()
        .find(|member| member.instance == leader.instance())
        .unwrap();
    let previous = cluster.acquire_leadership(&leader).await.unwrap().unwrap();

    wait_past_database_deadline(
        &pool,
        membership.heartbeat_at + chrono::Duration::milliseconds(100),
    )
    .await;
    assert!(health.tick().await.unwrap().is_empty());
    assert!(health.tick().await.unwrap().is_empty());
    let held = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(held.owner, Some(leader.instance()));
    assert!(held.live);
    assert!(
        cluster
            .acquire_leadership(&contender)
            .await
            .unwrap()
            .is_none()
    );
    let mut held_scope = Scope::enroll(pool.begin().await.unwrap());
    held_scope.enforce_agent(&cluster, &previous).await.unwrap();
    held_scope.rollback().await.unwrap();

    wait_past_database_deadline(&pool, held.lease_until.unwrap()).await;
    let lapsed = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(lapsed.owner, held.owner);
    assert_eq!(lapsed.epoch, held.epoch);
    assert!(!lapsed.live);
    assert!(cluster.members(3).await.unwrap().iter().any(|candidate| {
        candidate.instance == leader.instance() && candidate.expires_at == membership.expires_at
    }));
    assert!(matches!(
        cluster.renew(&previous).await,
        Err(ClusterError::StaleLease)
    ));

    cluster.heartbeat(&follower).await.unwrap();
    cluster.heartbeat(&contender).await.unwrap();
    wait_past_database_deadline(&pool, membership.expires_at).await;
    assert!(health.tick().await.unwrap().is_empty());
    assert!(health.tick().await.unwrap().is_empty());
    assert!(membership_row_exists(&pool, leader.instance()).await);

    let next = cluster
        .acquire_leadership(&contender)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.epoch(), previous.epoch() + 1);
    assert_eq!(health.tick().await.unwrap(), vec![leader.instance()]);
    assert!(!membership_row_exists(&pool, leader.instance()).await);
    let current = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(current.owner, Some(contender.instance()));
    assert_eq!(current.epoch, next.epoch());
    assert!(current.live);
    let mut old_scope = Scope::enroll(pool.begin().await.unwrap());
    assert!(matches!(
        old_scope.enforce_agent(&cluster, &previous).await,
        Err(ClusterError::StaleLease)
    ));
    old_scope.rollback().await.unwrap();
    let mut current_scope = Scope::enroll(pool.begin().await.unwrap());
    current_scope.enforce_agent(&cluster, &next).await.unwrap();
    current_scope.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn stale_node_ticks_remove_released_former_leader_without_election(pool: PgPool) {
    let policy = options("test")
        .with_timing(
            Duration::from_secs(10),
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .unwrap()
        .with_stale_node_policy(Duration::from_millis(100))
        .unwrap();
    let cluster = Cluster::connect(pool.clone(), policy).await.unwrap();
    let leader = cluster.register("leader", &["worker"]).await.unwrap();
    let membership = cluster.members(1).await.unwrap().remove(0);
    let lease = cluster.acquire_leadership(&leader).await.unwrap().unwrap();
    cluster.release(&lease).await.unwrap();
    let released = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(released.owner, None);
    assert_eq!(released.lease_until, None);
    assert_eq!(released.epoch, lease.epoch());
    assert!(membership_row_exists(&pool, leader.instance()).await);

    wait_past_database_deadline(&pool, membership.expires_at).await;
    let observer = cluster.register("observer", &["observer"]).await.unwrap();
    let mut health = cluster.stale_node_observer(&observer).unwrap();
    assert!(health.tick().await.unwrap().is_empty());
    assert!(membership_row_exists(&pool, leader.instance()).await);
    assert_eq!(health.tick().await.unwrap(), vec![leader.instance()]);
    assert!(!membership_row_exists(&pool, leader.instance()).await);
    let current = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(current.owner, None);
    assert_eq!(current.lease_until, None);
    assert_eq!(current.epoch, lease.epoch());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn concurrent_nodes_have_one_agent_and_one_leader_winner(pool: PgPool) {
    let peer = peer_pool(&pool).await;
    let first = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let second = Cluster::connect(peer.clone(), options("test"))
        .await
        .unwrap();
    let a = first.register("node-a", &["worker"]).await.unwrap();
    let b = second.register("node-b", &["worker"]).await.unwrap();
    assert_ne!(a.instance(), b.instance());
    let gate = Arc::new(Barrier::new(2));
    let (left, right) = tokio::join!(
        async {
            gate.wait().await;
            first.acquire(&a, "scheduler").await.unwrap()
        },
        async {
            gate.wait().await;
            second.acquire(&b, "scheduler").await.unwrap()
        },
    );
    assert_eq!(
        usize::from(left.is_some()) + usize::from(right.is_some()),
        1
    );
    assert_eq!(left.or(right).unwrap().epoch(), 1);
    let (left, right) = tokio::join!(first.acquire_leadership(&a), second.acquire_leadership(&b));
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_eq!(
        usize::from(left.is_some()) + usize::from(right.is_some()),
        1
    );
    assert_eq!(left.or(right).unwrap().agent(), LEADER_AGENT);
    assert_eq!(first.members(1).await.unwrap().len(), 1);
    assert_eq!(first.assignments(2).await.unwrap().len(), 2);
    assert_eq!(
        first
            .assignments(256)
            .await
            .unwrap()
            .iter()
            .filter(|a| a.live)
            .count(),
        2
    );
    peer.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn named_agent_release_and_operator_pause(pool: PgPool) {
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let peer = peer_pool(&pool).await;
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let contender = Cluster::connect(peer.clone(), options("test"))
        .await
        .unwrap();
    let incumbent = cluster.register("incumbent", &["worker"]).await.unwrap();
    let owner = contender.register("owner", &["worker"]).await.unwrap();
    let leader = cluster
        .acquire_leadership(&incumbent)
        .await
        .unwrap()
        .unwrap();
    let released = cluster
        .acquire(&incumbent, "cleanup")
        .await
        .unwrap()
        .unwrap();
    assert!(
        contender
            .acquire(&owner, "cleanup")
            .await
            .unwrap()
            .is_none()
    );
    cluster.release(&released).await.unwrap();
    let current = contender.acquire(&owner, "cleanup").await.unwrap().unwrap();
    assert_eq!(current.epoch(), released.epoch() + 1);

    let other = Cluster::connect(peer.clone(), options("other"))
        .await
        .unwrap();
    let other_node = other.register("other", &["worker"]).await.unwrap();
    let other_leader = other
        .acquire_leadership(&other_node)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        cluster.pause_agent(&other_leader, "cleanup").await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        contender.pause_agent(&current, "cleanup").await,
        Err(ClusterError::Invalid(_))
    ));
    for invalid in [LEADER_AGENT, "unconfigured"] {
        assert!(matches!(
            cluster.pause_agent(&leader, invalid).await,
            Err(ClusterError::Invalid(_))
        ));
    }

    let mut inflight = Scope::enroll(peer.begin().await.unwrap());
    inflight.enforce_agent(&contender, &current).await.unwrap();
    sqlx::query("INSERT INTO business VALUES(1)")
        .execute(inflight.connection())
        .await
        .unwrap();
    let mut pause = Box::pin(cluster.pause_agent(&leader, "cleanup"));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut pause)
            .await
            .is_err()
    );
    assert!(!contender.is_agent_paused("cleanup").await.unwrap());
    inflight.commit(Utc::now()).await.unwrap();
    pause.await.unwrap();
    cluster.pause_agent(&leader, "cleanup").await.unwrap();
    assert!(contender.is_agent_paused("cleanup").await.unwrap());
    let paused = contender
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == "cleanup")
        .unwrap();
    assert_eq!(paused.epoch, current.epoch());
    assert!(paused.owner.is_none() && paused.lease_until.is_none() && !paused.live);
    assert!(matches!(
        contender.renew(&current).await,
        Err(ClusterError::StaleLease)
    ));
    synchronize_namespace(&pool).await;
    let mut stale = Scope::enroll(peer.begin().await.unwrap());
    assert!(matches!(
        stale.enforce_agent(&contender, &current).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        stale.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    assert!(
        contender
            .acquire(&owner, "cleanup")
            .await
            .unwrap()
            .is_none()
    );
    eprintln!(
        "pause waited for the fenced commit, retained epoch {}, and blocked the still-live owner",
        current.epoch()
    );

    assert!(
        other
            .acquire(&other_node, "cleanup")
            .await
            .unwrap()
            .is_some()
    );
    let unrelated = contender
        .acquire(&owner, "scheduler")
        .await
        .unwrap()
        .unwrap();
    let mut scope = Scope::enroll(peer.begin().await.unwrap());
    scope.enforce_agent(&contender, &unrelated).await.unwrap();
    sqlx::query("INSERT INTO business VALUES(2)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();

    contender.leave(&owner).await.unwrap();
    cluster.leave(&incumbent).await.unwrap();
    let reopened = Cluster::connect(peer.clone(), options("test"))
        .await
        .unwrap();
    let successor = reopened.register("successor", &["worker"]).await.unwrap();
    let new_leader = reopened
        .acquire_leadership(&successor)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(new_leader.epoch(), leader.epoch() + 1);
    assert!(matches!(
        reopened.resume_agent(&leader, "cleanup").await,
        Err(ClusterError::StaleLease)
    ));
    assert!(reopened.is_agent_paused("cleanup").await.unwrap());
    assert!(
        reopened
            .acquire(&successor, "cleanup")
            .await
            .unwrap()
            .is_none()
    );
    reopened.resume_agent(&new_leader, "cleanup").await.unwrap();
    assert!(!reopened.is_agent_paused("cleanup").await.unwrap());
    let resumed = reopened
        .acquire(&successor, "cleanup")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resumed.epoch(), current.epoch() + 1);
    reopened.resume_agent(&new_leader, "cleanup").await.unwrap();
    let mut scope = Scope::enroll(peer.begin().await.unwrap());
    scope.enforce_agent(&reopened, &resumed).await.unwrap();
    sqlx::query("INSERT INTO business VALUES(3)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT value FROM business ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap(),
        vec![1, 2, 3]
    );
    eprintln!(
        "new leader epoch {} still saw the pause after both departures; explicit resume allowed agent epoch {} to commit",
        new_leader.epoch(),
        resumed.epoch()
    );
    peer.close().await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn agent_pause_upgrade_preserves_leases_and_fails_closed_for_legacy_claims(pool: PgPool) {
    let mut initial = sqlx::migrate!();
    // Start with the public schema, including newer migrations already
    // installed there, and leave only the incoming pause migration unapplied.
    initial.migrations = std::borrow::Cow::Owned(
        initial
            .iter()
            .filter(|migration| migration.version != 20261203210000)
            .cloned()
            .collect(),
    );
    initial.run(&pool).await.unwrap();
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let node = cluster
        .register("before-upgrade", &["worker"])
        .await
        .unwrap();
    // The public-base claim predicate has no pause check.
    let legacy_claim = "UPDATE raddle_cluster_agents a SET owner=$3,epoch=epoch+1,lease_until=clock_timestamp()+$4::bigint*interval '1 millisecond' WHERE namespace=$1 AND name=$2 AND EXISTS(SELECT 1 FROM raddle_cluster_members applicant WHERE applicant.namespace=a.namespace AND applicant.instance=$3 AND applicant.expires_at>clock_timestamp()) AND (owner IS NULL OR lease_until<=clock_timestamp() OR NOT EXISTS(SELECT 1 FROM raddle_cluster_members m WHERE m.namespace=a.namespace AND m.instance=a.owner AND m.expires_at>clock_timestamp())) RETURNING epoch";
    let claim = || {
        sqlx::query_scalar::<_, i64>(legacy_claim)
            .bind("test")
            .bind("cleanup")
            .bind(node.instance())
            .bind(300_000_i64)
    };
    let before = claim().fetch_one(&pool).await.unwrap();
    let old_deadline: DateTime<Utc> = sqlx::query_scalar(
        "SELECT lease_until FROM raddle_cluster_agents WHERE namespace='test' AND name='cleanup'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    Store::new(pool.clone()).migrate().await.unwrap();
    assert!(!cluster.is_agent_paused("cleanup").await.unwrap());
    let existing = cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == "cleanup")
        .unwrap();
    assert_eq!(existing.owner, Some(node.instance()));
    assert_eq!(existing.epoch, before);
    assert_eq!(existing.lease_until, Some(old_deadline));
    assert!(existing.live);
    let stale_leadership = cluster.acquire_leadership(&node).await.unwrap().unwrap();
    cluster.release(&stale_leadership).await.unwrap();
    let leadership = cluster.acquire_leadership(&node).await.unwrap().unwrap();
    assert!(matches!(
        cluster.pause_agent(&stale_leadership, "cleanup").await,
        Err(ClusterError::StaleLease)
    ));
    cluster.pause_agent(&leadership, "cleanup").await.unwrap();
    match claim().fetch_one(&pool).await.unwrap_err() {
        sqlx::Error::Database(error) => {
            assert_eq!(error.code().as_deref(), Some("23514"));
            assert_eq!(
                error.constraint(),
                Some("raddle_cluster_agents_pause_unowned")
            );
        }
        other => panic!("expected a pause constraint violation, got {other}"),
    }
    assert!(cluster.acquire(&node, "cleanup").await.unwrap().is_none());
    cluster.resume_agent(&leadership, "cleanup").await.unwrap();
    assert_eq!(claim().fetch_one(&pool).await.unwrap(), before + 1);
    eprintln!(
        "populated upgrade preserved the live lease; legacy claim failed closed during pause and succeeded at the next epoch after resume"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn heartbeat_uses_database_clock_and_dead_members_cannot_revive(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let node = cluster.register("same-machine", &["worker"]).await.unwrap();
    // A past server value makes the heartbeat change observable without sleeping.
    sqlx::query("UPDATE raddle_cluster_members SET heartbeat_at=clock_timestamp()-interval '1 hour' WHERE instance=$1")
        .bind(node.instance()).execute(&pool).await.unwrap();
    let before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    cluster.heartbeat(&node).await.unwrap();
    let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let member = cluster.members(10).await.unwrap().remove(0);
    assert!(member.heartbeat_at >= before && member.heartbeat_at <= after);
    assert_eq!((member.expires_at - member.heartbeat_at).num_seconds(), 600);
    expire_member(&pool, node.instance()).await;
    assert!(matches!(
        cluster.heartbeat(&node).await,
        Err(ClusterError::DeadMember)
    ));
    assert!(matches!(
        cluster.acquire(&node, "cleanup").await,
        Err(ClusterError::DeadMember)
    ));
    assert!(cluster.members(10).await.unwrap().is_empty());
    assert_eq!(cluster.expire_dead(1).await.unwrap(), 1);
    assert_eq!(cluster.expire_dead(1).await.unwrap(), 0);
    let restarted = cluster.register("same-machine", &["worker"]).await.unwrap();
    assert_ne!(node.instance(), restarted.instance());
    assert!(
        cluster
            .acquire(&restarted, "cleanup")
            .await
            .unwrap()
            .is_some()
    );
    assert!(matches!(
        cluster.heartbeat(&node).await,
        Err(ClusterError::DeadMember)
    ));
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn dead_members_allow_takeover_before_agent_deadline_and_reject_old_fence(pool: PgPool) {
    let peer = peer_pool(&pool).await;
    let first = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let second = Cluster::connect(peer.clone(), options("test"))
        .await
        .unwrap();
    let a = first.register("node-a", &["worker"]).await.unwrap();
    let b = second.register("node-b", &["worker"]).await.unwrap();
    let old = first.acquire(&a, "cleanup").await.unwrap().unwrap();
    expire_member(&pool, a.instance()).await;
    let assignment = first
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == "cleanup")
        .unwrap();
    assert!(!assignment.live);
    let database_now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(assignment.lease_until.unwrap() > database_now);
    let replacement = second.acquire(&b, "cleanup").await.unwrap().unwrap();
    assert_eq!(replacement.epoch(), old.epoch() + 1);
    assert!(matches!(
        first.renew(&old).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        first.release(&old).await,
        Err(ClusterError::StaleLease)
    ));
    synchronize_namespace(&pool).await;
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    let rejected = scope.enforce_agent(&first, &old).await;
    assert!(
        matches!(rejected, Err(ClusterError::StaleLease)),
        "expected stale lease after takeover, got {rejected:?}"
    );
    assert!(matches!(
        scope.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    second.renew(&replacement).await.unwrap();
    peer.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pending_coordinator_rollback_fails_fast_before_synchronized_stale_validation(
    pool: PgPool,
) {
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let old_node = cluster.register("old", &["worker"]).await.unwrap();
    let new_node = cluster.register("new", &["worker"]).await.unwrap();
    let old = cluster
        .acquire(&old_node, "cleanup")
        .await
        .unwrap()
        .unwrap();
    expire_member(&pool, old_node.instance()).await;
    let replacement = cluster
        .acquire(&new_node, "cleanup")
        .await
        .unwrap()
        .unwrap();

    let paused = Arc::new(AtomicBool::new(false));
    let resumed = Arc::new(AtomicBool::new(false));
    let released = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let controlled = PgPoolOptions::new()
        .max_connections(1)
        .after_release({
            let paused = Arc::clone(&paused);
            let resumed = Arc::clone(&resumed);
            let released = Arc::clone(&released);
            let resume = Arc::clone(&resume);
            move |_, _| {
                let pause = paused.swap(false, Ordering::SeqCst);
                let resumed = Arc::clone(&resumed);
                let released = Arc::clone(&released);
                let resume = Arc::clone(&resume);
                Box::pin(async move {
                    released.notify_one();
                    if pause {
                        tokio::time::timeout(Duration::from_secs(10), resume.notified())
                            .await
                            .expect("test must release the rollback gate");
                        resumed.store(true, Ordering::SeqCst);
                    }
                    Ok(true)
                })
            }
        })
        .connect_lazy_with((*pool.connect_options()).clone());
    let coordinator = Cluster::connect(controlled.clone(), options("test"))
        .await
        .unwrap();
    // The lazy pool has made exactly one checkout. Wait until its initial
    // after_release callback has observed the unarmed gate before arming it.
    tokio::time::timeout(Duration::from_secs(10), released.notified())
        .await
        .unwrap();
    paused.store(true, Ordering::SeqCst);
    let rejected = coordinator.release(&old).await;
    assert!(
        matches!(rejected, Err(ClusterError::StaleLease)),
        "{rejected:?}"
    );
    tokio::time::timeout(Duration::from_secs(10), released.notified())
        .await
        .unwrap();

    // SQLx queues rollback when the rejected coordinator transaction is dropped.
    // after_release runs before the pool ping that sends that queued rollback.
    let mut contended = Scope::enroll(pool.begin().await.unwrap());
    let error = contended.enforce_agent(&cluster, &old).await.unwrap_err();
    eprintln!("pending coordinator rollback rejection: {error:?}");
    match error {
        ClusterError::Database(sqlx::Error::Database(error)) => {
            assert_eq!(error.code().as_deref(), Some("55P03"));
        }
        other => panic!("expected pending-rollback namespace contention, got {other:?}"),
    }
    assert!(matches!(
        contended.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));

    resume.notify_one();
    synchronize_namespace(&pool).await;
    let mut stale = Scope::enroll(pool.begin().await.unwrap());
    let rejected = stale.enforce_agent(&cluster, &old).await;
    assert!(
        matches!(rejected, Err(ClusterError::StaleLease)),
        "{rejected:?}"
    );
    assert!(matches!(
        stale.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    cluster.renew(&replacement).await.unwrap();
    controlled.close().await;
    assert!(
        resumed.load(Ordering::SeqCst),
        "rollback gate did not resume"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn expired_lease_cannot_renew_or_release_even_without_takeover(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let a = cluster.register("a", &["worker"]).await.unwrap();
    let b = cluster.register("b", &["worker"]).await.unwrap();
    let old = cluster.acquire(&a, "cleanup").await.unwrap().unwrap();
    expire_agent(&pool, "cleanup").await;
    assert!(matches!(
        cluster.renew(&old).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        cluster.release(&old).await,
        Err(ClusterError::StaleLease)
    ));
    synchronize_namespace(&pool).await;
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    let rejected = scope.validate_lease(&cluster, &old).await;
    assert!(
        matches!(rejected, Err(ClusterError::StaleLease)),
        "expected stale expired lease, got {rejected:?}"
    );
    scope.rollback().await.unwrap();
    let fresh = cluster.acquire(&b, "cleanup").await.unwrap().unwrap();
    assert_eq!(fresh.epoch(), old.epoch() + 1);
    assert!(matches!(
        cluster.release(&old).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(cluster.acquire(&a, "cleanup").await.unwrap().is_none());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn released_and_graceful_leave_tombstones_never_reset_epoch(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let first = cluster.register("same-label", &["worker"]).await.unwrap();
    let old = cluster.acquire(&first, "cleanup").await.unwrap().unwrap();
    cluster.release(&old).await.unwrap();
    let tombstone = cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == "cleanup")
        .unwrap();
    assert_eq!(tombstone.epoch, old.epoch());
    assert!(tombstone.owner.is_none() && tombstone.lease_until.is_none() && !tombstone.live);
    let next = cluster.acquire(&first, "cleanup").await.unwrap().unwrap();
    assert_eq!(next.epoch(), old.epoch() + 1);
    assert!(matches!(
        cluster.renew(&old).await,
        Err(ClusterError::StaleLease)
    ));
    let leader = cluster.acquire_leadership(&first).await.unwrap().unwrap();
    cluster.leave(&first).await.unwrap();
    assert!(matches!(
        cluster.heartbeat(&first).await,
        Err(ClusterError::DeadMember)
    ));
    let peer = peer_pool(&pool).await;
    let restarted = Cluster::connect(peer.clone(), options("test"))
        .await
        .unwrap();
    let node = restarted.register("same-label", &["worker"]).await.unwrap();
    assert_ne!(node.instance(), first.instance());
    assert_eq!(
        restarted
            .acquire(&node, "cleanup")
            .await
            .unwrap()
            .unwrap()
            .epoch(),
        next.epoch() + 1
    );
    assert_eq!(
        restarted
            .acquire_leadership(&node)
            .await
            .unwrap()
            .unwrap()
            .epoch(),
        leader.epoch() + 1
    );
    assert!(matches!(
        restarted.release(&next).await,
        Err(ClusterError::StaleLease)
    ));
    peer.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn business_commit_rollback_and_stale_validation_use_the_same_scope(pool: PgPool) {
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let node = cluster.register("a", &["worker"]).await.unwrap();
    let lease = cluster.acquire(&node, "cleanup").await.unwrap().unwrap();
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    scope.enforce_agent(&cluster, &lease).await.unwrap();
    sqlx::query("INSERT INTO business VALUES(1)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    scope.validate_lease(&cluster, &lease).await.unwrap();
    sqlx::query("INSERT INTO business VALUES(2)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.rollback().await.unwrap();
    cluster.release(&lease).await.unwrap();
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    sqlx::query("INSERT INTO business VALUES(3)")
        .execute(scope.connection())
        .await
        .unwrap();
    assert!(matches!(
        scope.enforce_agent(&cluster, &lease).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        scope.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT value FROM business")
            .fetch_all(&pool)
            .await
            .unwrap(),
        vec![1]
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn expired_assignment_cannot_take_over_until_fenced_business_commits(pool: PgPool) {
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let peer = peer_pool(&pool).await;
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let challenger = Cluster::connect(peer.clone(), options("test"))
        .await
        .unwrap();
    let a = cluster.register("a", &["worker"]).await.unwrap();
    let b = challenger.register("b", &["worker"]).await.unwrap();
    let lease = cluster.acquire(&a, "cleanup").await.unwrap().unwrap();
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    scope.enforce_agent(&cluster, &lease).await.unwrap();
    sqlx::query("INSERT INTO business VALUES(1)")
        .execute(scope.connection())
        .await
        .unwrap();
    // Controlled expiry in this very transaction, without waiting for a long TTL.
    sqlx::query("UPDATE raddle_cluster_agents SET lease_until=clock_timestamp()-interval '1 second' WHERE name='cleanup'")
        .execute(scope.connection()).await.unwrap();
    let mut takeover = Box::pin(challenger.acquire(&b, "cleanup"));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut takeover)
            .await
            .is_err()
    );
    scope.commit(Utc::now()).await.unwrap();
    let replacement = takeover.await.unwrap().unwrap();
    assert_eq!(replacement.epoch(), lease.epoch() + 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM business")
            .fetch_one(&peer)
            .await
            .unwrap(),
        1
    );
    let mut stale = Scope::enroll(pool.begin().await.unwrap());
    assert!(matches!(
        stale.enforce_agent(&cluster, &lease).await,
        Err(ClusterError::StaleLease)
    ));
    stale.rollback().await.unwrap();
    peer.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn all_agents_use_one_lock_order_and_contending_scopes_fail_fast(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let node = cluster.register("a", &["worker"]).await.unwrap();
    let cleanup = cluster.acquire(&node, "cleanup").await.unwrap().unwrap();
    let scheduler = cluster.acquire(&node, "scheduler").await.unwrap().unwrap();
    let mut first = Scope::enroll(pool.begin().await.unwrap());
    first.enforce_agent(&cluster, &cleanup).await.unwrap();
    first.enforce_agent(&cluster, &scheduler).await.unwrap();
    let mut second = Scope::enroll(pool.begin().await.unwrap());
    let error = second
        .enforce_agent(&cluster, &scheduler)
        .await
        .unwrap_err();
    match error {
        ClusterError::Database(sqlx::Error::Database(error)) => {
            assert_eq!(error.code().as_deref(), Some("55P03"))
        }
        other => panic!("expected fail-fast namespace contention, got {other}"),
    }
    second.rollback().await.unwrap();
    first.rollback().await.unwrap();
    cluster.renew(&cleanup).await.unwrap();
    cluster.renew(&scheduler).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn stale_repeatable_read_snapshot_cannot_validate_pre_takeover_owner(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let node = cluster.register("a", &["worker"]).await.unwrap();
    let old = cluster.acquire(&node, "cleanup").await.unwrap().unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("SELECT count(*) FROM raddle_cluster_agents")
        .execute(&mut *tx)
        .await
        .unwrap();
    cluster.release(&old).await.unwrap();
    let next = cluster.acquire(&node, "cleanup").await.unwrap().unwrap();
    assert!(next.epoch() > old.epoch());
    let mut scope = Scope::enroll(tx);
    match scope.enforce_agent(&cluster, &old).await.unwrap_err() {
        ClusterError::Database(sqlx::Error::Database(error)) => {
            assert_eq!(error.code().as_deref(), Some("40001"))
        }
        other => panic!("expected serialization failure, got {other}"),
    }
    scope.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn membership_capacity_roles_namespace_and_configuration_are_enforced(pool: PgPool) {
    let policy = options("test").with_max_members(1).unwrap();
    let cluster = Cluster::connect(pool.clone(), policy.clone())
        .await
        .unwrap();
    assert!(matches!(
        cluster.register("a", &["admin"]).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        cluster.register("\n", &["worker"]).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        cluster.register(&"a".repeat(129), &["worker"]).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        cluster.register("a", &[]).await,
        Err(ClusterError::Invalid(_))
    ));
    let observer = cluster.register("observer", &["observer"]).await.unwrap();
    assert!(matches!(
        cluster.acquire(&observer, "cleanup").await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        cluster.register("b", &["worker"]).await,
        Err(ClusterError::Capacity)
    ));
    expire_member(&pool, observer.instance()).await;
    let worker = cluster.register("worker", &["worker"]).await.unwrap();
    assert_eq!(cluster.members(10).await.unwrap().len(), 1);
    assert!(matches!(
        cluster.acquire(&worker, "unconfigured").await,
        Err(ClusterError::Invalid(_))
    ));
    let lease = cluster.acquire(&worker, "cleanup").await.unwrap().unwrap();
    let other = Cluster::connect(pool.clone(), options("other"))
        .await
        .unwrap();
    assert!(matches!(
        other.heartbeat(&worker).await,
        Err(ClusterError::DeadMember)
    ));
    assert!(matches!(
        other.renew(&lease).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        Cluster::connect(pool.clone(), options("test")).await,
        Err(ClusterError::ConfigurationConflict)
    ));
    assert!(cluster.members(0).await.is_err());
    assert!(cluster.members(1025).await.is_err());
    assert!(cluster.assignments(257).await.is_err());
    assert!(cluster.expire_dead(0).await.is_err());
    cluster.leave(&worker).await.unwrap();
    assert!(cluster.members(10).await.unwrap().is_empty());
    Cluster::connect(pool.clone(), policy).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn epoch_exhaustion_fails_closed_without_wrapping_or_erasing_tombstone(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let node = cluster.register("a", &["worker"]).await.unwrap();
    sqlx::query("UPDATE raddle_cluster_agents SET epoch=$1 WHERE name='cleanup'")
        .bind(i64::MAX)
        .execute(&pool)
        .await
        .unwrap();
    match cluster.acquire(&node, "cleanup").await.unwrap_err() {
        ClusterError::Database(sqlx::Error::Database(error)) => {
            assert_eq!(error.code().as_deref(), Some("22003"))
        }
        other => panic!("expected epoch overflow rejection, got {other}"),
    }
    let assignment = cluster
        .assignments(256)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == "cleanup")
        .unwrap();
    assert_eq!(assignment.epoch, i64::MAX);
    assert!(assignment.owner.is_none());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn operation_and_server_deadlines_bound_namespace_contention(pool: PgPool) {
    let policy = options("test");
    let cluster = Cluster::connect(pool.clone(), policy.clone())
        .await
        .unwrap();
    let node = cluster.register("a", &["worker"]).await.unwrap();
    let lease = cluster.acquire(&node, "cleanup").await.unwrap().unwrap();
    let impatient = Cluster::connect(
        pool.clone(),
        policy
            .with_timing(
                Duration::from_secs(600),
                Duration::from_secs(300),
                Duration::from_millis(100),
            )
            .unwrap(),
    )
    .await
    .unwrap();
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    scope.enforce_agent(&cluster, &lease).await.unwrap();
    let error = tokio::time::timeout(Duration::from_secs(3), impatient.heartbeat(&node))
        .await
        .unwrap()
        .unwrap_err();
    match error {
        ClusterError::Timeout => {}
        ClusterError::Database(sqlx::Error::Database(error)) => {
            assert!(matches!(error.code().as_deref(), Some("55P03" | "57014")))
        }
        other => panic!("expected bounded lock/query timeout, got {other}"),
    }
    scope.rollback().await.unwrap();
    cluster.heartbeat(&node).await.unwrap();
    assert!(cluster.acquire(&node, "cleanup").await.unwrap().is_none());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn cancelling_validation_poison_scope_without_stopping_another_member(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("test"))
        .await
        .unwrap();
    let node = cluster.register("a", &["worker"]).await.unwrap();
    let other = cluster.register("b", &["worker"]).await.unwrap();
    let lease = cluster.acquire(&node, "cleanup").await.unwrap().unwrap();
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    // Poll validation until its first network suspension, then cancel it. The
    // losing future is dropped while its transaction is still owned by scope.
    tokio::select! {
        biased;
        result = scope.enforce_agent(&cluster, &lease) => panic!("validation unexpectedly completed in one poll: {result:?}"),
        () = std::future::ready(()) => {},
    }
    assert!(matches!(
        scope.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    cluster.heartbeat(&other).await.unwrap();
    assert!(
        cluster
            .acquire(&other, "scheduler")
            .await
            .unwrap()
            .is_some()
    );
    cluster.renew(&lease).await.unwrap();
}

// The process helper is inert during ordinary tests. Its own deadline bounds
// startup and database work, and it exits without running Rust destructors.
#[tokio::test]
async fn subprocess_cluster_crash_probe() {
    let Ok(url) = std::env::var("RADDLE_CLUSTER_CRASH_URL") else {
        return;
    };
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let connect: PgConnectOptions = url.parse().unwrap();
        let pool = PgPool::connect_with(connect.disable_statement_logging())
            .await
            .unwrap();
        let cluster = Cluster::connect(pool.clone(), options("crash"))
            .await
            .unwrap();
        let node = cluster
            .register("restartable-node", &["worker"])
            .await
            .unwrap();
        let lease = cluster.acquire(&node, "cleanup").await.unwrap().unwrap();
        sqlx::query("INSERT INTO cluster_exit VALUES($1,$2)")
            .bind(node.instance())
            .bind(lease.epoch())
            .execute(&pool)
            .await
            .unwrap();
        let mut scope = Scope::enroll(pool.begin().await.unwrap());
        scope.enforce_agent(&cluster, &lease).await.unwrap();
        sqlx::query("INSERT INTO business VALUES(99)")
            .execute(scope.connection())
            .await
            .unwrap();
        process::exit(29);
    })
    .await;
    panic!("crash probe missed intended exit: {result:?}");
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn abrupt_process_exit_rolls_back_fenced_work_and_restart_gets_new_owner(pool: PgPool) {
    sqlx::query("CREATE TABLE cluster_exit(instance uuid,epoch bigint)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE business(value integer)")
        .execute(&pool)
        .await
        .unwrap();
    let url = pool.connect_options().to_url_lossy().to_string();
    let outcome = tokio::task::spawn_blocking(move || {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "subprocess_cluster_crash_probe", "--nocapture"])
            .env("RADDLE_CLUSTER_CRASH_URL", url)
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(
        outcome.status.code(),
        Some(29),
        "subprocess failed to reach its intended crash point"
    );
    let (old_owner, old_epoch): (uuid::Uuid, i64) =
        sqlx::query_as("SELECT instance,epoch FROM cluster_exit")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM business")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    expire_member(&pool, old_owner).await;
    let restarted = Cluster::connect(pool.clone(), options("crash"))
        .await
        .unwrap();
    let node = restarted
        .register("restartable-node", &["worker"])
        .await
        .unwrap();
    let lease = restarted.acquire(&node, "cleanup").await.unwrap().unwrap();
    assert_ne!(lease.owner(), old_owner);
    assert_eq!(lease.epoch(), old_epoch + 1);
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    scope.enforce_agent(&restarted, &lease).await.unwrap();
    sqlx::query("INSERT INTO business VALUES(1)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT value FROM business")
            .fetch_all(&pool)
            .await
            .unwrap(),
        vec![1]
    );
}
