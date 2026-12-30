//! Opt-in PostgreSQL checks for cluster event history and populated upgrades.
#![allow(clippy::unwrap_used)]

use std::borrow::Cow;
use std::time::Duration;

use raddle_postgres::Store;
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, NodeEventKind};
use sqlx::{PgPool, postgres::PgPoolOptions, types::Json};
use uuid::Uuid;

fn options(namespace: &str) -> ClusterOptions {
    ClusterOptions::new(
        namespace,
        &["worker"],
        vec![AgentSpec::leader("worker").unwrap()],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(60),
        Duration::from_secs(10),
    )
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn database_event_age_respects_namespace_page_and_count_floor(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("orders"))
        .await
        .unwrap();
    let peer = Cluster::connect(pool.clone(), options("shipping"))
        .await
        .unwrap();
    for label in ["first", "second", "fresh", "protected"] {
        cluster.register(label, &["worker"]).await.unwrap();
    }
    peer.register("neighbor", &["worker"]).await.unwrap();
    sqlx::query(
        "UPDATE raddle_cluster_node_events SET recorded_at=statement_timestamp()-interval '2 hours'
         WHERE label<>'fresh'",
    )
    .execute(&pool)
    .await
    .unwrap();
    // Inspect the actual delete statement as well as its effects: a client
    // cutoff can produce the same rows when both clocks happen to agree.
    sqlx::raw_sql(
        "CREATE FUNCTION verify_event_clock() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF position('statement_timestamp() -' in current_query()) = 0 THEN
                 RAISE EXCEPTION 'event cutoff must use database time';
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER verify_event_clock AFTER DELETE ON raddle_cluster_node_events
         FOR EACH STATEMENT EXECUTE FUNCTION verify_event_clock();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let age = Duration::from_secs(3600);
    assert_eq!(
        cluster
            .prune_node_events_older_than(age, 0, 1)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        cluster
            .prune_node_events_older_than(age, 1, 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        cluster
            .prune_node_events_older_than(age, 1, 10)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        cluster
            .prune_node_events_older_than(age, 1, 10)
            .await
            .unwrap(),
        0
    );
    let remaining = cluster.recent_node_events(10).await.unwrap();
    assert_eq!(
        remaining
            .iter()
            .map(|event| event.label.as_str())
            .collect::<Vec<_>>(),
        ["protected", "fresh"]
    );
    assert_eq!(peer.recent_node_events(10).await.unwrap().len(), 1);
    assert_eq!(cluster.members(10).await.unwrap().len(), 4);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn recent_events_survive_departure_expiry_and_reopen(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("orders"))
        .await
        .unwrap();
    let other = Cluster::connect(pool.clone(), options("shipping"))
        .await
        .unwrap();
    assert!(cluster.recent_node_events(10).await.unwrap().is_empty());
    let first = cluster.register("worker", &["worker"]).await.unwrap();
    let second = cluster.register("worker", &["worker"]).await.unwrap();
    let neighbor = other.register("worker", &["worker"]).await.unwrap();
    assert_ne!(first.instance(), second.instance());
    let members = cluster.members(10).await.unwrap();
    let first_registered_at = members
        .iter()
        .find(|member| member.instance == first.instance())
        .unwrap()
        .heartbeat_at;

    assert!(matches!(
        other.leave(&first).await,
        Err(ClusterError::DeadMember)
    ));
    cluster.heartbeat(&first).await.unwrap();
    cluster.leave(&first).await.unwrap();
    assert!(matches!(
        cluster.leave(&first).await,
        Err(ClusterError::DeadMember)
    ));
    assert_eq!(
        cluster.members(10).await.unwrap()[0].instance,
        second.instance()
    );
    cluster.leave(&second).await.unwrap();

    let expiry_policy = options("expiry")
        .with_timing(
            Duration::from_millis(100),
            Duration::from_secs(60),
            Duration::from_secs(10),
        )
        .unwrap();
    let expiry = Cluster::connect(pool.clone(), expiry_policy.clone())
        .await
        .unwrap();
    let expired = expiry.register("worker", &["worker"]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(expiry.expire_dead(10).await.unwrap(), 1);
    assert!(matches!(
        expiry.leave(&expired).await,
        Err(ClusterError::DeadMember)
    ));
    assert!(expiry.members(10).await.unwrap().is_empty());

    let connect = (*pool.connect_options()).clone();
    pool.close().await;
    let reopened = PgPoolOptions::new().connect_with(connect).await.unwrap();
    let cluster = Cluster::connect(reopened.clone(), options("orders"))
        .await
        .unwrap();
    let other = Cluster::connect(reopened.clone(), options("shipping"))
        .await
        .unwrap();
    let expiry = Cluster::connect(reopened.clone(), expiry_policy)
        .await
        .unwrap();
    assert!(cluster.members(10).await.unwrap().is_empty());
    assert_eq!(
        other.members(10).await.unwrap()[0].instance,
        neighbor.instance()
    );

    let history = cluster.recent_node_events(10).await.unwrap();
    let summaries: Vec<_> = history
        .iter()
        .map(|event| {
            (
                event.namespace.as_str(),
                event.instance,
                event.label.as_str(),
                event.kind,
            )
        })
        .collect();
    assert_eq!(
        summaries,
        [
            (
                "orders",
                second.instance(),
                "worker",
                NodeEventKind::Departed
            ),
            (
                "orders",
                first.instance(),
                "worker",
                NodeEventKind::Departed
            ),
            (
                "orders",
                second.instance(),
                "worker",
                NodeEventKind::Registered
            ),
            (
                "orders",
                first.instance(),
                "worker",
                NodeEventKind::Registered
            ),
        ]
    );
    assert_eq!(history[3].recorded_at, first_registered_at);
    assert_eq!(
        cluster.recent_node_events(1).await.unwrap()[0].instance,
        second.instance()
    );
    assert!(matches!(
        cluster.recent_node_events(0).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        cluster.recent_node_events(1025).await,
        Err(ClusterError::Invalid(_))
    ));
    let neighbors = other.recent_node_events(10).await.unwrap();
    assert_eq!(neighbors.len(), 1);
    assert_eq!(neighbors[0].namespace, "shipping");
    assert_eq!(neighbors[0].instance, neighbor.instance());
    let expired_events = expiry.recent_node_events(10).await.unwrap();
    assert_eq!(expired_events.len(), 1);
    assert_eq!(expired_events[0].instance, expired.instance());
    assert_eq!(expired_events[0].kind, NodeEventKind::Registered);
    eprintln!(
        "reopened database: orders retained four ordered transitions after both members left; shipping kept its own live incarnation; real expiry produced no departure"
    );
    reopened.close().await;
}

async fn migration_checksums(pool: &PgPool) -> Vec<(i64, Vec<u8>)> {
    sqlx::query_as("SELECT version,checksum FROM _sqlx_migrations WHERE success ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn node_history_prunes_only_older_rows_and_zero_retention_disables_cleanup(pool: PgPool) {
    let cluster = Cluster::connect(pool.clone(), options("orders"))
        .await
        .unwrap();
    let other = Cluster::connect(pool.clone(), options("shipping"))
        .await
        .unwrap();
    assert_eq!(cluster.prune_old_node_events(2, 1).await.unwrap(), 0);
    let first = cluster.register("first", &["worker"]).await.unwrap();
    let neighbor = other.register("neighbor", &["worker"]).await.unwrap();
    let neighbor_leader = other.acquire_leadership(&neighbor).await.unwrap().unwrap();
    cluster.leave(&first).await.unwrap();
    let second = cluster.register("second", &["worker"]).await.unwrap();
    cluster.leave(&second).await.unwrap();

    let independent = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let reader = Cluster::connect(independent.clone(), options("orders"))
        .await
        .unwrap();
    assert_eq!(reader.prune_old_node_events(0, 1).await.unwrap(), 0);
    assert_eq!(cluster.recent_node_events(10).await.unwrap().len(), 4);
    assert_eq!(reader.prune_old_node_events(2, 1).await.unwrap(), 1);
    assert_eq!(cluster.recent_node_events(10).await.unwrap().len(), 3);
    assert_eq!(reader.prune_old_node_events(2, 1).await.unwrap(), 1);
    assert_eq!(reader.prune_old_node_events(2, 1).await.unwrap(), 0);
    let kept = cluster.recent_node_events(10).await.unwrap();
    assert_eq!(
        kept.iter()
            .map(|event| (event.instance, event.kind))
            .collect::<Vec<_>>(),
        [
            (second.instance(), NodeEventKind::Departed),
            (second.instance(), NodeEventKind::Registered)
        ],
    );
    assert_eq!(other.recent_node_events(10).await.unwrap().len(), 1);
    other.renew(&neighbor_leader).await.unwrap();
    other.leave(&neighbor).await.unwrap();
    independent.close().await;
    eprintln!(
        "empty and zero-retain cleanup are safe; paged cleanup retains the newest events and leaves the neighboring leader intact"
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn node_event_upgrade_preserves_populated_membership_and_checksums(pool: PgPool) {
    const NODE_EVENTS: i64 = 20261203220000;
    let catalog = Store::migration_catalog();
    let target = catalog.partition_point(|m| m.version < NODE_EVENTS);
    assert_eq!(catalog[target].version, NODE_EVENTS);
    let prefix = |end| sqlx::migrate::Migrator {
        migrations: Cow::Borrowed(&catalog[..end]),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    let checksums = |end| {
        catalog[..end]
            .iter()
            .filter(|m| m.migration_type.is_up_migration())
            .map(|m| (m.version, m.checksum.to_vec()))
            .collect::<Vec<_>>()
    };
    prefix(target).run(&pool).await.unwrap();
    let options = options("legacy").with_max_members(1).unwrap();
    let cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let legacy = Uuid::new_v4();
    let before: Json<serde_json::Value> = sqlx::query_scalar(
        "INSERT INTO raddle_cluster_members AS m
             (namespace,instance,label,roles,registered_at,heartbeat_at,expires_at)
         VALUES ('legacy',$1,'legacy-worker',ARRAY['worker'],now(),now(),now()+interval '10 minutes')
         RETURNING to_jsonb(m)",
    )
    .bind(legacy)
    .fetch_one(&pool)
    .await
    .unwrap();
    let original_checksums = migration_checksums(&pool).await;
    assert_eq!(original_checksums, checksums(target));

    prefix(target + 1).run(&pool).await.unwrap();
    let migrated_checksums = migration_checksums(&pool).await;
    assert_eq!(migrated_checksums, checksums(target + 1));
    assert_eq!(migrated_checksums.len(), original_checksums.len() + 1);
    let after: Json<serde_json::Value> =
        sqlx::query_scalar("SELECT to_jsonb(m) FROM raddle_cluster_members m WHERE instance=$1")
            .bind(legacy)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(after.0, before.0);
    assert!(cluster.recent_node_events(10).await.unwrap().is_empty());

    // Current membership reads need warmup, and reconnect needs agent authority.
    Store::new(pool.clone()).migrate().await.unwrap();
    let reopened = Cluster::connect(pool.clone(), options).await.unwrap();
    assert_eq!(migration_checksums(&pool).await, checksums(catalog.len()));
    let current: Json<serde_json::Value> = sqlx::query_scalar(
        "SELECT to_jsonb(m) FROM raddle_cluster_members m
         WHERE namespace='legacy' AND instance=$1 AND NOT warmup AND node_id IS NULL",
    )
    .bind(legacy)
    .fetch_one(&pool)
    .await
    .unwrap();
    for (key, value) in before.0.as_object().unwrap() {
        assert_eq!(current.0.get(key), Some(value));
    }
    let members = reopened.members(10).await.unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].instance, legacy);
    assert!(matches!(
        reopened.register("over-capacity", &["worker"]).await,
        Err(ClusterError::Capacity)
    ));
    assert!(reopened.recent_node_events(10).await.unwrap().is_empty());
    eprintln!(
        "populated upgrade preserved the exact legacy membership row and prior SQLx checksums; it created no synthetic history"
    );
}
