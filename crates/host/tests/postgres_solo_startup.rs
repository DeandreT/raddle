//! Explicit PostgreSQL retirement through ordinary Solo Host startup.
#![allow(clippy::unwrap_used)]

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, HostError, RestartPolicy, RuntimeMode};
use raddle_postgres::cluster::{
    AgentSpec, Cluster, ClusterError, ClusterOptions, MemberMode, NodeEventKind, NodeIdentity,
};
use raddle_postgres::{Delivery, DeliveryKind, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

const GRACE: Duration = Duration::from_secs(10);
const NODE_PROFILES: i64 = 20261205230000;

#[derive(Serialize, Deserialize)]
struct Work;

impl WireMessage for Work {
    const NAME: &'static str = "test.postgres-solo-startup";
    const VERSION: u32 = 1;
}

async fn cluster(pool: &PgPool, namespace: &str) -> Cluster {
    let options = ClusterOptions::new(
        namespace,
        &["worker"],
        vec![AgentSpec::new("work", "worker").unwrap()],
    )
    .unwrap();
    Cluster::connect(pool.clone(), options).await.unwrap()
}

async fn cluster_rows(pool: &PgPool) -> String {
    sqlx::query_scalar(
        "SELECT jsonb_build_array(
            (SELECT jsonb_agg(to_jsonb(member)-'node_id' ORDER BY namespace,instance)
                FROM raddle_cluster_members member),
            (SELECT jsonb_agg(to_jsonb(agent) ORDER BY namespace,name)
                FROM raddle_cluster_agents agent),
            (SELECT jsonb_agg(to_jsonb(event) ORDER BY namespace,instance,kind,recorded_at)
                FROM raddle_cluster_node_events event)
         )::text",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn configured_solo_retires_only_the_inactive_namespace_before_services_start(pool: PgPool) {
    let mut predecessor = sqlx::migrate!("../postgres/migrations");
    predecessor.migrations = Cow::Owned(
        predecessor
            .iter()
            .filter(|migration| migration.version != NODE_PROFILES)
            .cloned()
            .collect(),
    );
    predecessor.run(&pool).await.unwrap();
    let installed_sql = "SELECT version,checksum FROM _sqlx_migrations ORDER BY version";
    let installed: Vec<(i64, Vec<u8>)> = sqlx::query_as(installed_sql)
        .fetch_all(&pool)
        .await
        .unwrap();
    let retired = cluster(&pool, "retiring").await;
    let neighbor = cluster(&pool, "neighbor").await;
    let legacy = retired.register("legacy", &["worker"]).await.unwrap();
    let old_lease = retired.acquire(&legacy, "work").await.unwrap().unwrap();
    let legacy_peer = neighbor.register("legacy-peer", &["worker"]).await.unwrap();
    let peer_lease = neighbor
        .acquire(&legacy_peer, "work")
        .await
        .unwrap()
        .unwrap();
    let warm_peer = neighbor
        .register_with_mode("warm-peer", &["worker"], MemberMode::Warmup)
        .await
        .unwrap();
    let persisted_cluster = cluster_rows(&pool).await;

    // Both ordinary message kinds share the database and are deliberately
    // outside of the cluster membership/assignment retirement.
    let store = Store::new(pool.clone());
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let jobs = scope
        .stage(
            "fixture",
            "tenant",
            &Envelope::encode(&Work).unwrap(),
            &[
                Delivery::new(DeliveryKind::Local, "inbox", now),
                Delivery::new(DeliveryKind::Remote, "outbox", now),
            ],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    for kind in [DeliveryKind::Local, DeliveryKind::Remote] {
        assert_eq!(
            store
                .claim(kind, 1, Duration::from_secs(90), now)
                .await
                .unwrap()
                .len(),
            1
        );
    }
    let snapshot_jobs = || {
        sqlx::query_as::<_, (Uuid, Uuid, i64, Vec<u8>)>(
            "SELECT id,owner,generation,envelope FROM raddle_jobs WHERE id=ANY($1) ORDER BY id",
        )
        .bind(&jobs)
        .fetch_all(&pool)
    };
    let original_jobs = snapshot_jobs().await.unwrap();
    assert_eq!(original_jobs.len(), 2);

    store.migrate().await.unwrap();
    let upgraded: Vec<(i64, Vec<u8>)> = sqlx::query_as(installed_sql)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(upgraded.len(), installed.len() + 1);
    assert!(
        upgraded
            .iter()
            .any(|(version, _)| *version == NODE_PROFILES)
    );
    assert!(
        upgraded
            .iter()
            .filter(|(version, _)| *version != NODE_PROFILES)
            .eq(&installed)
    );
    assert_eq!(cluster_rows(&pool).await, persisted_cluster);
    assert_eq!(snapshot_jobs().await.unwrap(), original_jobs);
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT NOT EXISTS(SELECT 1 FROM raddle_cluster_node_profiles)
                 AND NOT EXISTS(SELECT 1 FROM raddle_cluster_members WHERE node_id IS NOT NULL)",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    );

    let id = Uuid::new_v4();
    let profile = NodeIdentity::new(id, "dbcontrol://retiring", "1.0").unwrap();
    let old = retired
        .register_identified(&profile, "retiring", &["worker"])
        .await
        .unwrap();
    let peer = neighbor
        .register_identified(&profile, "neighbor", &["worker"])
        .await
        .unwrap();
    assert!(
        retired
            .recent_node_events(8)
            .await
            .unwrap()
            .iter()
            .any(
                |event| event.instance == old.instance() && event.kind == NodeEventKind::Registered
            )
    );
    eprintln!(
        "populated public schema upgraded; migration checksums, custody and node audit unchanged"
    );

    let starts = Arc::new(AtomicUsize::new(0));
    let mut unconfigured = Host::with_mode(RuntimeMode::Solo, GRACE).unwrap();
    let mut refusing = Host::with_mode(RuntimeMode::Solo, GRACE).unwrap();
    for host in [&mut unconfigured, &mut refusing] {
        let starts = Arc::clone(&starts);
        host.external_service("listener", RestartPolicy::NEVER, move |_| {
            starts.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
        .unwrap();
    }
    unconfigured.run().await.unwrap();
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    refusing
        .retire_postgres_namespace_on_solo_startup(retired.clone())
        .unwrap();
    assert!(matches!(
        refusing.run().await,
        Err(HostError::SoloRetirement(ClusterError::LiveMembers))
    ));
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        retired
            .node_record(id)
            .await
            .unwrap()
            .unwrap()
            .active_instance,
        Some(old.instance())
    );
    let ownership = retired.assignments(1).await.unwrap().remove(0);
    assert_eq!(
        (ownership.owner, ownership.epoch),
        (Some(legacy.instance()), old_lease.epoch())
    );
    assert_eq!(snapshot_jobs().await.unwrap(), original_jobs);

    // Expire only the old member on the disposable fixture's clock. Keep the
    // assignment and stale profile so the service can observe their retirement.
    assert_eq!(
        sqlx::query(
            "UPDATE raddle_cluster_members SET expires_at=clock_timestamp()-interval '1 second'
             WHERE namespace=$1 AND instance=ANY($2)",
        )
        .bind(retired.namespace())
        .bind([old.instance(), legacy.instance()].as_slice())
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected(),
        2
    );
    assert!(retired.node_record(id).await.unwrap().is_some());
    let epoch = old_lease.epoch();
    let mut solo = Host::with_mode(RuntimeMode::Solo, GRACE).unwrap();
    solo.retire_postgres_namespace_on_solo_startup(retired.clone())
        .unwrap();
    assert!(
        solo.retire_postgres_namespace_on_solo_startup(neighbor.clone())
            .is_err()
    );
    let ready = Arc::new(AtomicUsize::new(0));
    solo.external_service("listener", RestartPolicy::NEVER, {
        let retired = retired.clone();
        let pool = pool.clone();
        let ready = Arc::clone(&ready);
        move |_| {
            let retired = retired.clone();
            let pool = pool.clone();
            let ready = Arc::clone(&ready);
            async move {
                assert!(retired.node_record(id).await.unwrap().is_none());
                let member_count: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM raddle_cluster_members WHERE namespace=$1",
                )
                .bind(retired.namespace())
                .fetch_one(&pool)
                .await
                .unwrap();
                assert_eq!(member_count, 0);
                let assignment = retired.assignments(1).await.unwrap().remove(0);
                assert_eq!((assignment.owner, assignment.epoch), (None, epoch));
                ready.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
    })
    .unwrap();
    solo.run().await.unwrap();
    assert_eq!(ready.load(Ordering::SeqCst), 1);
    assert_eq!(snapshot_jobs().await.unwrap(), original_jobs);
    assert_eq!(
        neighbor
            .node_record(id)
            .await
            .unwrap()
            .unwrap()
            .active_instance,
        Some(peer.instance())
    );
    neighbor.renew(&peer_lease).await.unwrap();
    assert!(
        neighbor
            .members(8)
            .await
            .unwrap()
            .iter()
            .any(|member| member.instance == warm_peer.instance()
                && member.mode == MemberMode::Warmup)
    );
    let audit = retired.recent_node_events(8).await.unwrap();
    for incarnation in [old.instance(), legacy.instance()] {
        assert!(audit.iter().any(|event| {
            event.instance == incarnation && event.kind == NodeEventKind::Registered
        }));
    }
    let replacement = retired
        .register_identified(&profile, "replacement", &["worker"])
        .await
        .unwrap();
    let new_lease = retired
        .acquire(&replacement, "work")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(new_lease.epoch(), epoch + 1);
    assert!(matches!(
        retired.renew(&old_lease).await,
        Err(ClusterError::StaleLease)
    ));
}
