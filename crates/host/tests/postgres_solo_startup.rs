//! Explicit PostgreSQL retirement through ordinary Solo Host startup.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, HostError, RestartPolicy, RuntimeMode};
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, NodeIdentity};
use raddle_postgres::{Delivery, DeliveryKind, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

const GRACE: Duration = Duration::from_secs(10);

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

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn configured_solo_retires_only_the_inactive_namespace_before_services_start(pool: PgPool) {
    let retired = cluster(&pool, "retiring").await;
    let neighbor = cluster(&pool, "neighbor").await;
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
    let old_lease = retired.acquire(&old, "work").await.unwrap().unwrap();
    let peer_lease = neighbor.acquire(&peer, "work").await.unwrap().unwrap();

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
        sqlx::query_as::<_, (Uuid, Uuid, i64)>(
            "SELECT id,owner,generation FROM raddle_jobs WHERE id=ANY($1) ORDER BY id",
        )
        .bind(&jobs)
        .fetch_all(&pool)
    };
    let original_jobs = snapshot_jobs().await.unwrap();
    assert_eq!(original_jobs.len(), 2);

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
        (Some(old.instance()), old_lease.epoch())
    );
    assert_eq!(snapshot_jobs().await.unwrap(), original_jobs);

    // Expire only the old member on the disposable fixture's clock. Keep the
    // assignment and stale profile so the service can observe their retirement.
    assert_eq!(
        sqlx::query(
            "UPDATE raddle_cluster_members SET expires_at=clock_timestamp()-interval '1 second'
             WHERE namespace=$1 AND instance=$2",
        )
        .bind(retired.namespace())
        .bind(old.instance())
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected(),
        1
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
