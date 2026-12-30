//! Scoped outgoing maintenance against real PostgreSQL custody.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind, Error, JobStatus, OutgoingMaintenance, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Notice(u32);

impl WireMessage for Notice {
    const NAME: &'static str = "outgoing.maintenance";
    const VERSION: u32 = 1;
}

async fn stage(
    store: &Store,
    tenant: &str,
    envelope: &Envelope,
    kind: DeliveryKind,
    route: &str,
    at: DateTime<Utc>,
) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let jobs = scope
        .stage("test", tenant, envelope, &[Delivery::new(kind, route, at)])
        .await
        .unwrap();
    scope.commit(at).await.unwrap();
    jobs[0]
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a disposable PostgreSQL fixture"]
async fn discards_releases_and_deletes_only_selected_remote_custody(pool: PgPool) {
    let store = Store::new(pool.clone());
    let now = Utc::now();
    let before = now - TimeDelta::minutes(1);
    let envelope = Envelope::encode(&Notice(1)).unwrap();
    let expired = stage(
        &store,
        "north",
        &envelope,
        DeliveryKind::Remote,
        "send",
        before,
    )
    .await;
    let old = store
        .claim_for(
            DeliveryKind::Remote,
            "send",
            1,
            Duration::from_secs(1),
            before,
        )
        .await
        .unwrap()
        .remove(0);
    assert_eq!(old.id(), expired);
    let active = stage(
        &store,
        "north",
        &Envelope::encode(&Notice(2)).unwrap(),
        DeliveryKind::Remote,
        "send",
        now,
    )
    .await;
    // The ordinary claimer skips the row temporarily locked by an actual
    // database transaction, which lets the second row receive a live lease.
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM raddle_jobs WHERE id=$1 FOR UPDATE")
        .bind(expired)
        .execute(&mut *lock)
        .await
        .unwrap();
    let live = store
        .claim_for(
            DeliveryKind::Remote,
            "send",
            1,
            Duration::from_secs(60),
            now,
        )
        .await
        .unwrap()
        .remove(0);
    assert_eq!(live.id(), active);
    lock.commit().await.unwrap();

    let future = now + TimeDelta::hours(1);
    let doomed = stage(
        &store,
        "north",
        &Envelope::encode(&Notice(3)).unwrap(),
        DeliveryKind::Remote,
        "send",
        future,
    )
    .await;
    let tenant_neighbor = stage(
        &store,
        "south",
        &envelope,
        DeliveryKind::Remote,
        "send",
        future,
    )
    .await;
    let route_neighbor = stage(
        &store,
        "north",
        &envelope,
        DeliveryKind::Remote,
        "other",
        future,
    )
    .await;
    let local = stage(
        &store,
        "north",
        &envelope,
        DeliveryKind::Local,
        "send",
        future,
    )
    .await;
    let discard = [doomed, active, tenant_neighbor, route_neighbor, local];
    let release = [expired];

    // A late audit failure rolls both transitions back.
    sqlx::query("ALTER TABLE raddle_discard_audit ADD CHECK (actor <> 'refused')")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        store
            .discard_and_release_outgoing("north", "send", &discard, &release, "refused", "fixture")
            .await
            .is_err()
    );
    assert_eq!(
        store
            .inspect("north", expired)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Active
    );
    assert_eq!(
        store
            .inspect("north", doomed)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Ready
    );
    assert_eq!(
        store
            .discard_and_release_outgoing(
                "north", "send", &discard, &release, "operator", "fixture"
            )
            .await
            .unwrap(),
        OutgoingMaintenance {
            discarded: 1,
            released: 1
        }
    );
    assert_eq!(
        store
            .discard_and_release_outgoing(
                "north", "send", &discard, &release, "operator", "fixture"
            )
            .await
            .unwrap(),
        OutgoingMaintenance::default()
    );
    assert_eq!(
        store
            .inspect("north", doomed)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Discarded
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_discard_audit WHERE job_id=$1")
            .bind(doomed)
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    let renewed = store
        .claim_for(
            DeliveryKind::Remote,
            "send",
            1,
            Duration::from_secs(60),
            now,
        )
        .await
        .unwrap()
        .remove(0);
    assert_eq!(renewed.id(), expired);
    assert_eq!(
        renewed.envelope().unwrap().to_vec().unwrap(),
        envelope.to_vec().unwrap()
    );
    assert!(matches!(
        store.complete(&old, before).await,
        Err(Error::StaleClaim)
    ));
    assert_eq!(
        store
            .delete_outgoing("north", "send", &[active, expired, doomed])
            .await
            .unwrap(),
        0
    );
    store.complete(&renewed, now).await.unwrap();
    assert_eq!(
        store
            .delete_outgoing("north", "send", &[expired])
            .await
            .unwrap(),
        1
    );

    let mut batch = Vec::new();
    for value in [4, 5] {
        batch.push(
            stage(
                &store,
                "north",
                &Envelope::encode(&Notice(value)).unwrap(),
                DeliveryKind::Remote,
                "send",
                future,
            )
            .await,
        );
    }
    batch.extend([tenant_neighbor, route_neighbor, local, doomed]);
    assert_eq!(
        store
            .delete_outgoing("north", "send", &batch)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .delete_outgoing("north", "send", &batch)
            .await
            .unwrap(),
        0
    );
    assert!(
        store
            .inspect("south", tenant_neighbor)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .inspect("north", route_neighbor)
            .await
            .unwrap()
            .is_some()
    );
    assert!(store.inspect("north", local).await.unwrap().is_some());
}
