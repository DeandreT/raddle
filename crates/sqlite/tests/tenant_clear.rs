//! File- and tenant-scoped SQLite custody clearing with ordinary worker custody.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_sqlite::{
    ClearedCustody, CustodyCounts, Delivery, DeliveryKind, Error, FailureDisposition, Store,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Item(u32);

impl WireMessage for Item {
    const NAME: &'static str = "clear.item";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn clear_requires_the_actual_file_and_cannot_remove_live_leases_or_neighbor_state() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("custody.db");
    let other_path = directory.path().join("other.db");
    let store = Store::open(&path).await.unwrap();
    let other = Store::open(&other_path).await.unwrap();
    store.migrate().await.unwrap();
    other.migrate().await.unwrap();
    store.set_capacity("north", 17).await.unwrap();
    let now = Utc::now();
    let original = Envelope::encode(&Item(7)).unwrap();
    let local = Delivery::new(DeliveryKind::Local, "work", now);
    let remote = Delivery::new(DeliveryKind::Remote, "notify", now);
    let booking = Delivery::new(DeliveryKind::Local, "later", now + TimeDelta::hours(1));
    let mut scope = store.begin().await.unwrap();
    sqlx::query("CREATE TABLE business(total INTEGER); INSERT INTO business VALUES(55)")
        .execute(scope.connection())
        .await
        .unwrap();
    let original_delivery = scope
        .stage("ingress", "north", &original, &[local.clone(), remote])
        .await
        .unwrap()[0];
    scope
        .stage_scheduled(
            "ingress",
            "north",
            &original,
            std::slice::from_ref(&booking),
        )
        .await
        .unwrap();
    scope
        .stage("ingress", "south", &original, std::slice::from_ref(&local))
        .await
        .unwrap();
    scope
        .stage_scheduled("ingress", "south", &original, &[booking])
        .await
        .unwrap();
    let migrations = sqlx::query_as::<_, (i64, Vec<u8>)>(
        "SELECT version,checksum FROM _sqlx_migrations ORDER BY version",
    )
    .fetch_all(scope.connection())
    .await
    .unwrap();
    scope.commit(now).await.unwrap();

    let rejected = store
        .claim_for(DeliveryKind::Local, "work", 1, Duration::from_secs(30), now)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(rejected.tenant(), "north");
    store
        .fail(&rejected, FailureDisposition::Reject, now)
        .await
        .unwrap();
    assert!(
        store
            .replay("north", original_delivery, "operator", "repair", now)
            .await
            .unwrap()
    );
    // Replay assigns a new availability; claim both same-ID destinations in
    // sequence so neither a pending neighbor nor a live lease goes unnoticed.
    let claims = store
        .claim_for(DeliveryKind::Local, "work", 2, Duration::from_secs(30), now)
        .await
        .unwrap();
    assert_eq!(claims.len(), 2);
    assert!(matches!(
        store.clear_tenant_custody(&path, "north").await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store.clear_tenant_custody(&other_path, "north").await,
        Err(Error::Invalid(_))
    ));
    for claim in &claims {
        store
            .execution(claim, now)
            .await
            .unwrap()
            .commit(now)
            .await
            .unwrap();
    }
    let existing = store.custody_counts("south").await.unwrap();
    assert_eq!(
        existing,
        CustodyCounts {
            scheduled: 1,
            handled: 1,
            ..CustodyCounts::default()
        }
    );
    assert_eq!(
        store.clear_tenant_custody(&path, "north").await.unwrap(),
        ClearedCustody {
            deliveries: 3,
            replay_records: 1
        }
    );
    assert_eq!(
        store.clear_tenant_custody(&path, "north").await.unwrap(),
        ClearedCustody {
            deliveries: 0,
            replay_records: 0
        }
    );
    assert_eq!(
        store.custody_counts("north").await.unwrap(),
        CustodyCounts::default()
    );
    assert_eq!(store.custody_counts("south").await.unwrap(), existing);
    assert_eq!(
        other.custody_counts("north").await.unwrap(),
        CustodyCounts::default()
    );
    let mut scope = store.begin().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT total FROM business")
            .fetch_one(scope.connection())
            .await
            .unwrap(),
        55
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT max_pending FROM raddle_quotas WHERE tenant='north'")
            .fetch_one(scope.connection())
            .await
            .unwrap(),
        17
    );
    assert_eq!(
        sqlx::query_as::<_, (i64, Vec<u8>)>(
            "SELECT version,checksum FROM _sqlx_migrations ORDER BY version"
        )
        .fetch_all(scope.connection())
        .await
        .unwrap(),
        migrations
    );
    let fresh = scope
        .stage("ingress", "north", &original, &[local])
        .await
        .unwrap()[0];
    assert_ne!(fresh, original_delivery);
    scope.commit(now).await.unwrap();
    store.close().await;
    other.close().await;
}
