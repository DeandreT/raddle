//! Payload-free SQLite custody state through real staging and settlement.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_sqlite::{
    CustodyCounts, Delivery, DeliveryKind, DeliveryStatus, FailureDisposition, Store,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Item(u32);

impl WireMessage for Item {
    const NAME: &'static str = "custody.sample";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn custody_counts_and_exact_status_follow_staging_and_settlement() {
    let fixture = tempfile::tempdir().unwrap();
    let path = fixture.path().join("state.db");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let now = Utc::now();
    let envelope = Envelope::encode(&Item(1)).unwrap();
    let id = envelope.id();
    let status =
        |destination, kind| store.delivery_status("ingress", "north", destination, kind, id);
    assert_eq!(
        store.custody_counts("north").await.unwrap(),
        CustodyCounts::default()
    );
    assert_eq!(status("work", DeliveryKind::Local).await.unwrap(), None);
    let mut scope = store.begin().await.unwrap();
    scope
        .stage(
            "ingress",
            "north",
            &envelope,
            &[
                Delivery::new(DeliveryKind::Local, "work", now),
                Delivery::new(DeliveryKind::Local, "reject", now),
                Delivery::new(DeliveryKind::Remote, "work", now),
            ],
        )
        .await
        .unwrap();
    scope
        .stage_scheduled(
            "ingress",
            "north",
            &envelope,
            &[Delivery::new(
                DeliveryKind::Local,
                "later",
                now + TimeDelta::days(1),
            )],
        )
        .await
        .unwrap();
    scope
        .stage(
            "ingress",
            "south",
            &envelope,
            &[Delivery::new(DeliveryKind::Local, "work", now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    assert_eq!(
        status("work", DeliveryKind::Local).await.unwrap(),
        Some(DeliveryStatus::Pending)
    );
    assert_eq!(
        status("later", DeliveryKind::Local).await.unwrap(),
        Some(DeliveryStatus::Scheduled)
    );
    assert_eq!(status("missing", DeliveryKind::Local).await.unwrap(), None);
    assert_eq!(
        store
            .delivery_status("other", "north", "work", DeliveryKind::Local, id)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store.custody_counts("north").await.unwrap(),
        CustodyCounts {
            incoming: 2,
            outgoing: 1,
            scheduled: 1,
            ..CustodyCounts::default()
        }
    );

    // Complete on a separate trusted destination so the held or completed
    // same-message rows in the peer tenant remain independently observable.
    let local = store
        .claim_for(DeliveryKind::Local, "work", 1, Duration::from_secs(30), now)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(local.tenant(), "north");
    assert_eq!(
        status("work", DeliveryKind::Local).await.unwrap(),
        Some(DeliveryStatus::Claimed)
    );
    assert_eq!(store.custody_counts("north").await.unwrap().incoming, 2);
    store
        .execution(&local, now)
        .await
        .unwrap()
        .commit(now)
        .await
        .unwrap();
    let rejected = store
        .claim_for(
            DeliveryKind::Local,
            "reject",
            1,
            Duration::from_secs(30),
            now,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    store
        .fail(&rejected, FailureDisposition::Reject, now)
        .await
        .unwrap();
    let outgoing = store
        .claim_for(
            DeliveryKind::Remote,
            "work",
            1,
            Duration::from_secs(30),
            now,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.complete(&outgoing, now).await.unwrap();
    assert_eq!(
        status("work", DeliveryKind::Local).await.unwrap(),
        Some(DeliveryStatus::Handled)
    );
    assert_eq!(
        status("work", DeliveryKind::Remote).await.unwrap(),
        Some(DeliveryStatus::Published)
    );
    assert_eq!(
        status("reject", DeliveryKind::Local).await.unwrap(),
        Some(DeliveryStatus::DeadLettered)
    );
    assert_eq!(
        store.custody_counts("north").await.unwrap(),
        CustodyCounts {
            scheduled: 1,
            dead_lettered: 1,
            handled: 1,
            ..CustodyCounts::default()
        }
    );
    assert_eq!(
        store
            .delivery_status("ingress", "south", "work", DeliveryKind::Local, id)
            .await
            .unwrap(),
        Some(DeliveryStatus::Pending)
    );
    assert_eq!(store.custody_counts("south").await.unwrap().incoming, 1);
    store.close().await;
    let reopened = Store::open(&path).await.unwrap();
    assert_eq!(reopened.custody_counts("north").await.unwrap().handled, 1);
    assert_eq!(
        reopened
            .delivery_status("ingress", "north", "reject", DeliveryKind::Local, id)
            .await
            .unwrap(),
        Some(DeliveryStatus::DeadLettered)
    );
    reopened.close().await;
}
