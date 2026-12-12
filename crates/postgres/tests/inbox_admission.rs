//! Opt-in ordinary PostgreSQL admission, real claims and persisted readback.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::inbox_admission::{Admission, Identity, Receipt};
use raddle_postgres::{Delivery, DeliveryKind, Error, FailureDisposition, RetryPolicy, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "inbox.order";
    const VERSION: u32 = 1;
}

fn order(n: u32) -> Envelope {
    Envelope::encode(&Order(n)).unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn admission_and_handled_lookup_share_the_configured_local_key(pool: PgPool) {
    let store = Store::new(pool.clone());
    for (tenant, mode) in [
        ("one", Identity::IdOnly),
        ("two", Identity::IdAndDestination),
    ] {
        let inbox = store.inbox("shop", tenant, mode).unwrap();
        let wire = order(1);
        assert_eq!(inbox.lookup(wire.id(), "orders").await.unwrap(), None);
        let result = inbox.admit(&[(&wire, "orders")]).await.unwrap();
        let pending = inbox.lookup(wire.id(), "orders").await.unwrap().unwrap();
        assert_eq!(result, Admission::Stored(vec![pending.id]));
        assert!(!pending.handled);
        let claim = store
            .claim_for(
                DeliveryKind::Local,
                "orders",
                1,
                Duration::from_secs(60),
                Utc::now(),
            )
            .await
            .unwrap()
            .remove(0);
        assert_eq!(claim.id(), pending.id);
        assert_eq!(
            inbox.lookup(wire.id(), "orders").await.unwrap(),
            Some(pending)
        );
        store
            .execution(&claim, Utc::now())
            .await
            .unwrap()
            .commit(Utc::now())
            .await
            .unwrap();
        let complete = Receipt {
            id: claim.id(),
            handled: true,
        };
        let elsewhere = inbox.lookup(wire.id(), "audit").await.unwrap();
        let result = inbox.admit(&[(&wire, "audit")]).await.unwrap();
        match mode {
            Identity::IdOnly => {
                assert_eq!(elsewhere.as_ref(), Some(&complete));
                assert_eq!(result, Admission::Duplicates(vec![0]));
            }
            Identity::IdAndDestination => {
                assert_eq!(elsewhere, None);
                let sibling = inbox.lookup(wire.id(), "audit").await.unwrap().unwrap();
                assert_eq!(result, Admission::Stored(vec![sibling.id]));
                assert!(!sibling.handled);
            }
        }
        assert_eq!(
            inbox.lookup(wire.id(), "orders").await.unwrap(),
            Some(complete)
        );
        for (source, other) in [("shop", "different"), ("other", tenant)] {
            assert_eq!(
                store
                    .inbox(source, other, mode)
                    .unwrap()
                    .lookup(wire.id(), "orders")
                    .await
                    .unwrap(),
                None
            );
        }
        let stored: (String, Vec<u8>, Option<uuid::Uuid>) = sqlx::query_as(
            "SELECT status,envelope,owner FROM raddle_jobs WHERE id=$1 AND tenant=$2",
        )
        .bind(claim.id())
        .bind(tenant)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, ("completed".into(), wire.to_vec().unwrap(), None));

        let future = order(2);
        let mut scope = store.begin().await.unwrap();
        scope
            .stage_scheduled(
                "shop",
                tenant,
                &future,
                &[Delivery::new(
                    DeliveryKind::Local,
                    "later",
                    Utc::now() + TimeDelta::hours(1),
                )],
            )
            .await
            .unwrap();
        scope.commit(Utc::now()).await.unwrap();
        assert!(
            !inbox
                .lookup(future.id(), "later")
                .await
                .unwrap()
                .unwrap()
                .handled
        );
        let rejected = order(3);
        inbox.admit(&[(&rejected, "reject")]).await.unwrap();
        let failed = store
            .claim_for(
                DeliveryKind::Local,
                "reject",
                1,
                Duration::from_secs(60),
                Utc::now(),
            )
            .await
            .unwrap()
            .remove(0);
        store
            .fail(
                &failed,
                FailureDisposition::Reject,
                RetryPolicy::default(),
                "reject",
                Utc::now(),
            )
            .await
            .unwrap();
        assert!(
            !inbox
                .lookup(rejected.id(), "reject")
                .await
                .unwrap()
                .unwrap()
                .handled
        );
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn overlapping_batches_report_only_collisions_and_never_partially_admit(pool: PgPool) {
    let store = Store::new(pool.clone());
    for (tenant, mode) in [
        ("one", Identity::IdOnly),
        ("two", Identity::IdAndDestination),
    ] {
        let inbox = store.inbox("shop", tenant, mode).unwrap();
        let (left, right, common) = (order(1), order(2), order(3));
        let other = if mode == Identity::IdOnly {
            "audit"
        } else {
            "orders"
        };
        let a = [(&left, "orders"), (&common, "orders")];
        let b = [(&common, other), (&right, "orders")];
        let (one, two) = tokio::join!(inbox.admit(&a), inbox.admit(&b));
        let (stored, lost, duplicates, index) = match (one.unwrap(), two.unwrap()) {
            (Admission::Stored(ids), Admission::Duplicates(positions)) => {
                (ids, &right, positions, 0)
            }
            (Admission::Duplicates(positions), Admission::Stored(ids)) => {
                (ids, &left, positions, 1)
            }
            results => panic!("unexpected admission: {results:?}"),
        };
        assert_eq!(stored.len(), 2);
        assert_eq!(duplicates, [index]);
        let fresh = order(4);
        assert_eq!(
            inbox
                .admit(&[(lost, "orders"), (&common, "orders"), (&fresh, "orders")])
                .await
                .unwrap(),
            Admission::Duplicates(vec![1])
        );
        assert_eq!(
            inbox
                .admit(&[(lost, "orders"), (&fresh, "orders"), (lost, other)])
                .await
                .unwrap(),
            Admission::Duplicates(vec![2])
        );
        let conflict = common
            .clone()
            .with_header("changed".into(), "yes".into())
            .unwrap();
        assert!(matches!(
            inbox
                .admit(&[(lost, "orders"), (&conflict, "orders")])
                .await,
            Err(Error::IdentityConflict)
        ));
        store.set_capacity(tenant, 3).await.unwrap();
        assert!(matches!(
            inbox.admit(&[(lost, "orders"), (&fresh, "orders")]).await,
            Err(Error::Capacity)
        ));
        let remaining: Vec<uuid::Uuid> =
            sqlx::query_scalar("SELECT id FROM raddle_jobs WHERE tenant=$1 ORDER BY sequence")
                .bind(tenant)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(remaining, stored);
        assert_eq!(inbox.lookup(lost.id(), "orders").await.unwrap(), None);
        assert_eq!(inbox.lookup(fresh.id(), "orders").await.unwrap(), None);
    }
}
