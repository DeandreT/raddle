//! File-wide reservations on independently opened SQLite connections.
#![allow(clippy::unwrap_used)]

use chrono::{TimeDelta, Utc};
use raddle_sqlite::{LogicalDeduplicationMode as Mode, Store};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const KEY: &str = "invoice-José";

#[tokio::test]
async fn explicit_upgrade_preserves_ownerless_claims_and_only_changes_selected_table() {
    for (mode, other) in [
        (Mode::CompareByHash, Mode::CompareByString),
        (Mode::CompareByString, Mode::CompareByHash),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("legacy.sqlite");
        let store = Store::open(&file)
            .await
            .unwrap()
            .with_logical_deduplication_mode(mode);
        store.migrate().await.unwrap();
        assert!(store.enable_logical_claim_recovery().await.is_err());
        store.enable_logical_deduplication().await.unwrap();
        let neighbor = store.clone().with_logical_deduplication_mode(other);
        neighbor.enable_logical_deduplication().await.unwrap();
        let owner = Uuid::new_v4();
        let end = Utc::now() + TimeDelta::hours(1);
        assert!(store.reserve_logical_claim(KEY, owner, end).await.unwrap());
        assert!(!store.reserve_logical_claim(KEY, owner, end).await.unwrap());
        assert!(!store.release_logical_claim(KEY, Some(owner)).await.unwrap());
        store.enable_logical_claim_recovery().await.unwrap();
        store.enable_logical_claim_recovery().await.unwrap();
        assert!(store.logical_claim_exists(KEY).await.unwrap());
        assert!(!store.reserve_logical_claim(KEY, owner, end).await.unwrap());
        assert!(!store.release_logical_claim(KEY, Some(owner)).await.unwrap());
        assert!(store.release_logical_claim(KEY, None).await.unwrap());
        assert!(
            neighbor
                .reserve_logical_claim(KEY, owner, end)
                .await
                .unwrap()
        );
        assert!(
            !neighbor
                .reserve_logical_claim(KEY, owner, end)
                .await
                .unwrap()
        );
        assert!(neighbor.release_logical_claim(KEY, None).await.unwrap());
        store.close().await;
    }
}

#[tokio::test]
async fn only_the_winning_uuid_can_renew_and_release_after_reopen() {
    for mode in [Mode::CompareByHash, Mode::CompareByString] {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("claims.sqlite");
        let path = file.as_path();
        let open = || async {
            Store::open(path)
                .await
                .unwrap()
                .with_logical_deduplication_mode(mode)
        };
        let left = open().await;
        let right = open().await;
        left.enable_logical_deduplication().await.unwrap();
        left.enable_logical_claim_recovery().await.unwrap();
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let now = Utc::now();
        let past = now - TimeDelta::minutes(1);
        let end = now + TimeDelta::hours(1);
        let (first, second) = tokio::join!(
            left.reserve_logical_claim(KEY, a, past),
            right.reserve_logical_claim(KEY, b, past)
        );
        let (owner, rival) = match (first.unwrap(), second.unwrap()) {
            (true, false) => (a, b),
            (false, true) => (b, a),
            other => panic!("expected exactly one reservation: {other:?}"),
        };
        left.close().await;
        let left = open().await;
        assert!(!left.reserve_logical_claim(KEY, rival, end).await.unwrap());
        assert!(left.reserve_logical_claim(KEY, owner, end).await.unwrap());
        assert!(right.reserve_logical_claim(KEY, owner, past).await.unwrap());
        assert!(right.logical_claim_exists(KEY).await.unwrap());
        assert!(!right.logical_claim_exists("invoice-Jose").await.unwrap());
        let mut tx = left.begin().await.unwrap();
        let sql = if mode == Mode::CompareByHash {
            "SELECT logical_id,envelope_id,expires_at FROM raddle_logical_deduplication_hashed
             WHERE id_hash=?"
        } else {
            "SELECT logical_id,envelope_id,expires_at FROM raddle_logical_deduplication
             WHERE logical_id=?"
        };
        let query = sqlx::query_as::<_, (String, Vec<u8>, i64)>(sql);
        let row = if mode == Mode::CompareByHash {
            query.bind(Sha256::digest(KEY.as_bytes()).to_vec())
        } else {
            query.bind(KEY)
        }
        .fetch_one(tx.connection())
        .await
        .unwrap();
        tx.rollback().await.unwrap();
        assert_eq!(row.0, KEY);
        assert_eq!(row.1.as_slice(), owner.as_bytes());
        assert_eq!(row.2, end.timestamp_micros());
        assert!(!left.release_logical_claim(KEY, None).await.unwrap());
        assert!(!right.release_logical_claim(KEY, Some(rival)).await.unwrap());
        assert!(left.release_logical_claim(KEY, Some(owner)).await.unwrap());
        assert!(right.reserve_logical_claim(KEY, rival, past).await.unwrap());
        assert!(!left.release_logical_claim(KEY, Some(owner)).await.unwrap());
        assert!(left.logical_claim_exists(KEY).await.unwrap());
        assert_eq!(
            right.delete_expired_logical_claims(now, 1).await.unwrap(),
            1
        );
        assert!(!left.logical_claim_exists(KEY).await.unwrap());
        left.close().await;
        right.close().await;
    }
}
