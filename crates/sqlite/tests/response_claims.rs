//! Native replayable responses in disposable, independently opened SQLite files.
#![allow(clippy::unwrap_used)]

use std::path::Path;

use chrono::{DateTime, TimeDelta, Utc};
use raddle_sqlite::{ResponseClaims, Store, StoredClaim, StoredResponse};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use uuid::Uuid;

fn cutoff() -> DateTime<Utc> {
    DateTime::from_timestamp_secs(1_800_000_000).unwrap()
}

fn no_content() -> StoredResponse {
    StoredResponse {
        status: 204,
        body: None,
        location: None,
    }
}

async fn open_claims(path: &Path) -> (Store, ResponseClaims) {
    let store = Store::open(path).await.unwrap();
    let claims = store.enable_response_claims().await.unwrap();
    (store, claims)
}

#[tokio::test]
async fn opt_in_claim_and_answer_survive_separate_opens() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("responses.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    // Inspect only provisioning here; all claim operations use the public store.
    let probe = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    let response_table_count = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM sqlite_schema
             WHERE type='table' AND name='raddle_response_claims'",
        )
        .fetch_one(&probe)
    };
    assert_eq!(response_table_count().await.unwrap(), 0);
    let claims = store.enable_response_claims().await.unwrap();
    assert_eq!(response_table_count().await.unwrap(), 1);
    probe.close().await;

    let attempt = Uuid::new_v4();
    let other = Uuid::new_v4();
    let expiry = cutoff() + TimeDelta::hours(1);
    assert!(
        claims
            .try_claim("order:42", "original", attempt, expiry)
            .await
            .unwrap()
    );
    assert!(
        claims
            .try_claim("order:43", "empty", other, expiry)
            .await
            .unwrap()
    );
    store.close().await;

    let (writer, claims) = open_claims(&path).await;
    assert_eq!(claims.find("order:unknown").await.unwrap(), None);
    assert!(
        !claims
            .try_claim("order:42", "different", other, cutoff())
            .await
            .unwrap()
    );
    assert_eq!(
        claims.find("order:42").await.unwrap(),
        Some(StoredClaim {
            fingerprint: "original".into(),
            response: None,
        })
    );
    let answer = StoredResponse {
        status: 201,
        body: Some(format!("{{\"order\":\"{}\"}}", "é🌱".repeat(6000))),
        location: Some("/orders/42".into()),
    };
    assert!(
        !claims
            .record_response("order:42", other, &answer)
            .await
            .unwrap()
    );
    assert!(
        claims
            .record_response("order:42", attempt, &answer)
            .await
            .unwrap()
    );
    assert!(
        claims
            .record_response("order:43", other, &no_content())
            .await
            .unwrap()
    );
    writer.close().await;

    let (reader, claims) = open_claims(&path).await;
    assert!(
        !claims
            .record_response("order:42", attempt, &no_content())
            .await
            .unwrap()
    );
    assert!(
        !claims
            .release_unanswered("order:42", attempt)
            .await
            .unwrap()
    );
    assert!(
        !claims
            .try_claim("order:42", "repeat", other, expiry)
            .await
            .unwrap()
    );
    assert_eq!(
        claims.find("order:42").await.unwrap(),
        Some(StoredClaim {
            fingerprint: "original".into(),
            response: Some(answer),
        })
    );
    assert_eq!(
        claims.find("order:43").await.unwrap(),
        Some(StoredClaim {
            fingerprint: "empty".into(),
            response: Some(no_content()),
        })
    );
    assert_eq!(claims.delete_expired(cutoff(), 2).await.unwrap(), 0);
    reader.close().await;
    directory.close().unwrap();
}

#[tokio::test]
async fn only_the_owner_can_release_an_unanswered_claim() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("responses.sqlite");
    let (first, original) = open_claims(&path).await;
    let (second, observer) = open_claims(&path).await;
    let first_attempt = Uuid::new_v4();
    let next_attempt = Uuid::new_v4();
    let expiry = cutoff() + TimeDelta::hours(1);

    assert!(
        !observer
            .record_response("order:42", first_attempt, &no_content())
            .await
            .unwrap()
    );
    assert!(
        !observer
            .release_unanswered("order:42", first_attempt)
            .await
            .unwrap()
    );
    assert!(
        original
            .try_claim("order:42", "old", first_attempt, expiry)
            .await
            .unwrap()
    );
    assert!(
        !observer
            .release_unanswered("order:42", next_attempt)
            .await
            .unwrap()
    );
    assert!(
        observer
            .release_unanswered("order:42", first_attempt)
            .await
            .unwrap()
    );
    assert!(
        !original
            .release_unanswered("order:42", first_attempt)
            .await
            .unwrap()
    );
    assert_eq!(original.find("order:42").await.unwrap(), None);
    assert!(
        original
            .try_claim("order:42", "new", next_attempt, expiry)
            .await
            .unwrap()
    );
    assert_eq!(
        observer.find("order:42").await.unwrap(),
        Some(StoredClaim {
            fingerprint: "new".into(),
            response: None,
        })
    );
    first.close().await;
    second.close().await;
    directory.close().unwrap();
}

#[tokio::test]
async fn concurrent_file_connections_elect_one_attempt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("responses.sqlite");
    let (left_store, left) = open_claims(&path).await;
    let (right_store, right) = open_claims(&path).await;
    let left_attempt = Uuid::new_v4();
    let right_attempt = Uuid::new_v4();
    let expiry = cutoff() + TimeDelta::hours(1);
    let (left_result, right_result) = tokio::join!(
        left.try_claim("order:42", "left", left_attempt, expiry),
        right.try_claim("order:42", "right", right_attempt, expiry),
    );
    let left_won = left_result.unwrap();
    assert_ne!(left_won, right_result.unwrap());
    let (fingerprint, winner, loser) = if left_won {
        ("left", left_attempt, right_attempt)
    } else {
        ("right", right_attempt, left_attempt)
    };
    assert!(
        !right
            .record_response("order:42", loser, &no_content())
            .await
            .unwrap()
    );
    assert!(
        right
            .record_response("order:42", winner, &no_content())
            .await
            .unwrap()
    );
    assert_eq!(
        left.find("order:42").await.unwrap(),
        Some(StoredClaim {
            fingerprint: fingerprint.into(),
            response: Some(no_content()),
        })
    );
    left_store.close().await;
    right_store.close().await;
    directory.close().unwrap();
}

#[tokio::test]
async fn batched_expiry_preserves_live_rows_and_fences_a_reaped_attempt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("responses.sqlite");
    let (writer, claims) = open_claims(&path).await;
    let now = cutoff();
    let next = now + TimeDelta::microseconds(1);
    let stale = Uuid::new_v4();
    let fresh = Uuid::new_v4();
    let expired = ["old-answered", "old-unanswered", "third", "fourth", "fifth"];
    for id in expired {
        assert!(claims.try_claim(id, "old", stale, now).await.unwrap());
    }
    assert!(
        claims
            .record_response("old-answered", stale, &no_content())
            .await
            .unwrap()
    );
    assert!(claims.try_claim("live", "live", fresh, next).await.unwrap());
    assert!(
        !claims
            .try_claim("old-unanswered", "new", fresh, next)
            .await
            .unwrap()
    );
    writer.close().await;

    let (reaper, claims) = open_claims(&path).await;
    assert_eq!(claims.delete_expired(now, 2).await.unwrap(), 2);
    assert_eq!(claims.delete_expired(now, 2).await.unwrap(), 2);
    assert_eq!(claims.delete_expired(now, 2).await.unwrap(), 1);
    assert_eq!(claims.delete_expired(now, 2).await.unwrap(), 0);
    reaper.close().await;

    let (reader, claims) = open_claims(&path).await;
    for id in expired {
        assert_eq!(claims.find(id).await.unwrap(), None, "{id}");
    }
    assert_eq!(
        claims.find("live").await.unwrap(),
        Some(StoredClaim {
            fingerprint: "live".into(),
            response: None,
        })
    );
    assert!(
        claims
            .try_claim("old-unanswered", "new", fresh, next)
            .await
            .unwrap()
    );
    assert!(
        !claims
            .record_response("old-unanswered", stale, &no_content())
            .await
            .unwrap()
    );
    assert!(
        !claims
            .release_unanswered("old-unanswered", stale)
            .await
            .unwrap()
    );
    assert_eq!(
        claims.find("old-unanswered").await.unwrap(),
        Some(StoredClaim {
            fingerprint: "new".into(),
            response: None,
        })
    );
    assert!(
        claims
            .record_response("old-unanswered", fresh, &no_content())
            .await
            .unwrap()
    );
    reader.close().await;
    directory.close().unwrap();
}
