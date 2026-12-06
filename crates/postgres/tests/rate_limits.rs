//! Cross-client PostgreSQL fixed-window quota semantics.
#![allow(clippy::unwrap_used)]

use std::{num::NonZeroU32, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle_postgres::rate_limits::{RateLimitBucket, RateLimitError, RateLimitStore};
use sqlx::{PgPool, postgres::PgPoolOptions};

fn quantity(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).unwrap()
}

#[test]
fn bucket_validation_and_utc_alignment_are_independent_of_process_time() {
    let at = DateTime::from_timestamp(1_717_171_100, 0).unwrap();
    let width = Duration::from_secs(60);
    for offset in [0, 1] {
        let now = at + TimeDelta::seconds(offset);
        assert_eq!(
            RateLimitBucket::aligned(at, width, quantity(2)).unwrap(),
            RateLimitBucket::aligned(now, width, quantity(2)).unwrap()
        );
    }
    assert!(matches!(
        RateLimitBucket::new(at, at, quantity(2)),
        Err(RateLimitError::Invalid)
    ));
    assert!(matches!(
        RateLimitBucket::aligned(at, Duration::from_nanos(1), quantity(2)),
        Err(RateLimitError::Invalid)
    ));
}

#[sqlx::test]
#[ignore = "requires a task-owned PostgreSQL fixture"]
async fn independent_pools_share_weighted_counts_and_preserve_the_next_window(pool: PgPool) {
    let other = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let first = RateLimitStore::new(pool.clone());
    let second = RateLimitStore::new(other);
    let (first_setup, second_setup) = tokio::join!(first.provision(), second.provision());
    first_setup.unwrap();
    second_setup.unwrap();
    let start = DateTime::<Utc>::from_timestamp(1_717_171_200, 0).unwrap();
    let end = start + TimeDelta::minutes(1);
    let bucket = RateLimitBucket::new(start, end, quantity(2)).unwrap();
    let key = "tenant.north/orders";
    for worker in [&first, &second] {
        assert!(
            worker
                .try_acquire(key, bucket, quantity(1))
                .await
                .unwrap()
                .allowed
        );
    }
    let denied = first.try_acquire(key, bucket, quantity(1)).await.unwrap();
    assert!(!denied.allowed);
    assert_eq!(denied.current_count, 3);
    assert_eq!(
        denied.retry_at,
        Some(Duration::from_secs(end.timestamp() as u64 + 62_135_596_800))
    );
    let next = RateLimitBucket::new(end, end + TimeDelta::minutes(1), quantity(2)).unwrap();
    let after = second.try_acquire(key, next, quantity(1)).await.unwrap();
    assert!(after.allowed);
    assert_eq!(after.current_count, 1);
    assert!(matches!(
        first.try_acquire(key, bucket, quantity(1)).await,
        Err(RateLimitError::WindowConflict)
    ));
    assert!(
        first
            .try_acquire("tenant.south/orders", next, quantity(1))
            .await
            .unwrap()
            .allowed
    );

    let weighted = RateLimitBucket::new(start, end, quantity(3)).unwrap();
    let (left, right) = tokio::join!(
        first.try_acquire("weighted", weighted, quantity(2)),
        second.try_acquire("weighted", weighted, quantity(2)),
    );
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_ne!(left.allowed, right.allowed);
    let granted = if left.allowed { left } else { right };
    let denied = if left.allowed { right } else { left };
    assert_eq!(granted.current_count, 2);
    assert_eq!(denied.current_count, 4);
    first.provision().await.unwrap();
    let reopened = RateLimitStore::new(pool.clone());
    assert_eq!(
        reopened
            .try_acquire("weighted", weighted, quantity(1))
            .await
            .unwrap()
            .current_count,
        5
    );
    let conflicting = RateLimitBucket::new(start, end, quantity(4)).unwrap();
    assert!(matches!(
        reopened
            .try_acquire("weighted", conflicting, quantity(1))
            .await,
        Err(RateLimitError::WindowConflict)
    ));
    assert_eq!(
        reopened
            .try_acquire("weighted", weighted, quantity(1))
            .await
            .unwrap()
            .current_count,
        6
    );
    pool.close().await;
    assert!(matches!(
        reopened
            .try_acquire("weighted", weighted, quantity(1))
            .await,
        Err(RateLimitError::Database(_))
    ));
}

#[sqlx::test]
#[ignore = "requires a task-owned PostgreSQL fixture"]
async fn quota_clock_reads_database_time_and_refuses_a_closed_pool(pool: PgPool) {
    let store = RateLimitStore::new(pool.clone());
    let before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let sampled = store.now().await.unwrap();
    let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(before <= sampled && sampled <= after);
    pool.close().await;
    assert!(matches!(
        store.now().await,
        Err(RateLimitError::Database(_))
    ));
}
