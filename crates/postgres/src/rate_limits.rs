//! PostgreSQL-backed shared fixed-window admission.

use std::{num::NonZeroU32, time::Duration};

use chrono::{DateTime, Utc};
use raddle_policies::FixedWindowAcquisition;
use sqlx::PgPool;

mod clock;

const TICKS_PER_SECOND: i64 = 10_000_000;
const UTC_ORIGIN_TO_UNIX: i64 = 62_135_596_800;

/// The shared counter did not confirm an acquisition.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RateLimitError {
    /// Invalid key, limit, or window bounds.
    #[error("invalid PostgreSQL quota configuration")]
    Invalid,
    /// The request used an older or conflicting active window.
    #[error("PostgreSQL quota windows disagree")]
    WindowConflict,
    /// The database did not confirm the acquisition.
    #[error("PostgreSQL quota operation failed")]
    Database(#[from] sqlx::Error),
    /// The database clock did not respond within its deadline.
    #[error("PostgreSQL quota clock read timed out")]
    Timeout,
    /// The database returned a count outside the supported range.
    #[error("invalid PostgreSQL quota count")]
    InvalidCount,
}

/// A UTC window and capacity, at 100ns precision from 0001-01-01 UTC.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RateLimitBucket {
    start: i64,
    end: i64,
    limit: NonZeroU32,
}

impl RateLimitBucket {
    /// Constructs an explicit half-open UTC interval for an already selected
    /// policy window, including windows selected by time-of-day overrides.
    pub fn new(
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        limit: NonZeroU32,
    ) -> Result<Self, RateLimitError> {
        let start = ticks(start)?;
        let end = ticks(end)?;
        if end <= start {
            return Err(RateLimitError::Invalid);
        }
        Ok(Self { start, end, limit })
    }

    /// Aligns a global fixed-window policy independent of process startup.
    pub fn aligned(
        now: DateTime<Utc>,
        width: Duration,
        limit: NonZeroU32,
    ) -> Result<Self, RateLimitError> {
        let nanos = width.as_nanos();
        if nanos == 0 || !nanos.is_multiple_of(100) {
            return Err(RateLimitError::Invalid);
        }
        let width = i64::try_from(nanos / 100).map_err(|_| RateLimitError::Invalid)?;
        let now = ticks(now)?;
        let start = now - now % width;
        let end = start.checked_add(width).ok_or(RateLimitError::Invalid)?;
        Ok(Self { start, end, limit })
    }
}

/// An independently owned connection pool to a shared PostgreSQL quota table.
/// Pools share counters only when their configured database and schema agree.
#[derive(Clone)]
pub struct RateLimitStore {
    pool: PgPool,
}

impl RateLimitStore {
    /// Configures the storage pool without touching the database.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Creates the quota table without modifying existing counters. The
    /// configured schema must be first on the pool's search path.
    pub async fn provision(&self) -> Result<(), RateLimitError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':raddle_rate_limit_windows', 0))")
            .execute(&mut *tx).await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS raddle_rate_limit_windows (
                 scope_key bytea PRIMARY KEY,
                 start_ticks bigint NOT NULL CHECK (start_ticks >= 0),
                 end_ticks bigint NOT NULL CHECK (end_ticks > start_ticks),
                 permit_limit bigint NOT NULL CHECK (permit_limit BETWEEN 1 AND 4294967295),
                 requested numeric(20,0) NOT NULL CHECK (requested BETWEEN 0 AND 18446744073709551615)
             )",
        )
        .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Adds the whole quantity atomically, including denied requests.
    /// The configured key must encode all intended scope dimensions.
    /// A backwards clock or inconsistent active window cannot grant a permit.
    /// An I/O error is an uncertain acquisition; callers should fail closed.
    pub async fn try_acquire(
        &self,
        key: &str,
        bucket: RateLimitBucket,
        quantity: NonZeroU32,
    ) -> Result<FixedWindowAcquisition, RateLimitError> {
        if key.is_empty() || key.len() > 500 {
            return Err(RateLimitError::Invalid);
        }
        let row: Option<(bool, String)> = sqlx::query_as(
            "INSERT INTO raddle_rate_limit_windows AS bucket_state
                 (scope_key,start_ticks,end_ticks,permit_limit,requested)
             VALUES ($1,$2,$3,$4,$5::bigint)
             ON CONFLICT (scope_key) DO UPDATE SET
                 start_ticks=excluded.start_ticks,
                 end_ticks=excluded.end_ticks,
                 permit_limit=excluded.permit_limit,
                 requested=CASE WHEN bucket_state.start_ticks=excluded.start_ticks
                     THEN LEAST(18446744073709551615::numeric,bucket_state.requested+excluded.requested)
                     ELSE excluded.requested END
             WHERE bucket_state.end_ticks<=excluded.start_ticks
                OR (bucket_state.start_ticks=excluded.start_ticks AND bucket_state.end_ticks=excluded.end_ticks
                    AND bucket_state.permit_limit=excluded.permit_limit)
             RETURNING requested<=permit_limit,requested::text",
        )
        .bind(key.as_bytes()).bind(bucket.start).bind(bucket.end)
        .bind(i64::from(bucket.limit.get())).bind(i64::from(quantity.get()))
        .fetch_optional(&self.pool).await?;
        let (allowed, count) = row.ok_or(RateLimitError::WindowConflict)?;
        let current_count = count.parse().map_err(|_| RateLimitError::InvalidCount)?;
        let retry_at = (!allowed).then(|| {
            Duration::new(
                (bucket.end / TICKS_PER_SECOND) as u64,
                ((bucket.end % TICKS_PER_SECOND) * 100) as u32,
            )
        });
        Ok(FixedWindowAcquisition {
            allowed,
            current_count,
            retry_at,
        })
    }
}

fn ticks(time: DateTime<Utc>) -> Result<i64, RateLimitError> {
    let nanos = time.timestamp_subsec_nanos();
    if nanos >= 1_000_000_000 {
        return Err(RateLimitError::Invalid);
    }
    time.timestamp()
        .checked_add(UTC_ORIGIN_TO_UNIX)
        .filter(|seconds| *seconds >= 0)
        .and_then(|seconds| seconds.checked_mul(TICKS_PER_SECOND))
        .and_then(|ticks| ticks.checked_add(i64::from(nanos / 100)))
        .ok_or(RateLimitError::Invalid)
}
