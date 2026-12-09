//! Opt-in replayable response claims in the configured SQLite file.

use chrono::{DateTime, Utc};
use sqlx::{Row, SqlitePool};
use uuid::Uuid;

use crate::Error;

/// Replayable response storage, explicitly enabled by [`crate::Store`].
///
/// Each call commits independently. Claiming and recording do not run
/// application handlers or enlist their transactions.
#[derive(Clone)]
pub struct ResponseClaims(SqlitePool);

/// Persisted claim data; the attempt token is never returned by lookup.
#[derive(Debug, Eq, PartialEq)]
pub struct StoredClaim {
    /// The original request fingerprint, unchanged by repeat claims.
    pub fingerprint: String,
    /// `None` means the winning attempt has not recorded its answer.
    pub response: Option<StoredResponse>,
}

/// The persisted response subset.
#[derive(Eq, PartialEq)]
pub struct StoredResponse {
    /// Original HTTP status (100–599).
    pub status: u16,
    /// Original UTF-8 body, if present (up to 1 MiB).
    pub body: Option<String>,
    /// Original Location, if present (up to 8 KiB).
    pub location: Option<String>,
}

impl std::fmt::Debug for StoredResponse {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StoredResponse")
            .field("status", &self.status)
            .field("body_bytes", &self.body.as_ref().map(String::len))
            .field("has_location", &self.location.is_some())
            .finish_non_exhaustive()
    }
}

impl ResponseClaims {
    pub(crate) async fn enable(pool: &SqlitePool) -> Result<Self, Error> {
        let mut transaction = pool.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS raddle_response_claims (
                 id TEXT PRIMARY KEY COLLATE BINARY NOT NULL,
                 fingerprint TEXT NOT NULL,
                 attempt BLOB NOT NULL,
                 expires_at INTEGER NOT NULL,
                 status INTEGER CHECK (status BETWEEN 100 AND 599),
                 body TEXT,
                 location TEXT
             );
             CREATE INDEX IF NOT EXISTS raddle_response_claims_expiration
                 ON raddle_response_claims(expires_at, id);",
        )
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(Self(pool.clone()))
    }

    /// Claims a caller-scoped deduplication identity with a unique, non-nil
    /// attempt token supplied by the caller. The identity and fingerprint must
    /// each be 1–256 bytes. A competing insert leaves the winning row unchanged.
    /// The expiry is stored at microsecond precision and eligibility for
    /// another claim starts only after removal.
    pub async fn try_claim(
        &self,
        id: &str,
        fingerprint: &str,
        attempt: Uuid,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, Error> {
        validate_attempt(id, attempt)?;
        if fingerprint.is_empty() || fingerprint.len() > 256 {
            return Err(Error::Invalid("invalid response fingerprint"));
        }
        let result = sqlx::query(
            "INSERT INTO raddle_response_claims (id,fingerprint,attempt,expires_at)
             VALUES (?,?,?,?) ON CONFLICT(id) DO NOTHING",
        )
        .bind(id)
        .bind(fingerprint)
        .bind(attempt.as_bytes().as_slice())
        .bind(expires_at.timestamp_micros())
        .execute(&self.0)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Reads the committed claim for an application-authorized identity.
    pub async fn find(&self, id: &str) -> Result<Option<StoredClaim>, Error> {
        validate_id(id)?;
        let row = sqlx::query(
            "SELECT fingerprint,status,body,location FROM raddle_response_claims WHERE id=?",
        )
        .bind(id)
        .fetch_optional(&self.0)
        .await?;
        row.map(|row| {
            let fingerprint = row.try_get("fingerprint")?;
            let response = match row.try_get::<Option<u16>, _>("status")? {
                Some(status) => Some(StoredResponse {
                    status,
                    body: row.try_get("body")?,
                    location: row.try_get("location")?,
                }),
                None => None,
            };
            Ok(StoredClaim {
                fingerprint,
                response,
            })
        })
        .transpose()
    }

    /// Records one immutable response. Unknown, answered, and superseded
    /// claims return `false` without changing the store.
    pub async fn record_response(
        &self,
        id: &str,
        attempt: Uuid,
        response: &StoredResponse,
    ) -> Result<bool, Error> {
        validate_attempt(id, attempt)?;
        if !(100..=599).contains(&response.status)
            || response
                .body
                .as_ref()
                .is_some_and(|body| body.len() > 1_048_576)
            || response
                .location
                .as_ref()
                .is_some_and(|location| location.len() > 8192)
        {
            return Err(Error::Invalid("invalid stored response"));
        }
        let result = sqlx::query(
            "UPDATE raddle_response_claims SET status=?,body=?,location=?
             WHERE id=? AND attempt=? AND status IS NULL",
        )
        .bind(i64::from(response.status))
        .bind(response.body.as_deref())
        .bind(response.location.as_deref())
        .bind(id)
        .bind(attempt.as_bytes().as_slice())
        .execute(&self.0)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Releases only this attempt's unanswered claim.
    pub async fn release_unanswered(&self, id: &str, attempt: Uuid) -> Result<bool, Error> {
        validate_attempt(id, attempt)?;
        let result = sqlx::query(
            "DELETE FROM raddle_response_claims WHERE id=? AND attempt=? AND status IS NULL",
        )
        .bind(id)
        .bind(attempt.as_bytes().as_slice())
        .execute(&self.0)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Removes one batch of up to `batch_size` answered and unanswered claims
    /// expiring at or before `now`. The batch size must be 1–1000. A caller can
    /// request another batch when the returned count equals the limit.
    pub async fn delete_expired(&self, now: DateTime<Utc>, batch_size: u32) -> Result<u64, Error> {
        if !(1..=1000).contains(&batch_size) {
            return Err(Error::Invalid("invalid response cleanup batch size"));
        }
        Ok(sqlx::query(
            "DELETE FROM raddle_response_claims WHERE id IN (
                 SELECT id FROM raddle_response_claims
                 WHERE expires_at<=? ORDER BY expires_at,id LIMIT ?
             )",
        )
        .bind(now.timestamp_micros())
        .bind(i64::from(batch_size))
        .execute(&self.0)
        .await?
        .rows_affected())
    }
}

fn validate_id(id: &str) -> Result<(), Error> {
    if id.is_empty() || id.len() > 256 {
        return Err(Error::Invalid("invalid response claim identity"));
    }
    Ok(())
}

fn validate_attempt(id: &str, attempt: Uuid) -> Result<(), Error> {
    validate_id(id)?;
    if attempt.is_nil() {
        return Err(Error::Invalid("invalid response claim attempt"));
    }
    Ok(())
}
