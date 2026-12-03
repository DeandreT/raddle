use chrono::{DateTime, TimeDelta, Utc};
use sha2::{Digest, Sha256};

use crate::{Error, Scope, Store};

impl Store {
    /// Provisions the store's logical handler claim table before workers start.
    /// Ordinary opens and messaging migrations do not create it.
    pub async fn enable_logical_deduplication(&self) -> Result<(), Error> {
        let mut transaction = self.pool.begin().await?;
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS raddle_logical_deduplication_hashed (
                 id_hash bytea PRIMARY KEY,
                 logical_id text NOT NULL,
                 expires_at timestamptz NOT NULL
             );
             CREATE INDEX IF NOT EXISTS raddle_logical_deduplication_expiration
                 ON raddle_logical_deduplication_hashed(expires_at, id_hash);",
        )
        .execute(&mut *transaction)
        .await?;
        Ok(transaction.commit().await?)
    }

    /// Deletes one page of at most `limit` expired logical claims in this
    /// store schema. `limit` must be 1–1000. Locked claims are skipped.
    /// Expiry is inclusive and does not free a key until a caller deletes it.
    pub async fn delete_expired_logical_claims(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid("invalid logical cleanup batch size"));
        }
        let result = sqlx::query(
            "WITH expired AS (
                 SELECT id_hash FROM raddle_logical_deduplication_hashed
                 WHERE expires_at <= $1 ORDER BY expires_at, id_hash
                 LIMIT $2 FOR UPDATE SKIP LOCKED
             )
             DELETE FROM raddle_logical_deduplication_hashed claims
             USING expired WHERE claims.id_hash = expired.id_hash",
        )
        .bind(now)
        .bind(i64::from(limit))
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }
}

pub(crate) async fn try_claim(
    scope: &mut Scope<'_>,
    id: &str,
    window: TimeDelta,
) -> Result<bool, Error> {
    let expires_at = Utc::now()
        .checked_add_signed(window)
        .ok_or(Error::Invalid("logical deduplication expiry out of range"))?;
    let hash = Sha256::digest(id.as_bytes());
    let result = sqlx::query(
        "INSERT INTO raddle_logical_deduplication_hashed (id_hash, logical_id, expires_at)
         VALUES ($1, $2, $3) ON CONFLICT (id_hash) DO NOTHING",
    )
    .bind(&hash[..])
    .bind(id)
    .bind(expires_at)
    .execute(scope.connection())
    .await?;
    Ok(result.rows_affected() == 1)
}
