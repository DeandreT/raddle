use chrono::{DateTime, TimeDelta, Utc};
use sha2::{Digest, Sha256};
use sqlx::{SqliteConnection, SqlitePool};

use crate::Error;

pub(crate) async fn enable(pool: &SqlitePool) -> Result<(), Error> {
    let mut transaction = pool.begin_with("BEGIN IMMEDIATE").await?;
    sqlx::raw_sql(
        "CREATE TABLE IF NOT EXISTS raddle_logical_deduplication_hashed (
             id_hash BLOB PRIMARY KEY NOT NULL,
             logical_id TEXT NOT NULL,
             expires_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS raddle_logical_deduplication_expiration
             ON raddle_logical_deduplication_hashed(expires_at,id_hash);",
    )
    .execute(&mut *transaction)
    .await?;
    Ok(transaction.commit().await?)
}

pub(crate) async fn try_claim(
    connection: &mut SqliteConnection,
    logical_id: &str,
    window: TimeDelta,
) -> Result<bool, Error> {
    let expires_at = Utc::now()
        .checked_add_signed(window)
        .ok_or(Error::Invalid("logical deduplication expiry out of range"))?;
    let hash = Sha256::digest(logical_id.as_bytes());
    let result = sqlx::query(
        "INSERT INTO raddle_logical_deduplication_hashed (id_hash,logical_id,expires_at)
         VALUES (?,?,?) ON CONFLICT(id_hash) DO NOTHING",
    )
    .bind(&hash[..])
    .bind(logical_id)
    .bind(expires_at.timestamp_micros())
    .execute(connection)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub(crate) async fn delete_expired(
    pool: &SqlitePool,
    now: DateTime<Utc>,
    batch_size: u32,
) -> Result<u64, Error> {
    if !(1..=1000).contains(&batch_size) {
        return Err(Error::Invalid("invalid logical cleanup batch size"));
    }
    let mut removed = 0;
    loop {
        let count = sqlx::query(
            "DELETE FROM raddle_logical_deduplication_hashed WHERE id_hash IN (
                 SELECT id_hash FROM raddle_logical_deduplication_hashed
                 WHERE expires_at<=? ORDER BY expires_at,id_hash LIMIT ?
             )",
        )
        .bind(now.timestamp_micros())
        .bind(i64::from(batch_size))
        .execute(pool)
        .await?
        .rows_affected();
        removed += count;
        if count < u64::from(batch_size) {
            return Ok(removed);
        }
    }
}
