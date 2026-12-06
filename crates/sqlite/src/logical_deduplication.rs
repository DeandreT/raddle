use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use sha2::{Digest, Sha256};
use sqlx::{SqliteConnection, SqlitePool};
use uuid::Uuid;

use crate::Error;

pub(crate) const ID_HEADER: &str = "deduplication-id";

/// Logical key scope and retention for a worker registration.
pub struct LogicalDeduplication {
    pub(crate) window: Duration,
    pub(crate) chain_scoped: bool,
}

impl From<Duration> for LogicalDeduplication {
    fn from(window: Duration) -> Self {
        Self {
            window,
            chain_scoped: false,
        }
    }
}

impl LogicalDeduplication {
    /// Scopes keys to this registration's stable subscription and message
    /// contract. Configure each of the separately registered chains this way.
    /// Replica workers must use the same names; neither tenant nor envelope
    /// identity is added. This works with either store comparison mode.
    pub fn for_chain(window: Duration) -> Self {
        Self {
            window,
            chain_scoped: true,
        }
    }
}

pub(crate) fn chain_suffix(subscription: &str, contract: &str) -> String {
    // Like Wolverine's handler suffix, this goes on the ID before comparison.
    // Stable Rust registration names replace CLR handler type names.
    let mut hash = Sha256::new();
    hash.update((subscription.len() as u64).to_be_bytes());
    hash.update(subscription.as_bytes());
    hash.update(contract.as_bytes());
    format!("|h:{:x}", hash.finalize())
}

/// How an opted-in SQLite store compares logical message IDs.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum LogicalDeduplicationMode {
    /// Binary SHA-256 of the exact UTF-8 ID, with readable text for diagnosis.
    #[default]
    CompareByHash,
    /// Exact `TEXT` key using SQLite's binary collation.
    CompareByString,
}

impl LogicalDeduplicationMode {
    pub(crate) async fn enable(self, pool: &SqlitePool) -> Result<(), Error> {
        let schema = match self {
            Self::CompareByHash => {
                "CREATE TABLE IF NOT EXISTS raddle_logical_deduplication_hashed (
             id_hash BLOB PRIMARY KEY NOT NULL,
             logical_id TEXT NOT NULL,
             expires_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS raddle_logical_deduplication_expiration
             ON raddle_logical_deduplication_hashed(expires_at,id_hash);"
            }
            Self::CompareByString => {
                "CREATE TABLE IF NOT EXISTS raddle_logical_deduplication (
             logical_id TEXT PRIMARY KEY COLLATE BINARY NOT NULL,
             expires_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS raddle_logical_deduplication_string_expiration
             ON raddle_logical_deduplication(expires_at,logical_id);"
            }
        };
        let mut transaction = pool.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::raw_sql(schema).execute(&mut *transaction).await?;
        Ok(transaction.commit().await?)
    }

    pub(crate) async fn try_claim(
        self,
        connection: &mut SqliteConnection,
        logical_id: &str,
        window: TimeDelta,
        envelope: Uuid,
    ) -> Result<bool, Error> {
        let expires_at = Utc::now()
            .checked_add_signed(window)
            .ok_or(Error::Invalid("logical deduplication expiry out of range"))?;
        let hash = match self {
            Self::CompareByHash => Some(Sha256::digest(logical_id.as_bytes())),
            Self::CompareByString => None,
        };
        let table = self.claim_table();
        let key = self.key_column();
        let (columns, values) = match self {
            Self::CompareByHash => ("id_hash,logical_id,expires_at", "?,?,?"),
            Self::CompareByString => ("logical_id,expires_at", "?,?"),
        };
        let has_owner = self.has_owner(connection).await?;
        // An abandoned reservation remains recoverable until this business
        // transaction commits. A committed claim refuses even the same envelope.
        let conflict = if has_owner {
            format!(
                "DO UPDATE SET envelope_id=NULL, expires_at=max({table}.expires_at, excluded.expires_at)
                 WHERE {table}.envelope_id=?"
            )
        } else {
            "DO NOTHING".into()
        };
        let sql = format!(
            "INSERT INTO {table} ({columns}) VALUES ({values}) ON CONFLICT({key}) {conflict}"
        );
        let insert = sqlx::query(&sql);
        let insert = match &hash {
            Some(hash) => insert.bind(&hash[..]),
            None => insert,
        };
        let insert = insert.bind(logical_id).bind(expires_at.timestamp_micros());
        let insert = if has_owner {
            insert.bind(envelope.as_bytes().as_slice())
        } else {
            insert
        };
        let result = insert.execute(connection).await?;
        Ok(result.rows_affected() == 1)
    }

    pub(crate) async fn delete_expired(
        self,
        pool: &SqlitePool,
        now: DateTime<Utc>,
        batch_size: u32,
    ) -> Result<u64, Error> {
        if !(1..=1000).contains(&batch_size) {
            return Err(Error::Invalid("invalid logical cleanup batch size"));
        }
        let delete = match self {
            Self::CompareByHash => {
                "DELETE FROM raddle_logical_deduplication_hashed WHERE id_hash IN (
                 SELECT id_hash FROM raddle_logical_deduplication_hashed
                 WHERE expires_at<=? ORDER BY expires_at,id_hash LIMIT ?
             )"
            }
            Self::CompareByString => {
                "DELETE FROM raddle_logical_deduplication WHERE logical_id IN (
                 SELECT logical_id FROM raddle_logical_deduplication
                 WHERE expires_at<=? ORDER BY expires_at,logical_id LIMIT ?
             )"
            }
        };
        let mut removed = 0;
        loop {
            let count = sqlx::query(delete)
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
}
