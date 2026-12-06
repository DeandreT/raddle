use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use sqlx::SqliteConnection;
use uuid::Uuid;

use super::Store;
use crate::{Error, LogicalDeduplicationMode};

impl Store {
    /// Adds envelope ownership to the selected existing logical claim table.
    /// Opt in explicitly; original claim records stay ownerless.
    pub async fn enable_logical_claim_recovery(&self) -> Result<(), Error> {
        let table = self.logical_deduplication_mode.claim_table();
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        if !self.logical_deduplication_mode.has_owner(&mut tx).await? {
            sqlx::query(&format!("ALTER TABLE {table} ADD COLUMN envelope_id BLOB"))
                .execute(&mut *tx)
                .await?;
        }
        Ok(tx.commit().await?)
    }

    /// Reserves a store-wide logical ID. With recovery enabled, the same
    /// original envelope can renew a reservation without releasing it first.
    /// The caller still enforces exclusive handling of that physical envelope.
    pub async fn reserve_logical_claim(
        &self,
        id: &str,
        envelope: Uuid,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, Error> {
        validate_id(id)?;
        if envelope.is_nil() {
            return Err(Error::Invalid("invalid logical claim envelope"));
        }
        let mode = self.logical_deduplication_mode;
        let table = mode.claim_table();
        let (columns, values, key) = match mode {
            LogicalDeduplicationMode::CompareByHash => {
                ("id_hash,logical_id,expires_at", "?,?,?", "id_hash")
            }
            LogicalDeduplicationMode::CompareByString => {
                ("logical_id,expires_at", "?,?", "logical_id")
            }
        };
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let owns = mode.has_owner(&mut tx).await?;
        let sql = if owns {
            format!(
                "INSERT INTO {table}({columns},envelope_id) VALUES({values},?)
                 ON CONFLICT({key}) DO UPDATE SET expires_at=max({table}.expires_at,excluded.expires_at)
                 WHERE {table}.envelope_id=excluded.envelope_id"
            )
        } else {
            format!("INSERT INTO {table}({columns}) VALUES({values}) ON CONFLICT({key}) DO NOTHING")
        };
        let query = sqlx::query(&sql);
        let query = match mode {
            LogicalDeduplicationMode::CompareByHash => {
                query.bind(Sha256::digest(id.as_bytes()).to_vec())
            }
            LogicalDeduplicationMode::CompareByString => query,
        };
        let query = query.bind(id).bind(expires_at.timestamp_micros());
        let query = if owns {
            query.bind(envelope.as_bytes().as_slice())
        } else {
            query
        };
        let inserted = query.execute(&mut *tx).await?.rows_affected() == 1;
        tx.commit().await?;
        Ok(inserted)
    }

    /// Checks a logical claim without acquiring or renewing it.
    pub async fn logical_claim_exists(&self, id: &str) -> Result<bool, Error> {
        validate_id(id)?;
        let mode = self.logical_deduplication_mode;
        let sql = format!(
            "SELECT EXISTS(SELECT 1 FROM {} WHERE {}=?)",
            mode.claim_table(),
            mode.key_column()
        );
        let query = sqlx::query_scalar(&sql);
        let result = match mode {
            LogicalDeduplicationMode::CompareByHash => {
                query
                    .bind(Sha256::digest(id.as_bytes()).to_vec())
                    .fetch_one(&self.pool)
                    .await?
            }
            LogicalDeduplicationMode::CompareByString => {
                query.bind(id).fetch_one(&self.pool).await?
            }
        };
        Ok(result)
    }

    /// Releases a claim only for the exact owner. `None` releases only an
    /// ownerless claim, including one written before recovery was enabled.
    pub async fn release_logical_claim(
        &self,
        id: &str,
        owner: Option<Uuid>,
    ) -> Result<bool, Error> {
        validate_id(id)?;
        let mode = self.logical_deduplication_mode;
        let table = mode.claim_table();
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let owns = mode.has_owner(&mut tx).await?;
        if !owns && owner.is_some() {
            tx.rollback().await?;
            return Ok(false);
        }
        let guard = if owns { " AND envelope_id IS ?" } else { "" };
        let sql = format!("DELETE FROM {table} WHERE {}=?{guard}", mode.key_column());
        let query = sqlx::query(&sql);
        let query = match mode {
            LogicalDeduplicationMode::CompareByHash => {
                query.bind(Sha256::digest(id.as_bytes()).to_vec())
            }
            LogicalDeduplicationMode::CompareByString => query.bind(id),
        };
        let query = if owns {
            query.bind(owner.as_ref().map(|id| id.as_bytes().as_slice()))
        } else {
            query
        };
        let released = query.execute(&mut *tx).await?.rows_affected() == 1;
        tx.commit().await?;
        Ok(released)
    }
}

impl LogicalDeduplicationMode {
    pub(crate) fn claim_table(self) -> &'static str {
        match self {
            Self::CompareByHash => "raddle_logical_deduplication_hashed",
            Self::CompareByString => "raddle_logical_deduplication",
        }
    }

    pub(crate) fn key_column(self) -> &'static str {
        match self {
            Self::CompareByHash => "id_hash",
            Self::CompareByString => "logical_id",
        }
    }

    pub(crate) async fn has_owner(self, connection: &mut SqliteConnection) -> Result<bool, Error> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?) WHERE name='envelope_id')",
        )
        .bind(self.claim_table())
        .fetch_one(connection)
        .await?)
    }
}

fn validate_id(id: &str) -> Result<(), Error> {
    if id.trim().is_empty() || id.contains('\0') || id.len() > 4096 {
        return Err(Error::Invalid("invalid logical claim identity"));
    }
    Ok(())
}
