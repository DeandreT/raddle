use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use sqlx::SqliteConnection;
use uuid::Uuid;

use super::LogicalDeduplicationMode;
use crate::{Error, Store};

impl LogicalDeduplicationMode {
    fn table(self) -> &'static str {
        match self {
            Self::CompareByHash => "raddle_logical_deduplication_hashed",
            Self::CompareByString => "raddle_logical_deduplication",
        }
    }

    fn key(self) -> &'static str {
        match self {
            Self::CompareByHash => "id_hash",
            Self::CompareByString => "logical_id",
        }
    }

    // Detect the selected file's schema under the same writer lock as the mutation.
    async fn has_owner(self, connection: &mut SqliteConnection) -> Result<bool, Error> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?) WHERE name='envelope_id')",
        )
        .bind(self.table())
        .fetch_one(connection)
        .await?)
    }

    // Called only on conflict inside the fenced business transaction. A NULL
    // owner represents a retained key and never matches an envelope again.
    pub(super) async fn finish_reservation(
        self,
        connection: &mut SqliteConnection,
        id: &str,
        envelope: Uuid,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, Error> {
        if !self.has_owner(connection).await? {
            return Ok(false);
        }
        let sql = format!(
            "UPDATE {} SET envelope_id=NULL,expires_at=max(expires_at,?)
             WHERE {}=? AND envelope_id=?",
            self.table(),
            self.key()
        );
        let query = sqlx::query(&sql).bind(expires_at.timestamp_micros());
        let query = match self {
            Self::CompareByHash => query.bind(Sha256::digest(id.as_bytes()).to_vec()),
            Self::CompareByString => query.bind(id),
        };
        let result = query
            .bind(envelope.as_bytes().as_slice())
            .execute(connection)
            .await?;
        Ok(result.rows_affected() == 1)
    }
}

fn validate(id: &str) -> Result<(), Error> {
    if id.trim().is_empty() || id.contains('\0') || id.len() > 4096 {
        return Err(Error::Invalid("invalid logical claim identity"));
    }
    Ok(())
}

impl Store {
    /// Adds optional envelope ownership to the selected table after
    /// [`Self::enable_logical_deduplication`]. Existing claims stay ownerless.
    /// This explicit, idempotent upgrade applies to every handle using that table.
    pub async fn enable_logical_claim_recovery(&self) -> Result<(), Error> {
        let mode = self.logical_deduplication_mode();
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        if !mode.has_owner(&mut tx).await? {
            sqlx::query(&format!(
                "ALTER TABLE {} ADD COLUMN envelope_id BLOB",
                mode.table()
            ))
            .execute(&mut *tx)
            .await?;
        }
        Ok(tx.commit().await?)
    }

    /// Reserves a file-wide key without adding tenant or handler suffixes.
    /// Before upgrade the claim is ownerless. After upgrade only the original
    /// envelope can renew it, without shortening its lifetime. Callers must
    /// still ensure exclusive handling of that physical envelope.
    pub async fn reserve_logical_claim(
        &self,
        id: &str,
        envelope: Uuid,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, Error> {
        validate(id)?;
        if envelope.is_nil() {
            return Err(Error::Invalid("invalid logical claim envelope"));
        }
        let mode = self.logical_deduplication_mode();
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let owned = mode.has_owner(&mut tx).await?;
        let (columns, values) = match mode {
            LogicalDeduplicationMode::CompareByHash => ("logical_id,expires_at,id_hash", "?,?,?"),
            LogicalDeduplicationMode::CompareByString => ("logical_id,expires_at", "?,?"),
        };
        let table = mode.table();
        let key = mode.key();
        let sql = if owned {
            format!(
                "INSERT INTO {table} ({columns},envelope_id) VALUES ({values},?)
                 ON CONFLICT({key}) DO UPDATE SET expires_at=max({table}.expires_at,excluded.expires_at)
                 WHERE {table}.envelope_id=excluded.envelope_id"
            )
        } else {
            format!(
                "INSERT INTO {table} ({columns}) VALUES ({values}) ON CONFLICT({key}) DO NOTHING"
            )
        };
        let mut query = sqlx::query(&sql)
            .bind(id)
            .bind(expires_at.timestamp_micros());
        if mode == LogicalDeduplicationMode::CompareByHash {
            query = query.bind(Sha256::digest(id.as_bytes()).to_vec());
        }
        if owned {
            query = query.bind(envelope.as_bytes().as_slice());
        }
        let accepted = query.execute(&mut *tx).await?.rows_affected() == 1;
        tx.commit().await?;
        Ok(accepted)
    }

    /// Looks up a retained key without renewing it. Expired keys remain
    /// visible until explicitly released or reaped.
    pub async fn logical_claim_exists(&self, id: &str) -> Result<bool, Error> {
        validate(id)?;
        let mode = self.logical_deduplication_mode();
        let sql = format!(
            "SELECT EXISTS(SELECT 1 FROM {} WHERE {}=?)",
            mode.table(),
            mode.key()
        );
        let query = sqlx::query_scalar(&sql);
        let query = match mode {
            LogicalDeduplicationMode::CompareByHash => {
                query.bind(Sha256::digest(id.as_bytes()).to_vec())
            }
            LogicalDeduplicationMode::CompareByString => query.bind(id),
        };
        Ok(query.fetch_one(&self.pool).await?)
    }

    /// Releases only the matching reservation. `None` explicitly releases
    /// only an ownerless key, including a legacy or completed claim.
    pub async fn release_logical_claim(
        &self,
        id: &str,
        owner: Option<Uuid>,
    ) -> Result<bool, Error> {
        validate(id)?;
        let mode = self.logical_deduplication_mode();
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let owned = mode.has_owner(&mut tx).await?;
        if !owned && owner.is_some() {
            tx.rollback().await?;
            return Ok(false);
        }
        let guard = if owned { " AND envelope_id IS ?" } else { "" };
        let sql = format!("DELETE FROM {} WHERE {}=?{guard}", mode.table(), mode.key());
        let query = sqlx::query(&sql);
        let mut query = match mode {
            LogicalDeduplicationMode::CompareByHash => {
                query.bind(Sha256::digest(id.as_bytes()).to_vec())
            }
            LogicalDeduplicationMode::CompareByString => query.bind(id),
        };
        if owned {
            query = query.bind(owner.map(|uuid| uuid.as_bytes().to_vec()));
        }
        let released = query.execute(&mut *tx).await?.rows_affected() == 1;
        tx.commit().await?;
        Ok(released)
    }
}
