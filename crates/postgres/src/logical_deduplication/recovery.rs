use chrono::{DateTime, Utc};
use sqlx::PgConnection;
use uuid::Uuid;

use super::{LogicalDeduplicationMode, claim_hash, claim_in};
use crate::{Error, Store};

impl Store {
    /// Adds envelope ownership to the selected existing logical claim table.
    /// Run separately from handler work after enabling the selected mode.
    /// Retained claims stay ownerless and continue to block repeats.
    pub async fn enable_logical_claim_recovery(&self) -> Result<(), Error> {
        let table = self.logical_deduplication_mode.table();
        sqlx::query(&format!(
            "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS envelope_id uuid"
        ))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Reserves the logical ID in this store schema, independent of handler
    /// chains or tenant names. Only the same original envelope can renew an
    /// owned claim. The caller must also ensure exclusive handling of that
    /// physical envelope. Before recovery setup, claims are ownerless.
    pub async fn reserve_logical_claim(
        &self,
        id: &str,
        envelope: Uuid,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let mode = self.logical_deduplication_mode;
        mode.validate_id(id)?;
        if envelope.is_nil() {
            return Err(Error::Invalid("invalid logical claim envelope"));
        }
        let mut connection = self.pool.acquire().await?;
        if !mode.has_envelope_column(&mut connection).await? {
            return claim_in(&mut connection, mode, "", id, expires_at, None).await;
        }
        let result = match mode {
            LogicalDeduplicationMode::CompareByHash => {
                sqlx::query(
                    "INSERT INTO raddle_logical_deduplication_hashed (id_hash,logical_id,expires_at,envelope_id)
                     VALUES ($1,$2,$3,$4) ON CONFLICT (id_hash) DO UPDATE
                     SET expires_at=GREATEST(raddle_logical_deduplication_hashed.expires_at, EXCLUDED.expires_at)
                     WHERE raddle_logical_deduplication_hashed.envelope_id=EXCLUDED.envelope_id",
                )
                .bind(claim_hash("", id).as_slice())
                .bind(id)
                .bind(expires_at)
                .bind(envelope)
                .execute(&mut *connection)
                .await?
            }
            LogicalDeduplicationMode::CompareByString => {
                sqlx::query(
                    "INSERT INTO raddle_logical_deduplication (chain,logical_id,expires_at,envelope_id)
                     VALUES ('',$1,$2,$3) ON CONFLICT (chain,logical_id) DO UPDATE
                     SET expires_at=GREATEST(raddle_logical_deduplication.expires_at, EXCLUDED.expires_at)
                     WHERE raddle_logical_deduplication.envelope_id=EXCLUDED.envelope_id",
                )
                .bind(id)
                .bind(expires_at)
                .bind(envelope)
                .execute(&mut *connection)
                .await?
            }
        };
        Ok(result.rows_affected() == 1)
    }

    /// Looks for a store-wide key without acquiring or renewing its claim.
    pub async fn logical_claim_exists(&self, id: &str) -> Result<bool, Error> {
        let mode = self.logical_deduplication_mode;
        mode.validate_id(id)?;
        let sql = format!(
            "SELECT EXISTS(SELECT 1 FROM {} WHERE {})",
            mode.table(),
            mode.store_key()
        );
        let query = sqlx::query_scalar(&sql);
        let present = match mode {
            LogicalDeduplicationMode::CompareByHash => {
                query
                    .bind(claim_hash("", id).as_slice())
                    .fetch_one(&self.pool)
                    .await?
            }
            LogicalDeduplicationMode::CompareByString => {
                query.bind(id).fetch_one(&self.pool).await?
            }
        };
        Ok(present)
    }

    /// Removes a store-wide claim owned by the exact envelope. Pass `None`
    /// only to release an ownerless claim explicitly.
    pub async fn release_logical_claim(
        &self,
        id: &str,
        owner: Option<Uuid>,
    ) -> Result<bool, Error> {
        let mode = self.logical_deduplication_mode;
        mode.validate_id(id)?;
        let mut connection = self.pool.acquire().await?;
        let ownership = mode.has_envelope_column(&mut connection).await?;
        if !ownership && owner.is_some() {
            return Ok(false);
        }
        let owner_guard = if ownership {
            " AND envelope_id IS NOT DISTINCT FROM $2"
        } else {
            ""
        };
        let sql = format!(
            "DELETE FROM {} WHERE {}{owner_guard}",
            mode.table(),
            mode.store_key()
        );
        let query = sqlx::query(&sql);
        let query = match mode {
            LogicalDeduplicationMode::CompareByHash => query.bind(claim_hash("", id).to_vec()),
            LogicalDeduplicationMode::CompareByString => query.bind(id),
        };
        let query = if ownership { query.bind(owner) } else { query };
        Ok(query.execute(&mut *connection).await?.rows_affected() == 1)
    }
}

impl LogicalDeduplicationMode {
    fn table(self) -> &'static str {
        match self {
            Self::CompareByHash => "raddle_logical_deduplication_hashed",
            Self::CompareByString => "raddle_logical_deduplication",
        }
    }

    fn store_key(self) -> &'static str {
        match self {
            Self::CompareByHash => "id_hash=$1",
            Self::CompareByString => "chain='' AND logical_id=$1",
        }
    }

    fn validate_id(self, id: &str) -> Result<(), Error> {
        if id.trim().is_empty()
            || id.contains('\0')
            || (self == Self::CompareByString && id.chars().count() > 250)
        {
            return Err(Error::Invalid("invalid logical claim identity"));
        }
        Ok(())
    }

    pub(super) async fn has_envelope_column(
        self,
        connection: &mut PgConnection,
    ) -> Result<bool, Error> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
             WHERE attrelid=pg_catalog.to_regclass($1) AND attname='envelope_id' AND NOT attisdropped)",
        ).bind(self.table()).fetch_one(connection).await?)
    }
}
