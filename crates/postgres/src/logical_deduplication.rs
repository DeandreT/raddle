use chrono::{DateTime, TimeDelta, Utc};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{Error, Scope, Store};

mod recovery;

/// Comparison selected for a PostgreSQL store's opted-in logical handlers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LogicalDeduplicationMode {
    /// Binary SHA-256 of the exact UTF-8 key, with the readable ID alongside.
    CompareByHash,
    /// A `varchar(250)` key compared under PostgreSQL's default column collation.
    CompareByString,
}

/// Namespace used by one opted-in handler registration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LogicalDeduplicationScope {
    /// One namespace for this store schema, shared across tenants and handlers.
    Store,
    /// One namespace per `(subscription, contract)` within the store schema.
    /// Copies of the registration share claims, including across tenants.
    HandlerChain,
}

impl Store {
    /// Selects the comparison used by this store's opted-in workers, provisioning
    /// and cleanup. [`Store::new`] selects hash comparison. Setting a mode alone
    /// does not provision any table or enroll any handler.
    ///
    /// Use the same mode for all workers sharing the store schema. To switch,
    /// stop those workers, provision the newly selected mode with
    /// [`Store::enable_logical_deduplication`], then start workers with that mode.
    /// Each mode reads only its own table. Claims are neither copied nor removed
    /// on a switch; switching back reuses claims that have not been deleted.
    pub fn with_logical_deduplication_mode(mut self, mode: LogicalDeduplicationMode) -> Self {
        self.logical_deduplication_mode = mode;
        self
    }

    /// Explicitly provisions only the selected claim table before workers start.
    /// Ordinary opens and messaging migrations do not create either claim table.
    pub async fn enable_logical_deduplication(&self) -> Result<(), Error> {
        let ddl = match self.logical_deduplication_mode {
            LogicalDeduplicationMode::CompareByHash => {
                "CREATE TABLE IF NOT EXISTS raddle_logical_deduplication_hashed (
                     id_hash bytea PRIMARY KEY,
                     logical_id text NOT NULL,
                     expires_at timestamptz NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS raddle_logical_deduplication_expiration
                     ON raddle_logical_deduplication_hashed(expires_at, id_hash);"
            }
            LogicalDeduplicationMode::CompareByString => {
                "CREATE TABLE IF NOT EXISTS raddle_logical_deduplication (
                     chain text COLLATE \"C\" NOT NULL,
                     logical_id varchar(250) NOT NULL,
                     expires_at timestamptz NOT NULL,
                     PRIMARY KEY (chain, logical_id)
                 );
                 CREATE INDEX IF NOT EXISTS raddle_logical_deduplication_string_expiration
                     ON raddle_logical_deduplication(expires_at, chain, logical_id);"
            }
        };
        let mut transaction = self.pool.begin().await?;
        sqlx::raw_sql(ddl).execute(&mut *transaction).await?;
        Ok(transaction.commit().await?)
    }

    /// Starts synchronous HTTP work with a scoped logical ID, or returns `None`
    /// for a duplicate. Supply the digest of the authenticated scope and key.
    /// The unique insert waits for a competing transaction to commit or roll
    /// back. Only committing the returned scope retains the claim.
    pub async fn begin_http_claim(
        &self,
        digest: &str,
        window: TimeDelta,
    ) -> Result<Option<Scope<'static>>, Error> {
        if window <= TimeDelta::zero()
            || digest.len() != 64
            || !digest
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(Error::Invalid("invalid HTTP claim"));
        }
        let mut scope = self.begin().await?;
        let expires = Utc::now()
            .checked_add_signed(window)
            .ok_or(Error::Invalid("HTTP claim expiry out of range"))?;
        // Neither store-wide ("") nor a worker chain ("subscription/contract").
        if claim_in(
            scope.connection(),
            self.logical_deduplication_mode,
            "http",
            digest,
            expires,
            None,
        )
        .await?
        {
            Ok(Some(scope))
        } else {
            scope.rollback().await?;
            Ok(None)
        }
    }

    /// Deletes one page of at most `limit` expired logical claims for this
    /// store's selected comparison mode. `limit` must be 1–1000. Locked claims
    /// are skipped.
    /// Expiry is inclusive and does not free a key until a caller deletes it.
    pub async fn delete_expired_logical_claims(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid("invalid logical cleanup batch size"));
        }
        let sql = match self.logical_deduplication_mode {
            LogicalDeduplicationMode::CompareByHash => {
                "WITH expired AS (
                     SELECT id_hash FROM raddle_logical_deduplication_hashed
                     WHERE expires_at <= $1 ORDER BY expires_at, id_hash
                     LIMIT $2 FOR UPDATE SKIP LOCKED
                 )
                 DELETE FROM raddle_logical_deduplication_hashed claims
                 USING expired WHERE claims.id_hash = expired.id_hash"
            }
            LogicalDeduplicationMode::CompareByString => {
                "WITH expired AS (
                     SELECT chain, logical_id FROM raddle_logical_deduplication
                     WHERE expires_at <= $1 ORDER BY expires_at, chain, logical_id
                     LIMIT $2 FOR UPDATE SKIP LOCKED
                 )
                 DELETE FROM raddle_logical_deduplication claims
                 USING expired WHERE claims.chain = expired.chain
                   AND claims.logical_id = expired.logical_id"
            }
        };
        let result = sqlx::query(sql)
            .bind(now)
            .bind(i64::from(limit))
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected())
    }
}

pub(crate) async fn try_claim(
    scope: &mut Scope<'_>,
    mode: LogicalDeduplicationMode,
    chain: &str,
    id: &str,
    window: TimeDelta,
    envelope: Uuid,
) -> Result<bool, Error> {
    let expires_at = Utc::now()
        .checked_add_signed(window)
        .ok_or(Error::Invalid("logical deduplication expiry out of range"))?;
    let connection = scope.connection();
    let owner = mode
        .has_envelope_column(connection)
        .await?
        .then_some(envelope);
    claim_in(connection, mode, chain, id, expires_at, owner).await
}

async fn claim_in(
    connection: &mut sqlx::PgConnection,
    mode: LogicalDeduplicationMode,
    chain: &str,
    id: &str,
    expires_at: DateTime<Utc>,
    owner: Option<Uuid>,
) -> Result<bool, Error> {
    let conflict = match (owner, mode) {
        // The successful business transaction turns a recoverable reservation
        // into an ordinary claim. Rolling it back restores the exact owner.
        (Some(_), LogicalDeduplicationMode::CompareByHash) => {
            "DO UPDATE SET envelope_id=NULL,
                expires_at=GREATEST(raddle_logical_deduplication_hashed.expires_at, EXCLUDED.expires_at)
             WHERE raddle_logical_deduplication_hashed.envelope_id=$4"
        }
        (Some(_), LogicalDeduplicationMode::CompareByString) => {
            "DO UPDATE SET envelope_id=NULL,
                expires_at=GREATEST(raddle_logical_deduplication.expires_at, EXCLUDED.expires_at)
             WHERE raddle_logical_deduplication.envelope_id=$4"
        }
        (None, _) => "DO NOTHING",
    };
    let result = match mode {
        LogicalDeduplicationMode::CompareByHash => {
            let hash = claim_hash(chain, id);
            let sql = format!(
                "INSERT INTO raddle_logical_deduplication_hashed (id_hash, logical_id, expires_at)
                 VALUES ($1, $2, $3) ON CONFLICT (id_hash) {conflict}"
            );
            let query = sqlx::query(&sql)
                .bind(hash.as_slice())
                .bind(id)
                .bind(expires_at);
            let query = if let Some(owner) = owner {
                query.bind(owner)
            } else {
                query
            };
            query.execute(connection).await?
        }
        LogicalDeduplicationMode::CompareByString => {
            let sql = format!(
                "INSERT INTO raddle_logical_deduplication (chain, logical_id, expires_at)
                 VALUES ($1, $2, $3) ON CONFLICT (chain, logical_id) {conflict}"
            );
            let query = sqlx::query(&sql).bind(chain).bind(id).bind(expires_at);
            let query = if let Some(owner) = owner {
                query.bind(owner)
            } else {
                query
            };
            query.execute(connection).await?
        }
    };
    Ok(result.rows_affected() == 1)
}

fn claim_hash(chain: &str, id: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    if !chain.is_empty() {
        // NUL cannot occur in an admitted ID, so a store-wide claim cannot
        // address a handler chain's key. Retain the existing unscoped hash.
        digest.update(chain.as_bytes());
        digest.update([0]);
    }
    digest.update(id.as_bytes());
    digest.finalize().into()
}
