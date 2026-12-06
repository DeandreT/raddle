//! Opt-in logical deduplication, separate from the native delivery identity.

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use sqlx::{Connection, MySqlConnection, MySqlPool};
use uuid::Uuid;

use crate::Store;

/// Comparison mode. The selected tables do not share claims.
#[derive(Clone, Copy)]
pub enum Mode {
    /// Exact identity, using a SHA-256 key and retaining the readable ID.
    Hash,
    /// Uses the configured database's string collation.
    String,
}

impl Mode {
    fn table(self) -> &'static str {
        match self {
            Self::Hash => "raddle_mysql_logical_hash",
            Self::String => "raddle_mysql_logical_string",
        }
    }

    fn identity(self, value: &str) -> Identity<'_> {
        match self {
            Self::Hash => Identity::Hash(Sha256::digest(value.as_bytes()).into()),
            Self::String => Identity::String(value),
        }
    }
}

enum Identity<'a> {
    Hash([u8; 32]),
    String(&'a str),
}

/// Trusted tenant and handler namespace plus the caller's logical ID.
#[derive(Clone, Copy)]
pub struct ClaimKey<'a> {
    tenant: &'a str,
    namespace: &'a str,
    id: &'a str,
}

impl<'a> ClaimKey<'a> {
    /// Builds a validated logical claim key. Obtain the tenant and namespace
    /// from application authority, not message headers.
    pub fn new(tenant: &'a str, namespace: &'a str, id: &'a str) -> Result<Self, sqlx::Error> {
        if !bounded(tenant, 128) || !bounded(namespace, 128) || !bounded(id, 500) {
            return Err(sqlx::Error::InvalidArgument(
                "invalid logical claim identity".into(),
            ));
        }
        Ok(Self {
            tenant,
            namespace,
            id,
        })
    }
}

fn bounded(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

/// Administrative and application-owned access to one logical claim table.
pub struct Claims {
    pool: MySqlPool,
    mode: Mode,
}

impl Store {
    /// Selects a logical comparison mode. No table is provisioned implicitly.
    pub fn logical_claims(&self, mode: Mode) -> Claims {
        Claims {
            pool: self.pool.clone(),
            mode,
        }
    }
}

impl Claims {
    /// Provisions only the selected mode's table. Run outside business work.
    pub async fn provision(&self) -> Result<(), sqlx::Error> {
        let key_type = match self.mode {
            Mode::Hash => "BINARY(32)",
            Mode::String => "VARCHAR(500)",
        };
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {} (
                 tenant VARBINARY(128) NOT NULL,
                 namespace VARBINARY(128) NOT NULL,
                 claim_key {key_type} NOT NULL,
                 readable_id VARCHAR(500) NOT NULL,
                 envelope_id BINARY(16) NULL,
                 reservation BINARY(16) NOT NULL,
                 expires_at DATETIME(6) NOT NULL,
                 PRIMARY KEY (tenant,namespace,claim_key),
                 INDEX logical_expiry (tenant,namespace,expires_at)
             ) ENGINE=InnoDB",
            self.mode.table()
        ))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Claims and commits independently. An exact envelope may recover its
    /// prior reservation and renew the deadline; unrelated envelopes cannot.
    pub async fn claim(
        &self,
        key: ClaimKey<'_>,
        envelope: Option<Uuid>,
        expires: DateTime<Utc>,
    ) -> Result<bool, sqlx::Error> {
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        let mut tx = connection.begin().await?;
        let claimed = claim_in(&mut tx, self.mode, key, envelope, expires).await?;
        tx.commit().await?;
        Ok(claimed)
    }

    /// Checks the selected logical key without acquiring or renewing it.
    pub async fn contains(&self, key: ClaimKey<'_>) -> Result<bool, sqlx::Error> {
        let sql = format!(
            "SELECT EXISTS(SELECT 1 FROM {} WHERE tenant=? AND namespace=? AND claim_key=?)",
            self.mode.table()
        );
        let query = sqlx::query_scalar(&sql)
            .bind(key.tenant.as_bytes())
            .bind(key.namespace.as_bytes());
        match self.mode.identity(key.id) {
            Identity::Hash(key) => query.bind(key.to_vec()).fetch_one(&self.pool).await,
            Identity::String(key) => query.bind(key).fetch_one(&self.pool).await,
        }
    }

    /// Releases an authorized reservation owned by the exact supplied
    /// envelope. `None` releases only an envelope-less claim.
    pub async fn release(
        &self,
        key: ClaimKey<'_>,
        envelope: Option<Uuid>,
    ) -> Result<bool, sqlx::Error> {
        let sql = format!(
            "DELETE FROM {} WHERE tenant=? AND namespace=? AND claim_key=? AND envelope_id <=> ?",
            self.mode.table()
        );
        let query = sqlx::query(&sql)
            .bind(key.tenant.as_bytes())
            .bind(key.namespace.as_bytes());
        let query = match self.mode.identity(key.id) {
            Identity::Hash(key) => query.bind(key.to_vec()),
            Identity::String(key) => query.bind(key),
        };
        Ok(query
            .bind(envelope)
            .execute(&self.pool)
            .await?
            .rows_affected()
            == 1)
    }

    /// Releases one bounded batch of expired claims in the authorized namespace.
    /// Expiry alone never changes a claim's owner.
    pub async fn reap(
        &self,
        tenant: &str,
        namespace: &str,
        cutoff: DateTime<Utc>,
        limit: u16,
    ) -> Result<u64, sqlx::Error> {
        if !bounded(tenant, 128) || !bounded(namespace, 128) || !(1..=1000).contains(&limit) {
            return Err(sqlx::Error::InvalidArgument(
                "invalid logical expiry scope or batch".into(),
            ));
        }
        Ok(sqlx::query(&format!(
            "DELETE FROM {} WHERE tenant=? AND namespace=? AND expires_at<=? AND expires_at<=UTC_TIMESTAMP(6)
             ORDER BY expires_at,claim_key LIMIT ?", self.mode.table(),
        )).bind(tenant.as_bytes()).bind(namespace.as_bytes()).bind(cutoff.naive_utc())
            .bind(i64::from(limit)).execute(&self.pool).await?.rows_affected())
    }
}

pub(crate) async fn claim_for_handler(
    connection: &mut MySqlConnection,
    mode: Mode,
    key: ClaimKey<'_>,
    envelope: Uuid,
    expires: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    if !claim_in(connection, mode, key, Some(envelope), expires).await? {
        return Ok(false);
    }
    // Keep the logical key on commit, but retire the recovery owner in the
    // same transaction as the effects. Rollback restores an existing owner.
    let sql = format!(
        "UPDATE {} SET envelope_id=NULL WHERE tenant=? AND namespace=? AND claim_key=?",
        mode.table()
    );
    let query = sqlx::query(&sql)
        .bind(key.tenant.as_bytes())
        .bind(key.namespace.as_bytes());
    let query = match mode.identity(key.id) {
        Identity::Hash(key) => query.bind(key.to_vec()),
        Identity::String(key) => query.bind(key),
    };
    query.execute(connection).await?;
    Ok(true)
}

async fn claim_in(
    connection: &mut MySqlConnection,
    mode: Mode,
    key: ClaimKey<'_>,
    envelope: Option<Uuid>,
    expires: DateTime<Utc>,
) -> Result<bool, sqlx::Error> {
    let table = mode.table();
    let reservation = Uuid::new_v4();
    let deadline = expires.naive_utc();
    // Acquire the unique key with a write lock. A locking read observes the
    // receipt even when the caller's transaction has an older snapshot.
    let sql = format!(
        "INSERT INTO {table}(tenant,namespace,claim_key,readable_id,envelope_id,reservation,expires_at)
         VALUES(?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE
         expires_at=IF(envelope_id=?, GREATEST(expires_at,?), expires_at)"
    );
    let query = sqlx::query(&sql)
        .bind(key.tenant.as_bytes())
        .bind(key.namespace.as_bytes());
    let query = match mode.identity(key.id) {
        Identity::Hash(key) => query.bind(key.to_vec()),
        Identity::String(key) => query.bind(key),
    };
    query
        .bind(key.id)
        .bind(envelope)
        .bind(reservation)
        .bind(deadline)
        .bind(envelope)
        .bind(deadline)
        .execute(&mut *connection)
        .await?;
    let sql = format!(
        "SELECT reservation,envelope_id FROM {table}
         WHERE tenant=? AND namespace=? AND claim_key=? FOR UPDATE"
    );
    let query = sqlx::query_as::<_, (Uuid, Option<Uuid>)>(&sql)
        .bind(key.tenant.as_bytes())
        .bind(key.namespace.as_bytes());
    let query = match mode.identity(key.id) {
        Identity::Hash(key) => query.bind(key.to_vec()),
        Identity::String(key) => query.bind(key),
    };
    let (persisted, owner) = query.fetch_one(connection).await?;
    Ok(persisted == reservation || (envelope.is_some() && envelope == owner))
}
