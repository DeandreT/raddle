//! Configured database-per-tenant custody on one MySQL-protocol server.

use sqlx::{MySqlPool, mysql::MySqlPoolOptions};

use crate::{Store, outbox, outbox::NativeQueue};

/// A tenant registration or resolution failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An unconfigured database or invalid tenant identity.
    #[error("invalid tenant database configuration")]
    Invalid,
    /// A mapping already exists for this tenant or physical database.
    #[error("tenant database mapping conflicts with an existing registration")]
    Conflict,
    /// The operation did not confirm a mapping or tenant database.
    #[error("tenant database operation failed")]
    Database(#[from] sqlx::Error),
    /// The tenant's schema has not been brought up to date.
    #[error("tenant database migration failed")]
    Migration(#[from] sqlx::migrate::MigrateError),
    /// One of the configured native queue bindings could not be provisioned.
    #[error("tenant native queue provisioning failed")]
    Queue(#[from] outbox::Error),
}

/// Persisted tenant-to-database bindings. All registered databases use the
/// configured server and credentials; registration never creates a database
/// or changes grants.
#[derive(Clone)]
pub struct Registry {
    pool: MySqlPool,
    master_db: String,
    connections: u32,
}

/// An authorized tenant key and the enrolled custody store.
#[derive(Clone)]
pub struct Tenant {
    key: String,
    store: Store,
}

impl Registry {
    /// Provisions the registry table in the explicitly configured master database.
    /// `connections` is the maximum number of sessions per resolved tenant pool.
    pub async fn open(pool: MySqlPool, connections: u32) -> Result<Self, Error> {
        if !(1..=128).contains(&connections) {
            return Err(Error::Invalid);
        }
        let database: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&pool)
            .await?;
        let master_db = database.ok_or(Error::Invalid)?;
        validate_database(&master_db)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS raddle_mysql_tenant_databases (
                 tenant VARBINARY(128) NOT NULL PRIMARY KEY,
                 database_name VARBINARY(64) NOT NULL UNIQUE
             ) ENGINE=InnoDB",
        )
        .execute(&pool)
        .await?;
        Ok(Self {
            pool,
            master_db,
            connections,
        })
    }

    /// Registers a preprovisioned database at startup or while other tenants
    /// are active. The public mapping commits after migrations and queue setup.
    /// If those fail, retrying the same registration is safe; no tenant key is
    /// published until setup succeeds.
    pub async fn register(
        &self,
        tenant: &str,
        database: &str,
        queues: &[&str],
    ) -> Result<Tenant, Error> {
        validate_tenant(tenant)?;
        validate_database(database)?;
        if database == self.master_db || queues.len() > 256 {
            return Err(Error::Invalid);
        }
        for queue in queues {
            raddle::SubscriptionName::try_new(*queue).map_err(|_| Error::Invalid)?;
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO raddle_mysql_tenant_databases (tenant, database_name) VALUES (?, ?)
             ON DUPLICATE KEY UPDATE tenant=tenant",
        )
        .bind(tenant.as_bytes())
        .bind(database.as_bytes())
        .execute(&mut *tx)
        .await?;
        let bound: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT database_name FROM raddle_mysql_tenant_databases WHERE tenant=? FOR UPDATE",
        )
        .bind(tenant.as_bytes())
        .fetch_optional(&mut *tx)
        .await?;
        if bound.as_deref() != Some(database.as_bytes()) {
            return Err(Error::Conflict);
        }
        let binding = self.connect(tenant, database).await?;
        binding.store.migrate().await?;
        for name in queues {
            binding.native_queue(name)?.provision().await?;
        }
        tx.commit().await?;
        Ok(binding)
    }

    /// Resolves only the independently selected tenant. An unknown key never
    /// falls through to the master or any other database.
    pub async fn resolve(&self, tenant: &str) -> Result<Option<Tenant>, Error> {
        validate_tenant(tenant)?;
        let database: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT database_name FROM raddle_mysql_tenant_databases WHERE tenant=?",
        )
        .bind(tenant.as_bytes())
        .fetch_optional(&self.pool)
        .await?;
        let Some(database) = database else {
            return Ok(None);
        };
        let database = std::str::from_utf8(&database).map_err(|_| Error::Invalid)?;
        validate_database(database)?;
        if database == self.master_db {
            return Err(Error::Invalid);
        }
        Ok(Some(self.connect(tenant, database).await?))
    }

    /// Lists keys for a bounded scheduler discovery page. Start a fresh scan
    /// after the last page to see keys added before the current cursor.
    pub async fn tenants_after(
        &self,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<String>, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid);
        }
        let keys: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT tenant FROM raddle_mysql_tenant_databases WHERE tenant>? ORDER BY tenant LIMIT ?"
        )
        .bind(after.unwrap_or("").as_bytes()).bind(limit).fetch_all(&self.pool).await?;
        keys.into_iter()
            .map(|key| String::from_utf8(key).map_err(|_| Error::Invalid))
            .collect()
    }

    async fn connect(&self, tenant: &str, database: &str) -> Result<Tenant, Error> {
        let options = self
            .pool
            .connect_options()
            .as_ref()
            .clone()
            .database(database);
        let pool = MySqlPoolOptions::new()
            .max_connections(self.connections)
            .connect_with(options)
            .await?;
        Ok(Tenant {
            key: tenant.into(),
            store: Store::new(pool),
        })
    }
}

impl Tenant {
    /// Key for trusted inbox and outbox operations.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Dedicated storage for this tenant database.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Binds a native queue on this database using this registered tenant.
    pub fn native_queue(&self, name: &str) -> Result<NativeQueue, outbox::Error> {
        self.store.native_queue(&self.key, name)
    }
}

fn validate_database(database: &str) -> Result<(), Error> {
    if database.is_empty()
        || database.len() > 64
        || !database
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn validate_tenant(tenant: &str) -> Result<(), Error> {
    if tenant.trim().is_empty() || tenant.len() > 128 || tenant.chars().any(char::is_control) {
        return Err(Error::Invalid);
    }
    Ok(())
}
