//! SQLx MySQL-protocol ingress, durable inbox execution, and transactional outbox.

pub mod durable;
pub mod external_tables;
pub mod listener_registry;
pub mod logical_claims;
pub mod operations;
pub mod outbox;
mod queue_rebuild;
pub mod responses;
pub mod session_lock;
pub mod tenancy;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine_interop;

pub use queue_rebuild::QueueRebuildError;

use sqlx::{MySqlPool, migrate::Migrator};

static MIGRATIONS: Migrator = sqlx::migrate!();

/// Framework-owned storage on a caller-configured database pool.
#[derive(Clone)]
pub struct Store {
    pool: MySqlPool,
}

impl Store {
    /// Versioned migrations used by this store, in SQLx order.
    pub fn migration_catalog() -> &'static [sqlx::migrate::Migration] {
        &MIGRATIONS.migrations
    }

    /// Uses the pool's configured default database for custody tables.
    pub fn new(pool: MySqlPool) -> Self {
        Self { pool }
    }

    /// Applies the framework schema explicitly. MySQL-family DDL may commit
    /// implicitly; SQLx records failed migrations rather than assuming rollback.
    pub async fn migrate(&self) -> Result<(), sqlx::migrate::MigrateError> {
        // SQLx migration locks are session-scoped. Never return a connection
        // carrying a lock to the pool if this future is cancelled.
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        MIGRATIONS.run_direct(&mut *connection).await
    }
}
