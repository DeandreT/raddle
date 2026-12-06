use sqlx::{MySqlConnection, migrate::Migrate};

use crate::{MIGRATIONS, Store};

/// Failure to recreate missing native queue tables.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum QueueRebuildError {
    /// The connection does not select the explicitly confirmed database.
    #[error("native queue rebuild database confirmation did not match")]
    WrongDatabase,
    /// The database does not have the complete matching migration history.
    #[error("native queue rebuild requires the matching applied migrations")]
    MigrationHistory,
    /// The database could not confirm the rebuild. Earlier DDL may have committed.
    #[error("native queue rebuild database operation failed")]
    Database(#[from] sqlx::Error),
    /// The migration lock or history could not be read.
    #[error("native queue rebuild could not verify the migration history")]
    Migration(#[from] sqlx::migrate::MigrateError),
}

// Keep these full definitions in sync with the native queue migrations.
// The live rebuild test compares each table with a normally migrated one.
const QUEUES: &str = "CREATE TABLE IF NOT EXISTS raddle_mysql_native_queues (
    tenant VARBINARY(128) NOT NULL,
    destination VARBINARY(128) NOT NULL,
    PRIMARY KEY (tenant, destination)
) ENGINE=InnoDB";

const ITEMS: &str = "CREATE TABLE IF NOT EXISTS raddle_mysql_native_queue_items (
    tenant VARBINARY(128) NOT NULL,
    destination VARBINARY(128) NOT NULL,
    envelope_id BINARY(16) NOT NULL,
    envelope LONGBLOB NOT NULL,
    work_state ENUM('queued','ready','completed','dead') NOT NULL DEFAULT 'queued',
    failed_at DATETIME(6),
    failure_code VARBINARY(32),
    failure_episode BIGINT UNSIGNED NOT NULL DEFAULT 0,
    replay_requested_at DATETIME(6),
    replay_requested_by VARBINARY(128),
    replay_requested_reason VARBINARY(512),
    archived_at DATETIME(6),
    archive_revision BIGINT UNSIGNED NOT NULL DEFAULT 0,
    diagnostic_category VARBINARY(128),
    diagnostic_message VARBINARY(2048),
    failure_fingerprint BINARY(32),
    PRIMARY KEY (tenant, destination, envelope_id),
    INDEX native_recipient_ready (tenant, destination, work_state, envelope_id),
    INDEX native_dead_letter_code (tenant, destination, work_state, failure_code, envelope_id),
    INDEX native_replay_pending (tenant, destination, work_state, replay_requested_at, envelope_id),
    INDEX native_archive_retention (tenant, destination, work_state, archived_at, envelope_id),
    INDEX native_failure_group (tenant, destination, work_state, failure_fingerprint, envelope_id),
    FOREIGN KEY (tenant, destination) REFERENCES raddle_mysql_native_queues (tenant, destination)
) ENGINE=InnoDB";

const REPLAY_AUDIT: &str = "CREATE TABLE IF NOT EXISTS raddle_mysql_native_replay_audit (
    tenant VARBINARY(128) NOT NULL,
    destination VARBINARY(128) NOT NULL,
    envelope_id BINARY(16) NOT NULL,
    failure_episode BIGINT UNSIGNED NOT NULL,
    failed_at DATETIME(6) NOT NULL,
    replayed_at DATETIME(6) NOT NULL,
    actor VARBINARY(128) NOT NULL,
    reason VARBINARY(512) NOT NULL,
    PRIMARY KEY (tenant, destination, envelope_id, failure_episode),
    INDEX native_replay_retention (tenant, destination, replayed_at, envelope_id, failure_episode),
    CONSTRAINT native_replay_queue
        FOREIGN KEY (tenant, destination) REFERENCES raddle_mysql_native_queues (tenant, destination)
) ENGINE=InnoDB";

impl Store {
    /// Recreates missing native queue storage in the explicitly confirmed
    /// database. Use a separately authorized maintenance connection and pause
    /// native producers, senders, recipients, and administrative jobs first.
    ///
    /// Requires all migrations for this build to be applied. Existing tables,
    /// migration history, and staged outbox work are left in place. Missing
    /// tables start empty. Re-provision trusted queue bindings if their table
    /// was lost. This does not correct drift in surviving tables.
    ///
    /// MySQL-family DDL commits per statement; retrying after a partial failure
    /// leaves tables already created in place.
    pub async fn rebuild_native_queue_storage(
        &self,
        expected_database: &str,
    ) -> Result<(), QueueRebuildError> {
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        let database: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&mut *connection)
            .await?;
        if database.as_deref() != Some(expected_database) {
            return Err(QueueRebuildError::WrongDatabase);
        }

        // The same session-scoped lock used by Store::migrate protects the
        // history check and DDL. Closing the connection releases it on all paths.
        connection.lock().await?;
        verify_history(&mut connection).await?;
        for definition in [QUEUES, ITEMS, REPLAY_AUDIT] {
            sqlx::query(definition).execute(&mut *connection).await?;
        }
        connection.unlock().await?;
        Ok(())
    }
}

async fn verify_history(connection: &mut MySqlConnection) -> Result<(), QueueRebuildError> {
    if connection.dirty_version().await?.is_some() {
        return Err(QueueRebuildError::MigrationHistory);
    }
    let applied = connection.list_applied_migrations().await?;
    let expected = MIGRATIONS
        .iter()
        .filter(|m| !m.migration_type.is_down_migration());
    if !applied
        .iter()
        .map(|m| (m.version, &m.checksum))
        .eq(expected.map(|m| (m.version, &m.checksum)))
    {
        return Err(QueueRebuildError::MigrationHistory);
    }
    Ok(())
}
