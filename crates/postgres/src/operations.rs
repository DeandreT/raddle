//! Payload-free operational views and explicit envelope-store maintenance.

use std::time::Duration;

use serde::Serialize;
use sqlx::Row;

use crate::{Error, LogicalDeduplicationMode, Store};

/// A single tenant's current durable queue counts, without high-cardinality labels.
#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
pub struct QueueStatistics {
    /// Available or scheduled deliveries waiting for an attempt.
    pub ready: i64,
    /// Claimed deliveries, including those whose lease needs recovery.
    pub active: i64,
    /// Quarantined, unarchived deliveries awaiting explicit operator action.
    pub dead: i64,
    /// Completed deduplication tombstones.
    pub completed: i64,
    /// Ready work whose due time has passed, excluding expired messages.
    pub due: i64,
}

/// Delivery counts for an explicitly selected PostgreSQL store.
#[derive(Clone, Copy, Debug, Eq, PartialEq, sqlx::FromRow)]
pub struct MessageCounts {
    /// Due or claimed local deliveries.
    pub incoming: i64,
    /// Due or claimed outbox deliveries.
    pub outgoing: i64,
    /// Future ready deliveries, including scheduled retries.
    pub scheduled: i64,
    /// Quarantined, unarchived deliveries awaiting operator action.
    pub dead_letter: i64,
    /// Completed local deliveries retained for deduplication.
    pub handled: i64,
}

impl Store {
    /// Reads payload-free counts for an independently authorized tenant or
    /// across the whole store when `tenant` is `None`.
    pub async fn message_counts(&self, tenant: Option<&str>) -> Result<MessageCounts, Error> {
        if tenant.is_some_and(|tenant| {
            tenant.is_empty() || tenant.len() > 128 || tenant.chars().any(char::is_control)
        }) {
            return Err(Error::Invalid("invalid tenant"));
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut tx = self.pool.begin().await?;
            sqlx::query("SET TRANSACTION READ ONLY").execute(&mut *tx).await?;
            sqlx::query("SET LOCAL statement_timeout='2s'").execute(&mut *tx).await?;
            let counts = sqlx::query_as(
                "WITH deliveries AS (
                     SELECT kind, status, archived_at,
                            status = 'ready' AND available_at > statement_timestamp() AS scheduled
                     FROM raddle_jobs
                     WHERE $1::text IS NULL OR tenant = $1
                 )
                 SELECT count(*) FILTER (WHERE kind = 'local' AND status IN ('ready','active') AND NOT scheduled) AS incoming,
                        count(*) FILTER (WHERE kind = 'remote' AND status IN ('ready','active') AND NOT scheduled) AS outgoing,
                        count(*) FILTER (WHERE scheduled) AS scheduled,
                        count(*) FILTER (WHERE status = 'dead' AND archived_at IS NULL) AS dead_letter,
                        count(*) FILTER (WHERE kind = 'local' AND status = 'completed') AS handled
                 FROM deliveries",
            )
            .bind(tenant)
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(counts)
        })
        .await
        .map_err(|_| Error::Database(sqlx::Error::PoolTimedOut))?
    }

    /// Clears durable delivery data for the selected store, across all its tenants.
    ///
    /// Stop producers, workers, and maintenance tasks first. The expected database
    /// name must match the pool's database, and all envelope tables must be in its
    /// current schema. Database permissions remain the authorization boundary.
    ///
    /// This removes inbox, outbox, scheduled deliveries, tombstones, delivery
    /// audits, batches, endpoint attempt/pause state, stored idempotency and
    /// HTTP response claims, and logical handler claims for this store's
    /// selected comparison mode if provisioned. The other mode is left alone.
    /// `Store::new` selects hash; use [`Self::clear_envelope_storage_with_logical_mode`]
    /// with `None` to retain dormant claims when logical deduplication is disabled.
    /// The operation retains schema objects and sequence
    /// positions. Application and external transport tables, saga and recurring
    /// definitions, tenant capacity, and cluster coordination are outside its scope.
    /// A foreign key from a table outside the selected set prevents clearing
    /// rather than widening it.
    pub async fn clear_envelope_storage(&self, expected_database: &str) -> Result<(), Error> {
        self.clear_envelope_storage_with_logical_mode(
            expected_database,
            Some(self.logical_deduplication_mode),
        )
        .await
    }

    /// Clears the same selected envelope data with an explicit logical claim policy.
    ///
    /// `None` preserves both claim tables even if provisioned. `Some(mode)`
    /// clears only that mode's table if present. This neither provisions tables
    /// nor reads or changes handler registrations.
    pub async fn clear_envelope_storage_with_logical_mode(
        &self,
        expected_database: &str,
        logical_mode: Option<LogicalDeduplicationMode>,
    ) -> Result<(), Error> {
        let mut transaction = self.pool.begin().await?;
        let schema: Option<String> = sqlx::query_scalar(
            "SELECT pg_catalog.quote_ident(pg_catalog.current_schema())
             WHERE pg_catalog.current_database()::text = $1",
        )
        .bind(expected_database)
        .fetch_optional(&mut *transaction)
        .await?
        .flatten();
        let schema = schema.ok_or(Error::Invalid("envelope clear database or schema mismatch"))?;
        sqlx::query("SET LOCAL lock_timeout = '2s'")
            .execute(&mut *transaction)
            .await?;
        // PostgreSQL quotes the selected schema identifier. Keep the table set
        // explicit so an external reference cannot widen the operation.
        let mut tables = format!(
            "TRUNCATE TABLE ONLY {schema}.raddle_jobs,
                ONLY {schema}.raddle_replay_audit, ONLY {schema}.raddle_discard_audit,
                ONLY {schema}.raddle_dead_letter_history,
                ONLY {schema}.raddle_dead_letter_archive_audit,
                ONLY {schema}.raddle_batches, ONLY {schema}.raddle_batch_members,
                ONLY {schema}.raddle_batch_commit_guards, ONLY {schema}.raddle_batch_commit_recovery,
                ONLY {schema}.raddle_grouping_receipts,
                ONLY {schema}.raddle_policy_attempts, ONLY {schema}.raddle_endpoint_policy_pauses,
                ONLY {schema}.raddle_idempotency, ONLY {schema}.raddle_http_responses"
        );
        if let Some(mode) = logical_mode {
            let table = match mode {
                LogicalDeduplicationMode::CompareByHash => "raddle_logical_deduplication_hashed",
                LogicalDeduplicationMode::CompareByString => "raddle_logical_deduplication",
            };
            let claims = format!("{schema}.{table}");
            let provisioned: bool =
                sqlx::query_scalar("SELECT pg_catalog.to_regclass($1) IS NOT NULL")
                    .bind(&claims)
                    .fetch_one(&mut *transaction)
                    .await?;
            if provisioned {
                tables.push_str(", ONLY ");
                tables.push_str(&claims);
            }
        }
        tables.push_str(" CONTINUE IDENTITY RESTRICT");
        sqlx::query(&tables).execute(&mut *transaction).await?;
        transaction.commit().await?;
        Ok(())
    }

    /// Verifies a database round trip within two seconds; does not claim broker health.
    ///
    /// A failure is deliberately reduced to an unavailable result. Credentials,
    /// connection details and server errors are not part of this operational view.
    pub async fn is_available(&self) -> bool {
        matches!(
            tokio::time::timeout(
                Duration::from_secs(2),
                sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&self.pool)
            )
            .await,
            Ok(Ok(1))
        )
    }

    /// Reads one trusted tenant's payload-free counts with a two-second query budget.
    ///
    /// The caller must authorize the tenant independently. No cross-tenant
    /// enumeration or per-message metrics labels are exposed by this method.
    pub async fn statistics(&self, tenant: &str) -> Result<QueueStatistics, Error> {
        tokio::time::timeout(Duration::from_secs(2), self.statistics_inner(tenant))
            .await
            .map_err(|_| Error::Database(sqlx::Error::PoolTimedOut))?
    }

    async fn statistics_inner(&self, tenant: &str) -> Result<QueueStatistics, Error> {
        if tenant.is_empty() || tenant.len() > 128 {
            return Err(Error::Invalid("invalid tenant"));
        }
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION READ ONLY")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *transaction)
            .await?;
        let row = sqlx::query("SELECT count(*) FILTER(WHERE status='ready') AS ready,count(*) FILTER(WHERE status='active') AS active,count(*) FILTER(WHERE status='dead' AND archived_at IS NULL) AS dead,count(*) FILTER(WHERE status='completed') AS completed,count(*) FILTER(WHERE status='ready' AND available_at<=clock_timestamp() AND (expires_at IS NULL OR expires_at>clock_timestamp())) AS due FROM raddle_jobs WHERE tenant=$1")
            .bind(tenant).fetch_one(&mut *transaction).await?;
        let view = QueueStatistics {
            ready: row.try_get("ready")?,
            active: row.try_get("active")?,
            dead: row.try_get("dead")?,
            completed: row.try_get("completed")?,
            due: row.try_get("due")?,
        };
        transaction.commit().await?;
        Ok(view)
    }
}
