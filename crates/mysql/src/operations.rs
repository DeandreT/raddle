//! Explicit maintenance of MySQL-protocol custody in one tenant.

use crate::{
    Store,
    outbox::{Error, validate_tenant},
};

/// Committed deletions from one custody reset.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ClearedCustody {
    /// Pending, scheduled and remote outbox rows.
    pub outgoing: u64,
    /// Accepted external inbox envelopes and terminal records.
    pub external: u64,
    /// Replay audit records belonging to the external inbox.
    pub external_audits: u64,
    /// Replay audit records belonging to the tenant's native queues.
    pub native_audits: u64,
    /// Native queue and recipient rows, when clearing all custody.
    pub queued: u64,
}

/// Payload-free custody counts for a single authorized tenant.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, sqlx::FromRow)]
pub struct CustodyCounts {
    /// External inbox and native queue work that a recipient has not settled.
    pub incoming: i64,
    /// Staged outbox work that is eligible at the database's current UTC time.
    pub outgoing: i64,
    /// Staged deliveries whose database UTC deadline has not arrived.
    pub scheduled: i64,
    /// Terminal failures in the external inbox and native queue.
    pub dead_lettered: i64,
    /// Completed local work in the external inbox and native queue.
    pub handled: i64,
}

impl Store {
    /// Counts committed custody in one database snapshot. A native handoff
    /// moves a delivery from outgoing to incoming; raw source and quarantine
    /// rows are outside the admitted inbox. Counting never acquires custody.
    pub async fn custody_counts(&self, tenant: &str) -> Result<CustodyCounts, Error> {
        validate_tenant(tenant)?;
        let tenant = tenant.as_bytes();
        Ok(sqlx::query_as(
            "SELECT inbox.incoming + queued.incoming AS incoming,
                    staged.outgoing, staged.scheduled,
                    inbox.dead_lettered + queued.dead_lettered AS dead_lettered,
                    inbox.handled + queued.handled AS handled
             FROM (
                 SELECT COUNT(CASE WHEN ready_at<=UTC_TIMESTAMP(6) THEN 1 END) AS outgoing,
                        COUNT(CASE WHEN ready_at>UTC_TIMESTAMP(6) THEN 1 END) AS scheduled
                 FROM raddle_mysql_outbox WHERE tenant=?
             ) staged
             CROSS JOIN (
                 SELECT COUNT(CASE WHEN i.work_state='ready' THEN 1 END) AS incoming,
                        COUNT(CASE WHEN i.work_state='dead' THEN 1 END) AS dead_lettered,
                        COUNT(CASE WHEN i.work_state='completed' THEN 1 END) AS handled
                 FROM raddle_mysql_external_inbox i
                 JOIN raddle_mysql_external_sources s ON s.source_id=i.source_id
                 WHERE s.tenant=?
             ) inbox
             CROSS JOIN (
                 SELECT COUNT(CASE WHEN work_state IN ('queued','ready') THEN 1 END) AS incoming,
                        COUNT(CASE WHEN work_state='dead' THEN 1 END) AS dead_lettered,
                        COUNT(CASE WHEN work_state='completed' THEN 1 END) AS handled
                 FROM raddle_mysql_native_queue_items WHERE tenant=?
             ) queued",
        )
        .bind(tenant)
        .bind(tenant)
        .bind(tenant)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Clears staged envelopes and external inbox delivery records for an
    /// authorized tenant. Leaves native queue rows alone, including those
    /// already handed off but still waiting for an application handler.
    ///
    /// Pause the tenant's acquisition, producers and maintenance first.
    /// Exactly match the connection's database name; use an independently
    /// authorized maintenance connection. Application tables, definitions,
    /// raw quarantine and migration history are preserved.
    pub async fn clear_envelope_storage(
        &self,
        expected_database: &str,
        tenant: &str,
    ) -> Result<ClearedCustody, Error> {
        self.clear_custody(expected_database, tenant, false).await
    }

    /// Clears envelope storage and native queue custody for the same tenant in
    /// one transaction, including native replay audit rows. Queue definitions
    /// remain available for later sends.
    ///
    /// Use the same pause and database confirmation required by
    /// [`Self::clear_envelope_storage`]. On an unknown commit outcome,
    /// reconcile committed custody before resuming admission.
    pub async fn clear_all_custody(
        &self,
        expected_database: &str,
        tenant: &str,
    ) -> Result<ClearedCustody, Error> {
        self.clear_custody(expected_database, tenant, true).await
    }

    async fn clear_custody(
        &self,
        expected_database: &str,
        tenant: &str,
        include_queues: bool,
    ) -> Result<ClearedCustody, Error> {
        validate_tenant(tenant)?;
        let mut tx = self.pool.begin().await?;
        let database: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&mut *tx)
            .await?;
        if database.as_deref() != Some(expected_database) {
            return Err(Error::Invalid("custody reset database confirmation"));
        }
        let tenant = tenant.as_bytes();
        let outgoing = sqlx::query("DELETE FROM raddle_mysql_outbox WHERE tenant=?")
            .bind(tenant)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        let external_audits = sqlx::query(
            "DELETE a FROM raddle_mysql_inbox_replay_audit a
             JOIN raddle_mysql_external_sources s ON s.source_id=a.source_id WHERE s.tenant=?",
        )
        .bind(tenant)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let external = sqlx::query(
            "DELETE i FROM raddle_mysql_external_inbox i
             JOIN raddle_mysql_external_sources s ON s.source_id=i.source_id WHERE s.tenant=?",
        )
        .bind(tenant)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let (native_audits, queued) = if include_queues {
            let native_audits =
                sqlx::query("DELETE FROM raddle_mysql_native_replay_audit WHERE tenant=?")
                    .bind(tenant)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
            let queued = sqlx::query("DELETE FROM raddle_mysql_native_queue_items WHERE tenant=?")
                .bind(tenant)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            (native_audits, queued)
        } else {
            (0, 0)
        };
        tx.commit().await?;
        Ok(ClearedCustody {
            outgoing,
            external,
            external_audits,
            native_audits,
            queued,
        })
    }
}
