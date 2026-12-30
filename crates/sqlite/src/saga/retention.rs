use chrono::{DateTime, Utc};

use super::{Saga, SagaState, decode, load, saga_tenant, validate, validate_kind};
use crate::{Error, Scope, Store};

impl Scope<'_> {
    // Check the original job in the execution's writer transaction. Rescheduling,
    // lease recovery and replay cannot supply a newer admission sequence.
    pub(crate) async fn saga_blocked<S: SagaState>(&mut self, id: &str) -> Result<bool, Error> {
        let tenant = saga_tenant(self)?.to_owned();
        validate::<S>(&tenant, id)?;
        let job = self.inbox_job_id().ok_or(Error::StaleClaim)?.to_owned();
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM raddle_sagas
                           WHERE tenant=?1 AND kind=?2 AND id=?3 AND completed=1)
                 OR EXISTS(SELECT 1 FROM raddle_saga_retirements
                           WHERE tenant=?1 AND kind=?2 AND id=?3 AND through_sequence>=j.sequence)
             FROM raddle_jobs j WHERE j.id=?4 AND j.tenant=?1",
        )
        .bind(tenant)
        .bind(S::NAME)
        .bind(id)
        .bind(job)
        .fetch_optional(self.connection())
        .await?
        .ok_or(Error::StaleClaim)
    }
}

impl Store {
    /// Reads an open or retained saga for an application-authorized tenant.
    pub async fn load_saga_including_completed<S: SagaState>(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<Saga<S>>, Error> {
        load(&self.pool, tenant, id, true).await
    }

    /// Reads a page for an authorized tenant and kind, ordered by ID.
    /// Pass the last ID as the exclusive cursor. Each page is a separate read.
    pub async fn list_sagas<S: SagaState>(
        &self,
        tenant: &str,
        after_id: Option<&str>,
        limit: u32,
        include_completed: bool,
    ) -> Result<Vec<Saga<S>>, Error> {
        validate_kind::<S>(tenant)?;
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid("invalid saga page size"));
        }
        if let Some(id) = after_id {
            validate::<S>(tenant, id)?;
        }
        sqlx::query(
            "SELECT * FROM raddle_sagas WHERE tenant=? AND kind=? AND id>?
             AND (completed=0 OR ?) ORDER BY id LIMIT ?",
        )
        .bind(tenant)
        .bind(S::NAME)
        .bind(after_id.unwrap_or_default())
        .bind(include_completed)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(decode)
        .collect()
    }

    /// Removes up to 256 dated completions strictly before `before` for this
    /// authorized tenant and type. Keeps a per-key sequence fence for local work
    /// admitted through retirement. Use distinct lifetime IDs for external work
    /// that can first arrive after retirement.
    pub async fn prune_completed_sagas<S: SagaState>(
        &self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        validate_kind::<S>(tenant)?;
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid("invalid saga retirement batch"));
        }
        // For integer stamps, x < t is equivalent to x < ceil(t).
        let cutoff = before.timestamp_millis()
            + i64::from(!before.timestamp_subsec_nanos().is_multiple_of(1_000_000));
        let result = sqlx::query(
            "DELETE FROM raddle_sagas WHERE tenant=?1 AND kind=?2 AND id IN (
                SELECT id FROM raddle_sagas
                WHERE tenant=?1 AND kind=?2 AND completed=1 AND completed_at IS NOT NULL
                  AND completed_at < ?3 ORDER BY completed_at,id LIMIT ?4)",
        )
        .bind(tenant)
        .bind(S::NAME)
        .bind(cutoff)
        .bind(i64::from(limit))
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }
}
