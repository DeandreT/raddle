use sqlx::Connection;

use super::{Binding, DeadLetter, Error, NativeQueue, OPERATION_TIMEOUT};

impl NativeQueue {
    /// Archives the selected current episode in this queue, clearing any
    /// pending replay request without changing the envelope or failure.
    /// Authorize archive separately from lookup. Returns false for an
    /// already archived, stale, or differently bound selection.
    pub async fn archive_dead_letter(&self, failure: &DeadLetter) -> Result<bool, Error> {
        self.set_dead_letter_archive(failure, true).await
    }

    /// Makes the selected archived episode active again. It stays dead and
    /// unmarked; a separate replay action is required to make it ready.
    /// Authorize restore separately from lookup. Returns false for an already
    /// active, stale, or differently bound selection.
    pub async fn restore_dead_letter(&self, failure: &DeadLetter) -> Result<bool, Error> {
        self.set_dead_letter_archive(failure, false).await
    }

    async fn set_dead_letter_archive(
        &self,
        failure: &DeadLetter,
        archive: bool,
    ) -> Result<bool, Error> {
        if failure.tenant != self.tenant
            || !matches!(&failure.binding, Binding::Native { destination } if destination == &self.destination)
            || failure.archived_at.is_some() == archive
        {
            return Ok(false);
        }
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let mut connection = self.store.pool.acquire().await?;
            connection.close_on_drop();
            let mut tx = connection.begin().await?;
            // Keep the failure episode intact but invalidate old previews
            // even when archive and restore share the same DB timestamp.
            let changed = sqlx::query(
                "UPDATE raddle_mysql_native_queue_items
                 SET archived_at=CASE WHEN ? THEN UTC_TIMESTAMP(6) ELSE NULL END,
                     archive_revision=archive_revision+1,
                     replay_requested_at=NULL, replay_requested_by=NULL, replay_requested_reason=NULL
                 WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='dead'
                       AND failure_episode=? AND failed_at=? AND failure_code=?
                       AND archive_revision=? AND (archived_at IS NULL)=?",
            )
            .bind(archive)
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .bind(failure.id)
            .bind(failure.episode)
            .bind(failure.failed_at.naive_utc())
            .bind(failure.code.as_bytes())
            .bind(failure.archive_revision)
            .bind(archive)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            tx.commit().await?;
            Ok(changed == 1)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}
