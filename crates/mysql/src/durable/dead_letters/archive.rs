use chrono::{DateTime, Utc};
use sqlx::{Connection, MySql, QueryBuilder};

use super::{Binding, DeadLetter, Error, NativeQueue, OPERATION_TIMEOUT};
use crate::external_tables::bounded;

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

    /// Archives all active dead letters with this exact stored failure code
    /// in the configured queue. Clears pending replay requests and preserves
    /// the original messages and failures.
    ///
    /// Authorize the all-matches action separately from a listing. One
    /// transaction changes the entire matching set, independently of preview
    /// paging. Returns the number of committed transitions. An error or
    /// timeout does not establish the commit outcome.
    pub async fn archive_all_dead_letters_by_code(&self, code: &str) -> Result<u64, Error> {
        self.set_group_archive(code, true).await
    }

    /// Restores all archived dead letters with this exact stored failure code
    /// in the configured queue. They remain dead and unmarked.
    ///
    /// Like [`Self::archive_all_dead_letters_by_code`], operates on all
    /// eligible matches in one transaction and returns committed transitions.
    pub async fn restore_all_dead_letters_by_code(&self, code: &str) -> Result<u64, Error> {
        self.set_group_archive(code, false).await
    }

    /// Deletes a bounded page of archived episodes in this authorized queue.
    /// Expiration uses archive time and leaves active episodes and replay
    /// history untouched.
    pub async fn prune_archived_dead_letters(
        &self,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid("invalid native archive retention page"));
        }
        let deleted = tokio::time::timeout(
            OPERATION_TIMEOUT,
            sqlx::query(
                "DELETE FROM raddle_mysql_native_queue_items
                 WHERE tenant=? AND destination=? AND work_state='dead' AND archived_at<?
                 ORDER BY archived_at, envelope_id LIMIT ?",
            )
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .bind(before.naive_utc())
            .bind(limit)
            .execute(&self.store.pool),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        Ok(deleted.rows_affected())
    }

    async fn set_group_archive(&self, code: &str, archive: bool) -> Result<u64, Error> {
        if !bounded(code, 32) {
            return Err(Error::Invalid("invalid native dead-letter query"));
        }
        self.update_archive(code, archive, None).await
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
        Ok(self
            .update_archive(&failure.code, archive, Some(failure))
            .await?
            == 1)
    }

    async fn update_archive(
        &self,
        code: &str,
        archive: bool,
        selected: Option<&DeadLetter>,
    ) -> Result<u64, Error> {
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let mut connection = self.store.pool.acquire().await?;
            connection.close_on_drop();
            let mut tx = connection.begin().await?;
            // Keep the failure episode intact but invalidate old previews
            // even when archive and restore share the same DB timestamp.
            let mut update = QueryBuilder::<MySql>::new(
                "UPDATE raddle_mysql_native_queue_items
                 SET archived_at=CASE WHEN ",
            );
            update
                .push_bind(archive)
                .push(" THEN UTC_TIMESTAMP(6) ELSE NULL END,
                         archive_revision=archive_revision+1,
                         replay_requested_at=NULL, replay_requested_by=NULL, replay_requested_reason=NULL
                       WHERE work_state='dead' AND tenant=")
                .push_bind(self.tenant.as_bytes())
                .push(" AND destination=")
                .push_bind(self.destination.as_bytes())
                .push(" AND failure_code=")
                .push_bind(code.as_bytes())
                .push(" AND (archived_at IS NULL)=")
                .push_bind(archive);
            if let Some(failure) = selected {
                update
                    .push(" AND envelope_id=")
                    .push_bind(failure.id)
                    .push(" AND failure_episode=")
                    .push_bind(failure.episode)
                    .push(" AND failed_at <=> ")
                    .push_bind(failure.recorded_failed_at)
                    .push(" AND archive_revision=")
                    .push_bind(failure.archive_revision);
            }
            let changed = update.build().execute(&mut *tx).await?.rows_affected();
            tx.commit().await?;
            Ok(changed)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}
