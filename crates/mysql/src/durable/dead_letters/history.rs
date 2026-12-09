use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::Row;
use uuid::Uuid;

use super::{Error, NativeQueue, OPERATION_TIMEOUT};

/// A committed replay of a particular terminal episode.
#[derive(Debug)]
pub struct ReplayRecord {
    /// Failure episode number, used as the history cursor.
    pub episode: u64,
    /// UTC time at which the episode was recorded as terminal.
    pub failed_at: DateTime<Utc>,
    /// UTC time at which the original delivery was reopened.
    pub replayed_at: DateTime<Utc>,
    /// Authorized operator supplied for the replay.
    pub actor: String,
    /// Bounded reason supplied by that operator.
    pub reason: String,
}

impl NativeQueue {
    /// Lists bounded replay history for this queue and identity, in episode
    /// order. History survives the original reopening and subsequent failure.
    pub async fn replay_history(
        &self,
        id: Uuid,
        after_episode: u64,
        limit: u32,
    ) -> Result<Vec<ReplayRecord>, Error> {
        if id.is_nil() || !(1..=100).contains(&limit) {
            return Err(Error::Invalid("invalid native replay history page"));
        }
        let rows = tokio::time::timeout(
            OPERATION_TIMEOUT,
            sqlx::query(
                "SELECT failure_episode, failed_at, replayed_at, actor, reason
                 FROM raddle_mysql_native_replay_audit
                 WHERE tenant=? AND destination=? AND envelope_id=? AND failure_episode>?
                 ORDER BY failure_episode LIMIT ?",
            )
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .bind(id)
            .bind(after_episode)
            .bind(limit)
            .fetch_all(&self.store.pool),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        rows.into_iter()
            .map(|row| {
                Ok(ReplayRecord {
                    episode: row.try_get("failure_episode")?,
                    failed_at: row.try_get::<NaiveDateTime, _>("failed_at")?.and_utc(),
                    replayed_at: row.try_get::<NaiveDateTime, _>("replayed_at")?.and_utc(),
                    actor: String::from_utf8(row.try_get("actor")?).map_err(|_| Error::Conflict)?,
                    reason: String::from_utf8(row.try_get("reason")?)
                        .map_err(|_| Error::Conflict)?,
                })
            })
            .collect()
    }

    /// Expires a bounded page of old replay records in this authorized queue.
    /// It uses replay time and never deletes or reopens current custody.
    pub async fn prune_replay_history(
        &self,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid(
                "invalid native replay history retention page",
            ));
        }
        let deleted = tokio::time::timeout(
            OPERATION_TIMEOUT,
            sqlx::query(
                "DELETE FROM raddle_mysql_native_replay_audit
                 WHERE tenant=? AND destination=? AND replayed_at<?
                 ORDER BY replayed_at, envelope_id, failure_episode LIMIT ?",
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
}
