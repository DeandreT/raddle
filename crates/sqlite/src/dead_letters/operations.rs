use chrono::{DateTime, Utc};
use sqlx::{QueryBuilder, Sqlite, SqliteConnection};
use uuid::Uuid;

use super::{Collection, Filter, restrict, validate, validate_batch};
use crate::{Error, Store, clock::Clock};

/// A retained operator action on a physical delivery.
#[derive(Debug, Eq, PartialEq)]
pub struct ReplayEntry {
    /// Trusted operator identity recorded by the caller.
    pub actor: String,
    /// Audit reason recorded by the caller.
    pub reason: String,
    /// When the replay transition was recorded.
    pub replayed_at: DateTime<Utc>,
}

impl Store {
    /// Requeues dead work with a retained operator audit, without reviving expired work.
    pub async fn replay(
        &self,
        tenant: &str,
        id: Uuid,
        actor: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let ids = [id];
        let filter = Filter {
            deliveries: Some(&ids),
            ..Filter::default()
        };
        Ok(self
            .replay_matching(tenant, &filter, actor, reason, now, 1)
            .await?
            != 0)
    }

    /// Atomically requeues up to `limit` matching, unarchived, unexpired dead
    /// deliveries and records one audit per transition. If the whole batch
    /// cannot fit the tenant's pending quota, it leaves custody unchanged.
    pub async fn replay_dead_letters(
        &self,
        tenant: &str,
        filter: &Filter<'_>,
        actor: &str,
        reason: &str,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        validate(tenant, filter, limit)?;
        self.replay_matching(tenant, filter, actor, reason, now, limit)
            .await
    }

    async fn replay_matching(
        &self,
        tenant: &str,
        filter: &Filter<'_>,
        actor: &str,
        reason: &str,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        if actor.is_empty() || actor.len() > 128 || reason.is_empty() || reason.len() > 1024 {
            return Err(Error::Invalid("invalid audit"));
        }
        let clock = Clock::new(now);
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        // Writer delay can expire custody, but does not change the caller's replay timestamp.
        let eligible_at = clock.now()?;
        let now = now.timestamp_millis();
        let mut selection = QueryBuilder::new("SELECT id FROM raddle_jobs");
        restrict(&mut selection, tenant, filter, Collection::Active);
        selection
            .push(" AND (expires_at IS NULL OR expires_at>")
            .push_bind(eligible_at)
            .push(")")
            .push(crate::grouping::REPLAY_COMPATIBLE);
        let ids = selected(&mut tx, selection, limit).await?;
        if ids.is_empty() {
            tx.commit().await?;
            return Ok(0);
        }
        let (pending, capacity): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM raddle_jobs WHERE tenant=? AND status IN ('ready','active')),max_pending FROM raddle_quotas WHERE tenant=?",
        )
        .bind(tenant).bind(tenant).fetch_one(&mut *tx).await?;
        if pending + ids.len() as i64 > capacity {
            return Err(Error::Capacity);
        }
        let mut update = QueryBuilder::new(
            "UPDATE raddle_jobs SET status='ready',attempts=0,last_error=NULL,failed_at=NULL,
                diagnostic_category=NULL,diagnostic_site=NULL,diagnostic_message=NULL,failure_fingerprint=NULL,available_at=",
        );
        update.push_bind(now).push(" WHERE id");
        bind_ids(&mut update, &ids);
        let count = update.build().execute(&mut *tx).await?.rows_affected();
        let mut audit = QueryBuilder::new(
            "INSERT INTO raddle_replay_audit(job_id,actor,reason,replayed_at) SELECT id,",
        );
        audit
            .push_bind(actor)
            .push(",")
            .push_bind(reason)
            .push(",")
            .push_bind(now)
            .push(" FROM raddle_jobs WHERE id");
        bind_ids(&mut audit, &ids);
        let recorded = audit.build().execute(&mut *tx).await?.rows_affected();
        if count != ids.len() as u64 || recorded != count {
            return Err(Error::Invalid("incomplete replay transition"));
        }
        tx.commit().await?;
        Ok(count)
    }

    /// Discards a bounded selection of dead deliveries and their attached audit
    /// records. The selection is reevaluated under the SQLite writer lock.
    pub async fn discard_dead_letters(
        &self,
        tenant: &str,
        filter: &Filter<'_>,
        collection: Collection,
        limit: u32,
    ) -> Result<u64, Error> {
        validate(tenant, filter, limit)?;
        let mut selection = QueryBuilder::new("SELECT id FROM raddle_jobs");
        restrict(&mut selection, tenant, filter, collection);
        self.discard_matching(selection, limit).await
    }

    /// Removes old archived deliveries with no retained replay audit. Run the
    /// separately bounded audit retention operation to expire that history.
    pub async fn prune_dead_letter_archive(
        &self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        validate_batch(tenant, limit)?;
        let mut selection = QueryBuilder::new(
            "SELECT id FROM raddle_jobs WHERE status='dead' AND NOT EXISTS (SELECT 1 FROM raddle_replay_audit WHERE job_id=raddle_jobs.id) AND tenant=",
        );
        selection
            .push_bind(tenant)
            .push(" AND archived_at<")
            .push_bind(before.timestamp_millis());
        self.discard_matching(selection, limit).await
    }

    async fn discard_matching(
        &self,
        selection: QueryBuilder<'_, Sqlite>,
        limit: u32,
    ) -> Result<u64, Error> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let ids = selected(&mut tx, selection, limit).await?;
        let mut count = 0;
        if !ids.is_empty() {
            let mut audit = QueryBuilder::new("DELETE FROM raddle_replay_audit WHERE job_id");
            bind_ids(&mut audit, &ids);
            audit.build().execute(&mut *tx).await?;
            let mut rows = QueryBuilder::new("DELETE FROM raddle_jobs WHERE id");
            bind_ids(&mut rows, &ids);
            count = rows.build().execute(&mut *tx).await?.rows_affected();
            if count != ids.len() as u64 {
                return Err(Error::Invalid("incomplete discard transition"));
            }
        }
        tx.commit().await?;
        Ok(count)
    }

    /// Returns the most recent operator replays, including those before a later
    /// episode on the same delivery. Entries with equal timestamps retain
    /// newest insertion order first.
    pub async fn dead_letter_replay_history(
        &self,
        tenant: &str,
        delivery: Uuid,
        limit: u32,
    ) -> Result<Vec<ReplayEntry>, Error> {
        validate_batch(tenant, limit)?;
        let raw: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT a.actor,a.reason,a.replayed_at FROM raddle_replay_audit a JOIN raddle_jobs j ON a.job_id=j.id WHERE j.tenant=? AND j.id=? ORDER BY a.id DESC LIMIT ?",
        )
        .bind(tenant).bind(delivery.to_string()).bind(i64::from(limit))
        .fetch_all(&self.pool).await?;
        raw.into_iter()
            .map(|(actor, reason, replayed_at)| {
                Ok(ReplayEntry {
                    actor,
                    reason,
                    replayed_at: DateTime::from_timestamp_millis(replayed_at)
                        .ok_or(Error::Invalid("invalid replay timestamp"))?,
                })
            })
            .collect()
    }

    /// Removes up to `limit` replay audits older than the cutoff for the
    /// authorized tenant, without altering any delivery.
    pub async fn prune_dead_letter_replay_history(
        &self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        validate_batch(tenant, limit)?;
        let result = sqlx::query(
            "DELETE FROM raddle_replay_audit WHERE id IN (SELECT a.id FROM raddle_replay_audit a JOIN raddle_jobs j ON a.job_id=j.id WHERE j.tenant=? AND a.replayed_at<? ORDER BY a.id LIMIT ?)",
        ).bind(tenant).bind(before.timestamp_millis()).bind(i64::from(limit)).execute(&self.pool).await?;
        Ok(result.rows_affected())
    }
}

async fn selected(
    tx: &mut SqliteConnection,
    mut query: QueryBuilder<'_, Sqlite>,
    limit: u32,
) -> Result<Vec<String>, Error> {
    Ok(query
        .push(" ORDER BY sequence LIMIT ")
        .push_bind(i64::from(limit))
        .build_query_scalar()
        .fetch_all(tx)
        .await?)
}

fn bind_ids<'a>(query: &mut QueryBuilder<'a, Sqlite>, ids: &'a [String]) {
    query.push(" IN (");
    let mut values = query.separated(",");
    for id in ids {
        values.push_bind(id.as_str());
    }
    values.push_unseparated(")");
}
