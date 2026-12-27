use chrono::{DateTime, Utc};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::dead_letters::bounded;
use crate::{Error, Store};

impl Store {
    /// Retires at most ten archived jobs older than the exclusive cutoff.
    ///
    /// The cutoff applies to archive time. The caller must authorize the tenant
    /// and retention action. Locked rows are skipped and can be retried. Each
    /// retirement keeps a terminal duplicate-protection record, its retained
    /// envelope, and all existing audit and failure history.
    pub async fn expire_archived_dead_letters(
        &self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
        actor: &str,
        reason: &str,
    ) -> Result<u64, Error> {
        if !(1..=10).contains(&limit)
            || !bounded(tenant, 128)
            || !bounded(actor, 128)
            || !bounded(reason, 512)
        {
            return Err(Error::Invalid(
                "invalid dead-letter archive retention request",
            ));
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *tx)
            .await?;
        let (changed, audited): (i64, i64) = sqlx::query_as(
            "WITH candidates AS (
                 SELECT id FROM raddle_jobs
                 WHERE tenant=$1 AND status='dead' AND archived_at < $2
                 ORDER BY archived_at,sequence LIMIT $3 FOR UPDATE SKIP LOCKED
             ), changed AS (
                 UPDATE raddle_jobs j SET status='discarded',archived_at=NULL,owner=NULL,lease_until=NULL
                 FROM candidates c WHERE j.id=c.id RETURNING j.id
             ), audited AS (
                 INSERT INTO raddle_dead_letter_archive_audit(job_id,action,actor,reason,acted_at)
                 SELECT id,'expire',$4,$5,statement_timestamp() FROM changed RETURNING id
             )
             SELECT (SELECT count(*) FROM changed),(SELECT count(*) FROM audited)",
        )
        .bind(tenant)
        .bind(before)
        .bind(i64::from(limit))
        .bind(actor)
        .bind(reason)
        .fetch_one(&mut *tx)
        .await?;
        if changed != audited {
            return Err(Error::Invalid("archive retention audit was not retained"));
        }
        tx.commit().await?;
        Ok(changed as u64)
    }
}

pub(super) async fn change_archive_locked(
    tx: &mut PgConnection,
    tenant: &str,
    id: Uuid,
    archive: bool,
    actor: &str,
    reason: &str,
) -> Result<bool, Error> {
    // An archive/restore cycle invalidates previously confirmed previews even
    // though it does not create a new failure episode.
    let (changed, audited): (i64, i64) = sqlx::query_as(
        "WITH changed AS (
             UPDATE raddle_jobs
             SET archived_at=CASE WHEN $3 THEN statement_timestamp() ELSE NULL END,
                 generation=generation+1
             WHERE tenant=$1 AND id=$2 AND status='dead' AND (archived_at IS NULL)=$3
             RETURNING id
         ), audited AS (
             INSERT INTO raddle_dead_letter_archive_audit(job_id,action,actor,reason,acted_at)
             SELECT id,CASE WHEN $3 THEN 'archive' ELSE 'restore' END,$4,$5,statement_timestamp()
             FROM changed RETURNING id
         )
         SELECT (SELECT count(*) FROM changed),(SELECT count(*) FROM audited)",
    )
    .bind(tenant)
    .bind(id)
    .bind(archive)
    .bind(actor)
    .bind(reason)
    .fetch_one(tx)
    .await?;
    if changed != audited {
        return Err(Error::Invalid("archive action audit was not retained"));
    }
    Ok(changed == 1)
}
