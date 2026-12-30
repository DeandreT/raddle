use uuid::Uuid;

use crate::{Error, Store};

const MAX_JOBS: usize = 256;

/// Committed changes from one scoped outbox operation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, sqlx::FromRow)]
pub struct OutgoingMaintenance {
    /// Deliveries discarded with an audit and an identity tombstone.
    pub discarded: i64,
    /// Expired claims returned to the ordinary outbox worker for reassignment.
    pub released: i64,
}

impl Store {
    /// Audits selected discards and releases selected expired claims in one
    /// transaction for an independently authorized tenant and remote destination.
    ///
    /// Uses internal job IDs, not message IDs. A live or concurrently locked
    /// claim is left alone. Release keeps the original bytes, time and attempt
    /// budget; the normal worker assigns its next generation when eligible.
    /// An expired publisher may already have sent the envelope.
    pub async fn discard_and_release_outgoing(
        &self,
        tenant: &str,
        destination: &str,
        discard: &[Uuid],
        release: &[Uuid],
        actor: &str,
        reason: &str,
    ) -> Result<OutgoingMaintenance, Error> {
        validate_selection(
            tenant,
            destination,
            discard.len().saturating_add(release.len()),
        )?;
        if actor.is_empty() || actor.len() > 128 || reason.is_empty() || reason.len() > 1024 {
            return Err(Error::Invalid("invalid outgoing discard audit"));
        }
        if discard.iter().any(|id| release.contains(id)) {
            return Err(Error::Invalid("overlapping outgoing selections"));
        }
        Ok(sqlx::query_as(
            "WITH selected AS (
                SELECT id FROM raddle_jobs
                WHERE tenant=$1 AND destination=$2 AND kind='remote'
                  AND (id=ANY($3) OR NOT EXISTS (SELECT 1 FROM raddle_policy_attempts p
                       WHERE p.job_id=raddle_jobs.id AND p.uncertain))
                  AND ((id=ANY($3) AND status='ready')
                    OR ((id=ANY($3) OR id=ANY($4)) AND status='active'
                        AND lease_until<=statement_timestamp()))
                ORDER BY id FOR UPDATE SKIP LOCKED
             ), changed AS (
                UPDATE raddle_jobs j
                SET status=CASE WHEN j.id=ANY($3) THEN 'discarded' ELSE 'ready' END,
                    owner=NULL, lease_until=NULL
                FROM selected s WHERE j.id=s.id RETURNING j.id,j.status
             ), audit AS (
                INSERT INTO raddle_discard_audit(job_id,actor,reason,discarded_at)
                SELECT id,$5,$6,statement_timestamp() FROM changed WHERE status='discarded'
                RETURNING job_id
             )
             SELECT (SELECT count(*) FROM audit) AS discarded,
                    (SELECT count(*) FROM changed WHERE status='ready') AS released",
        )
        .bind(tenant)
        .bind(destination)
        .bind(discard)
        .bind(release)
        .bind(actor)
        .bind(reason)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Deletes selected unowned outgoing jobs in one authorized tenant and
    /// destination. Pass a one-element slice for a single delivery. Active
    /// claims and rows with replay or discard history are preserved.
    ///
    /// This explicit hard delete ends duplicate protection for removed
    /// identities. Prefer discard when the identity and operator history must
    /// remain. Missing, duplicate and concurrently locked selections do not
    /// artificially increase the returned deletion count.
    pub async fn delete_outgoing(
        &self,
        tenant: &str,
        destination: &str,
        jobs: &[Uuid],
    ) -> Result<u64, Error> {
        validate_selection(tenant, destination, jobs.len())?;
        Ok(sqlx::query(
            "WITH selected AS (
                SELECT j.id FROM raddle_jobs j
                WHERE j.tenant=$1 AND j.destination=$2 AND j.kind='remote'
                  AND j.id=ANY($3) AND j.status<>'active'
                  AND NOT EXISTS(SELECT 1 FROM raddle_replay_audit a WHERE a.job_id=j.id)
                  AND NOT EXISTS(SELECT 1 FROM raddle_discard_audit a WHERE a.job_id=j.id)
                ORDER BY j.id FOR UPDATE SKIP LOCKED
             )
             DELETE FROM raddle_jobs j USING selected s WHERE j.id=s.id",
        )
        .bind(tenant)
        .bind(destination)
        .bind(jobs)
        .execute(&self.pool)
        .await?
        .rows_affected())
    }
}

fn validate_selection(tenant: &str, destination: &str, length: usize) -> Result<(), Error> {
    if tenant.is_empty()
        || tenant.len() > 128
        || tenant.chars().any(char::is_control)
        || length > MAX_JOBS
    {
        return Err(Error::Invalid("invalid outgoing selection"));
    }
    raddle::SubscriptionName::try_new(destination)
        .map_err(|_| Error::Invalid("invalid destination alias"))?;
    Ok(())
}
