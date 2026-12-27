use std::time::Duration;

use uuid::Uuid;

use crate::{Claim, Error, Store};

const ORDINARY_CUSTODY: &str = "j.kind='local' AND j.grouping_domain IS NULL
    AND NOT EXISTS (SELECT 1 FROM raddle_endpoint_policy_pauses p WHERE p.destination=j.destination)
    AND NOT EXISTS (SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=j.id)
    AND NOT EXISTS (SELECT 1 FROM raddle_batch_members m WHERE m.job_id=j.id)";

impl Store {
    /// Renews an explicit set of up to 256 held ordinary local inbox claims.
    ///
    /// `owner` identifies the page owner through any ordinary claim issued to
    /// it. Only claims in `held` with that owner and a matching live generation
    /// are eligible. Omitted, foreign, expired, locked and nonordinary claims
    /// are left alone.
    /// Use separate calls for distinct claim-page owners.
    ///
    /// Returns the IDs confirmed by the commit, in unspecified order. A
    /// deadline advances to PostgreSQL's current time plus `lease` or the
    /// message expiry, whichever is earlier, without shortening an existing
    /// lease. The duration must be 1 ms to 2 hours in whole milliseconds.
    /// No new attempt or generation is issued.
    /// This explicit call owns no timer. A running handler is already protected
    /// by its execution transaction's lock; use this for held work between
    /// transactions. A timeout near commit can leave the outcome unconfirmed.
    pub async fn heartbeat_inbox(
        &self,
        owner: &Claim,
        held: &[&Claim],
        lease: Duration,
    ) -> Result<Vec<Uuid>, Error> {
        if !owner.ordinary_inbox
            || held.len() > 256
            || !(Duration::from_millis(1)..=Duration::from_secs(7200)).contains(&lease)
            || !lease.subsec_nanos().is_multiple_of(1_000_000)
        {
            return Err(Error::Invalid("invalid inbox heartbeat owner or bounds"));
        }
        let (ids, generations): (Vec<_>, Vec<_>) = held
            .iter()
            .filter(|claim| claim.ordinary_inbox && claim.owner == owner.owner)
            .map(|claim| (claim.id, claim.generation))
            .unzip();
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            let mut tx = self.pool.begin_with("BEGIN ISOLATION LEVEL READ COMMITTED").await?;
            sqlx::query("SET LOCAL statement_timeout='2s'")
                .execute(&mut *tx)
                .await?;
            let locked: Vec<Uuid> = sqlx::query_scalar(&format!(
                "SELECT j.id FROM raddle_jobs j
                 WHERE j.status='active' AND j.owner=$1 AND {ORDINARY_CUSTODY}
                   AND (j.id,j.generation) IN (SELECT * FROM unnest($2::uuid[], $3::bigint[]))
                 ORDER BY j.id FOR UPDATE OF j SKIP LOCKED",
            ))
            .bind(owner.owner)
            .bind(&ids)
            .bind(&generations)
            .fetch_all(&mut *tx)
            .await?;
            // Check liveness after locking and recheck custody markers on a fresh
            // snapshot, in case another transaction just committed a marker.
            let renewed = sqlx::query_scalar(&format!(
                "UPDATE raddle_jobs j
                 SET lease_until=GREATEST(lease_until,
                       LEAST(expires_at, statement_timestamp() + $2::bigint * interval '1 millisecond'))
                 WHERE id=ANY($1) AND lease_until>statement_timestamp() AND {ORDINARY_CUSTODY}
                   AND (expires_at IS NULL OR expires_at>statement_timestamp())
                 RETURNING id",
            ))
            .bind(&locked)
            .bind(lease.as_millis() as i64)
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(renewed)
        })
        .await
        .map_err(|_| Error::InboxHeartbeatTimeout)?
    }
}
