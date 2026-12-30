use crate::{
    Claim, Error, FailureDisposition, JobStatus, RetryPolicy, Store, store::ORDINARY_INBOX_CUSTODY,
};

impl Store {
    /// Acknowledges 1–256 distinct, already handled ordinary local claims for one tenant.
    ///
    /// This runs no handlers. For effects that must commit with a delivery, use
    /// [`Store::execution`] instead. A stale, expired, locked or ineligible member
    /// prevents the whole set from settling. Reconcile an uncertain commit before retrying.
    pub async fn settle_handled_inbox(&self, claims: &[&Claim]) -> Result<(), Error> {
        let (mut tx, locked) = self.lock_inbox(claims).await?;
        // Sample time and custody after acquiring every lock, on a fresh snapshot.
        let changed = sqlx::query(&format!(
            "UPDATE raddle_jobs j SET status='completed',completed_at=statement_timestamp(),
                 owner=NULL,lease_until=NULL,last_error=NULL
             WHERE j.id=ANY($1) AND {ORDINARY_INBOX_CUSTODY}
               AND j.lease_until>statement_timestamp()
               AND (j.expires_at IS NULL OR j.expires_at>statement_timestamp())"
        ))
        .bind(&locked)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != claims.len() as u64 {
            tx.rollback().await?;
            return Err(Error::StaleClaim);
        }
        tx.commit().await?;
        #[cfg(feature = "store-metrics")]
        if let Some(metrics) = &self.metrics {
            for _ in claims {
                metrics.record_settlement("completed");
            }
        }
        Ok(())
    }

    /// Settles one ordinary local failure. Returns the committed state of this
    /// attempt, even if a different worker immediately takes the next attempt.
    pub async fn settle_failed_inbox(
        &self,
        claim: &Claim,
        disposition: FailureDisposition,
        policy: RetryPolicy,
        code: &'static str,
    ) -> Result<JobStatus, Error> {
        let (mut tx, _) = self.lock_inbox(&[claim]).await?;
        let now = sqlx::query_scalar(&format!(
            "SELECT statement_timestamp() FROM raddle_jobs j
             WHERE j.id=$1 AND {ORDINARY_INBOX_CUSTODY}
               AND j.lease_until>statement_timestamp()
               AND (j.expires_at IS NULL OR j.expires_at>statement_timestamp())"
        ))
        .bind(claim.id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::StaleClaim)?;
        Self::fail_on(&mut *tx, claim, disposition, policy, code, now).await?;
        tx.commit().await?;
        #[cfg(feature = "store-metrics")]
        self.record_failure_settlement(claim, disposition);
        Ok(if claim.terminal(disposition) {
            JobStatus::Dead
        } else {
            JobStatus::Ready
        })
    }

    async fn lock_inbox(
        &self,
        claims: &[&Claim],
    ) -> Result<(sqlx::Transaction<'static, sqlx::Postgres>, Vec<uuid::Uuid>), Error> {
        if !(1..=256).contains(&claims.len())
            || claims
                .iter()
                .any(|c| !c.ordinary_inbox || c.tenant != claims[0].tenant)
        {
            return Err(Error::Invalid("invalid ordinary inbox settlement"));
        }
        let ids: Vec<_> = claims.iter().map(|c| c.id).collect();
        let owners: Vec<_> = claims.iter().map(|c| c.owner).collect();
        let generations: Vec<_> = claims.iter().map(|c| c.generation).collect();
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *tx)
            .await?;
        // Lock each job at most once. A repeated token cannot stand in for a
        // missing member, and an executing handler keeps its own transaction.
        let locked = sqlx::query_scalar::<_, uuid::Uuid>(
            "SELECT j.id FROM raddle_jobs j
             WHERE j.tenant=$1 AND j.kind='local' AND j.status='active'
               AND (j.id,j.owner,j.generation) IN
                   (SELECT * FROM unnest($2::uuid[], $3::uuid[], $4::bigint[]))
             ORDER BY j.id FOR UPDATE OF j SKIP LOCKED",
        )
        .bind(&claims[0].tenant)
        .bind(&ids)
        .bind(&owners)
        .bind(&generations)
        .fetch_all(&mut *tx)
        .await?;
        if locked.len() != claims.len() {
            tx.rollback().await?;
            return Err(Error::StaleClaim);
        }
        Ok((tx, locked))
    }
}
