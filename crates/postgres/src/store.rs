use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use crate::{
    Claim, DeliveryKind, Error, FailureDisposition, Job, JobStatus, LogicalDeduplicationMode,
    RetryPolicy, Scope,
};

/// PostgreSQL-backed inbox/outbox. Clones share SQLx's pool and copy store settings.
#[derive(Clone)]
pub struct Store {
    pub(crate) pool: PgPool,
    pub(crate) logical_deduplication_mode: LogicalDeduplicationMode,
}

impl Store {
    /// Uses an application-provided pool. Does not migrate automatically.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            logical_deduplication_mode: LogicalDeduplicationMode::CompareByHash,
        }
    }
    /// Applies checksummed versioned migrations explicitly.
    pub async fn migrate(&self) -> Result<(), Error> {
        Ok(sqlx::migrate!().run(&self.pool).await?)
    }
    /// Starts a runtime-owned application transaction.
    pub async fn begin(&self) -> Result<Scope<'static>, Error> {
        Ok(Scope::enroll(self.pool.begin().await?))
    }

    /// Deletes a bounded page of expired idempotency records without live jobs.
    /// The caller explicitly chooses the end of the HTTP duplicate-protection window.
    pub async fn prune_idempotency(
        &self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid("invalid retention batch"));
        }
        let result = sqlx::query("WITH old AS (SELECT tenant,source,key FROM raddle_idempotency i WHERE tenant=$1 AND created_at < $2 AND NOT EXISTS(SELECT 1 FROM raddle_jobs j WHERE j.tenant=i.tenant AND j.message_id=i.message_id AND j.status IN ('ready','active')) ORDER BY created_at LIMIT $3 FOR UPDATE SKIP LOCKED) DELETE FROM raddle_idempotency i USING old WHERE i.tenant=old.tenant AND i.source=old.source AND i.key=old.key")
            .bind(tenant).bind(before).bind(i64::from(limit)).execute(&self.pool).await?;
        Ok(result.rows_affected())
    }

    /// Sets a finite pending-job budget. Lowering it does not delete accepted work.
    pub async fn set_capacity(&self, tenant: &str, maximum: u32) -> Result<(), Error> {
        if tenant.is_empty() || tenant.len() > 128 || !(1..=10_000_000).contains(&maximum) {
            return Err(Error::Invalid("invalid tenant capacity"));
        }
        sqlx::query("INSERT INTO raddle_quotas(tenant,max_pending) VALUES($1,$2) ON CONFLICT(tenant) DO UPDATE SET max_pending=excluded.max_pending")
            .bind(tenant).bind(maximum as i32).execute(&self.pool).await?;
        Ok(())
    }

    /// Deletes a bounded page of old completed tombstones with no retained replay audit.
    ///
    /// This ends duplicate protection for those identities. The caller chooses
    /// the retention cutoff explicitly; live or dead work is never deleted.
    pub async fn prune_completed(
        &self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid("invalid retention batch"));
        }
        let result = sqlx::query("WITH old AS (SELECT id FROM raddle_jobs j WHERE tenant=$1 AND status='completed' AND completed_at < $2 AND NOT EXISTS(SELECT 1 FROM raddle_replay_audit a WHERE a.job_id=j.id) AND NOT EXISTS(SELECT 1 FROM raddle_discard_audit a WHERE a.job_id=j.id) ORDER BY completed_at LIMIT $3 FOR UPDATE SKIP LOCKED) DELETE FROM raddle_jobs j USING old WHERE j.id=old.id")
            .bind(tenant).bind(before).bind(i64::from(limit)).execute(&self.pool).await?;
        Ok(result.rows_affected())
    }

    /// Claims bounded due work, fencing every takeover with a new generation.
    ///
    /// For a partition key, only its earliest unfinished visible job is eligible.
    /// Database sequence order is not an ordering guarantee between uncommitted producers.
    /// Leases must be between one millisecond and two hours; timestamp overflow is rejected.
    pub async fn claim(
        &self,
        kind: DeliveryKind,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        self.claim_inner(&[kind.as_str()], None, limit, lease, now, None)
            .await
    }

    /// Claims only one named endpoint. Other queues' leases and retry state are
    /// untouched, including their expiry sweep. This separates endpoint admission.
    pub async fn claim_for(
        &self,
        kind: DeliveryKind,
        destination: &str,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid destination alias"))?;
        self.claim_inner(
            &[kind.as_str()],
            Some(&[destination]),
            limit,
            lease,
            now,
            None,
        )
        .await
    }

    pub(crate) async fn claim_registered(
        &self,
        destinations: &[&str],
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        self.claim_inner(
            &[DeliveryKind::Local.as_str()],
            Some(destinations),
            limit,
            lease,
            now,
            None,
        )
        .await
    }

    pub(crate) async fn claim_remote_receipt(
        &self,
        tenant: &str,
        destination: &str,
        jobs: &[Uuid],
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid destination alias"))?;
        if tenant.is_empty() || tenant.len() > 128 || jobs.len() > 256 {
            return Err(Error::Invalid("invalid receipt claim scope"));
        }
        if jobs.is_empty() {
            return Ok(Vec::new());
        }
        self.claim_inner(
            &[DeliveryKind::Remote.as_str()],
            Some(&[destination]),
            jobs.len() as u32,
            lease,
            now,
            Some((tenant, jobs)),
        )
        .await
    }

    pub(crate) async fn claim_outbox(
        &self,
        destination: Option<&str>,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        let destinations = destination.map(|name| [name]);
        if let Some(name) = destination {
            raddle::SubscriptionName::try_new(name)
                .map_err(|_| Error::Invalid("invalid destination alias"))?;
        }
        self.claim_inner(
            &[
                DeliveryKind::Remote.as_str(),
                DeliveryKind::SameStoreQueue.as_str(),
            ],
            destinations.as_ref().map(|names| names.as_slice()),
            limit,
            lease,
            now,
            None,
        )
        .await
    }

    async fn claim_inner(
        &self,
        kinds: &[&str],
        destinations: Option<&[&str]>,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
        receipt: Option<(&str, &[Uuid])>,
    ) -> Result<Vec<Claim>, Error> {
        if kinds.contains(&DeliveryKind::ExclusiveInbox.as_str())
            || kinds.contains(&DeliveryKind::LeaderPinnedInbox.as_str())
        {
            return Err(Error::Invalid("exclusive inbox requires a listener"));
        }
        if !(1..=256).contains(&limit)
            || !(Duration::from_millis(1)..=Duration::from_secs(7200)).contains(&lease)
        {
            return Err(Error::Invalid("invalid claim bounds"));
        }
        let until = now
            .checked_add_signed(
                chrono::Duration::from_std(lease).map_err(|_| Error::Invalid("invalid lease"))?,
            )
            .ok_or(Error::Invalid("lease timestamp overflow"))?;
        let (tenant, jobs) =
            receipt.map_or((None, None), |(tenant, jobs)| (Some(tenant), Some(jobs)));
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            "WITH expired AS (
                SELECT id FROM raddle_jobs
                WHERE kind=ANY($1) AND ($3::text[] IS NULL OR destination=ANY($3))
                    AND ($4::text IS NULL OR tenant=$4) AND ($5::uuid[] IS NULL OR id=ANY($5))
                    AND (expires_at <= $2 OR attempts >= max_attempts)
                    AND (status='ready' OR (status='active' AND lease_until <= $2))
                FOR UPDATE SKIP LOCKED
             )
             UPDATE raddle_jobs j SET status='dead',
                last_error=CASE WHEN j.expires_at <= $2 THEN 'expired' ELSE 'attempts-exhausted' END,
                owner=NULL,lease_until=NULL FROM expired e WHERE j.id=e.id",
        )
        .bind(kinds).bind(now).bind(destinations).bind(tenant).bind(jobs)
        .execute(&mut *transaction).await?;
        let rows = sqlx::query(
            "WITH candidates AS (
                SELECT j.id FROM raddle_jobs j
                WHERE j.kind=ANY($1) AND ($6::text[] IS NULL OR j.destination=ANY($6))
                    AND ($7::text IS NULL OR j.tenant=$7) AND ($8::uuid[] IS NULL OR j.id=ANY($8))
                    AND j.available_at <= $2 AND j.attempts < j.max_attempts
                    AND (j.expires_at IS NULL OR j.expires_at > $2)
                    AND (j.status='ready' OR (j.status='active' AND j.lease_until <= $2))
                    AND NOT EXISTS (
                        SELECT 1 FROM raddle_jobs previous
                        WHERE j.partition_key IS NOT NULL AND previous.tenant=j.tenant AND previous.kind=j.kind
                            AND previous.destination=j.destination AND previous.partition_key=j.partition_key
                            AND previous.sequence < j.sequence AND previous.status NOT IN ('completed','dead','discarded')
                    )
                ORDER BY j.sequence LIMIT $3 FOR UPDATE OF j SKIP LOCKED
             )
             UPDATE raddle_jobs j SET status='active',owner=$4,lease_until=$5,
                generation=generation+1,attempts=attempts+1
             FROM candidates c WHERE j.id=c.id
             RETURNING j.id,j.owner,j.generation,j.envelope,j.source,j.tenant,j.destination,j.kind,j.attempts,j.max_attempts",
        )
        .bind(kinds).bind(now).bind(i64::from(limit)).bind(Uuid::new_v4())
        .bind(until).bind(destinations).bind(tenant).bind(jobs)
        .fetch_all(&mut *transaction).await?;
        let claims = rows
            .iter()
            .map(|row| {
                let mut claim = Claim::from_row(row)?;
                claim.same_store_queue =
                    row.try_get::<&str, _>("kind")? == DeliveryKind::SameStoreQueue.as_str();
                Ok(claim)
            })
            .collect::<Result<Vec<_>, sqlx::Error>>()?;
        transaction.commit().await?;
        Ok(claims)
    }

    /// Locks and verifies a claim before the application touches business data.
    /// A database row lock fences recovery while the execution transaction lives.
    pub async fn execution(
        &self,
        claim: &Claim,
        now: DateTime<Utc>,
    ) -> Result<Scope<'static>, Error> {
        Self::execution_in(self.pool.begin().await?, claim, now).await
    }

    pub(crate) async fn execution_in(
        mut transaction: Transaction<'static, Postgres>,
        claim: &Claim,
        now: DateTime<Utc>,
    ) -> Result<Scope<'static>, Error> {
        let held: Option<Uuid> = sqlx::query_scalar("SELECT id FROM raddle_jobs WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' AND lease_until > $4 FOR UPDATE")
            .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(now).fetch_optional(&mut *transaction).await?;
        if held.is_none() {
            return Err(Error::StaleClaim);
        }
        Ok(Scope::enroll(transaction).with_claim(claim.clone()))
    }

    /// Conditionally marks a confirmed outgoing delivery complete.
    pub async fn complete(&self, claim: &Claim, now: DateTime<Utc>) -> Result<(), Error> {
        let changed = sqlx::query("UPDATE raddle_jobs SET status='completed',completed_at=$4,owner=NULL,lease_until=NULL,last_error=NULL WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' AND lease_until > $4")
            .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(now).execute(&self.pool).await?;
        if changed.rows_affected() == 1 {
            Ok(())
        } else {
            Err(Error::StaleClaim)
        }
    }

    /// Returns an interrupted outbox claim without recording a send outcome.
    /// Only the current, unexpired owner can undo its own claim increment.
    pub(crate) async fn release_interrupted_send(&self, claim: &Claim) -> Result<(), Error> {
        let kind = if claim.same_store_queue {
            DeliveryKind::SameStoreQueue
        } else {
            DeliveryKind::Remote
        };
        let changed = sqlx::query(
            "WITH owned AS MATERIALIZED (
                SELECT id,lease_until FROM raddle_jobs
                WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' AND kind=$4
                FOR UPDATE
             )
             UPDATE raddle_jobs j SET status='ready',attempts=j.attempts-1,owner=NULL,lease_until=NULL
             FROM owned WHERE j.id=owned.id AND owned.lease_until > clock_timestamp()",
        )
        .bind(claim.id)
        .bind(claim.owner)
        .bind(claim.generation)
        .bind(kind.as_str())
        .execute(&self.pool)
        .await?;
        if changed.rows_affected() == 1 {
            Ok(())
        } else {
            Err(Error::StaleClaim)
        }
    }

    /// Records a classified failure or reschedules with deterministic bounded jitter.
    /// An expired lease cannot settle or release work, even before its next takeover.
    pub async fn fail(
        &self,
        claim: &Claim,
        disposition: FailureDisposition,
        policy: RetryPolicy,
        code: &'static str,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        Self::fail_on(&self.pool, claim, disposition, policy, code, now).await
    }

    pub(crate) async fn fail_on<'e>(
        executor: impl sqlx::Executor<'e, Database = Postgres>,
        claim: &Claim,
        disposition: FailureDisposition,
        policy: RetryPolicy,
        code: &'static str,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let terminal =
            disposition == FailureDisposition::Reject || claim.attempts >= claim.max_attempts;
        let due = if terminal {
            now
        } else {
            now.checked_add_signed(
                chrono::Duration::from_std(policy.delay(claim))
                    .map_err(|_| Error::Invalid("invalid retry duration"))?,
            )
            .ok_or(Error::Invalid("retry timestamp overflow"))?
        };
        let changed = sqlx::query("UPDATE raddle_jobs SET status=$4,available_at=$5,owner=NULL,lease_until=NULL,last_error=$6 WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' AND lease_until > $7")
            .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(if terminal { "dead" } else { "ready" }).bind(due).bind(code).bind(now).execute(executor).await?;
        if changed.rows_affected() == 1 {
            Ok(())
        } else {
            Err(Error::StaleClaim)
        }
    }

    /// Reads a payload-free status view inside an authenticated tenant scope.
    pub async fn inspect(&self, tenant: &str, id: Uuid) -> Result<Option<Job>, Error> {
        let row = sqlx::query("SELECT id,message_id,status,attempts,last_error FROM raddle_jobs WHERE tenant=$1 AND id=$2")
            .bind(tenant).bind(id).fetch_optional(&self.pool).await?;
        row.map(|row| {
            let status = match row.try_get::<&str, _>("status")? {
                "ready" => JobStatus::Ready,
                "active" => JobStatus::Active,
                "completed" => JobStatus::Completed,
                "dead" => JobStatus::Dead,
                "discarded" => JobStatus::Discarded,
                _ => return Err(Error::Invalid("corrupt persisted job status")),
            };
            Ok(Job {
                id: row.try_get("id")?,
                message_id: row.try_get("message_id")?,
                status,
                attempts: row.try_get::<i32, _>("attempts")? as u32,
                last_error: row.try_get("last_error")?,
            })
        })
        .transpose()
    }

    /// Requeues dead work with its original identity and a retained operator audit.
    pub async fn replay(
        &self,
        tenant: &str,
        id: Uuid,
        actor: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        self.replay_inner(tenant, id, actor, reason, now, None)
            .await
    }

    pub(crate) async fn replay_inner(
        &self,
        tenant: &str,
        id: Uuid,
        actor: &str,
        reason: &str,
        now: DateTime<Utc>,
        statement_timeout: Option<Duration>,
    ) -> Result<bool, Error> {
        if actor.is_empty() || actor.len() > 128 || reason.is_empty() || reason.len() > 1024 {
            return Err(Error::Invalid("invalid replay audit"));
        }
        if statement_timeout.is_some_and(|timeout| {
            !(Duration::from_millis(1)..=Duration::from_secs(2)).contains(&timeout)
        }) {
            return Err(Error::Invalid("invalid replay statement budget"));
        }
        let mut transaction = self.pool.begin().await?;
        if let Some(timeout) = statement_timeout {
            sqlx::query(
                "SELECT set_config('statement_timeout',$1,true),set_config('lock_timeout',$1,true)",
            )
            .bind(format!("{}ms", timeout.as_millis()))
            .execute(&mut *transaction)
            .await?;
        }
        sqlx::query("INSERT INTO raddle_quotas(tenant) VALUES($1) ON CONFLICT DO NOTHING")
            .bind(tenant)
            .execute(&mut *transaction)
            .await?;
        // Replay participates in the same tuple-version fence as staging,
        // including admissions enrolled with an older Repeatable Read snapshot.
        let capacity: i32 =
            sqlx::query_scalar("UPDATE raddle_quotas SET max_pending=max_pending WHERE tenant=$1 RETURNING max_pending")
                .bind(tenant)
                .fetch_one(&mut *transaction)
                .await?;
        // Never wait on a running execution while holding the admission lock.
        let candidate: Option<Uuid> = sqlx::query_scalar("SELECT id FROM raddle_jobs WHERE tenant=$1 AND id=$2 AND status='dead' AND (expires_at IS NULL OR expires_at>$3) FOR UPDATE SKIP LOCKED")
            .bind(tenant).bind(id).bind(now).fetch_optional(&mut *transaction).await?;
        if candidate.is_none() {
            return Ok(false);
        }
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND status IN ('ready','active')",
        )
        .bind(tenant)
        .fetch_one(&mut *transaction)
        .await?;
        if pending >= i64::from(capacity) {
            return Err(Error::Capacity);
        }
        let result = sqlx::query("UPDATE raddle_jobs SET status='ready',available_at=$3,attempts=0,last_error=NULL WHERE tenant=$1 AND id=$2 AND status='dead' AND (expires_at IS NULL OR expires_at > $3)")
            .bind(tenant).bind(id).bind(now).execute(&mut *transaction).await?;
        if result.rows_affected() == 0 {
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO raddle_replay_audit(job_id,actor,reason,replayed_at) VALUES($1,$2,$3,$4)",
        )
        .bind(id)
        .bind(actor)
        .bind(reason)
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(true)
    }
}
