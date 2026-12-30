//! Opt-in local endpoint custody operations. Never mix this owner with a legacy
//! worker for the same subscription. Policies, not `Delivery::max_attempts`, own
//! the retry budget; expiry and partition fences still apply.

use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::Row;
use sqlx::{PgConnection, Postgres, Transaction};
use uuid::Uuid;

use crate::{Claim, Delivery, DeliveryKind, Error, Scope, Store};

mod clock;
use clock::EffectiveNow;

/// One encoded typed fault and its configured remote outbox aliases.
/// The caller authorizes destinations; the claim supplies source and tenant.
pub struct PolicyFault {
    envelope: raddle::wire::Envelope,
    destinations: Vec<String>,
}

impl PolicyFault {
    /// Publish once per distinct alias, sharing a single message identity.
    pub fn new(
        envelope: raddle::wire::Envelope,
        publication: &str,
        reply: Option<&str>,
    ) -> Result<Self, Error> {
        if envelope.contract() != "raddle.fault" {
            return Err(Error::Invalid("expected typed policy fault"));
        }
        let mut destinations = vec![publication.to_owned()];
        if let Some(alias) = reply.filter(|alias| *alias != publication) {
            destinations.push(alias.to_owned());
        }
        for alias in &destinations {
            raddle::SubscriptionName::try_new(alias.as_str())
                .map_err(|_| Error::Invalid("invalid policy fault alias"))?;
        }
        Ok(Self {
            envelope,
            destinations,
        })
    }

    async fn commit(
        self,
        tx: Transaction<'_, Postgres>,
        claim: &Claim,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        // Never attach the claim: Scope::commit would complete the dead job.
        let mut scope = Scope::enroll(tx);
        let deliveries: Vec<_> = self
            .destinations
            .into_iter()
            .map(|alias| Delivery::new(DeliveryKind::Remote, alias, now))
            .collect();
        if let Err(error) = scope
            .stage(
                claim.destination(),
                claim.tenant(),
                &self.envelope,
                &deliveries,
            )
            .await
        {
            scope.rollback().await?;
            return Err(error);
        }
        scope.commit(now).await
    }
}

enum Fence {
    Custody,
    Execution,
}

async fn authority_time(
    connection: &mut PgConnection,
    grouped: bool,
    caller: &EffectiveNow,
) -> Result<DateTime<Utc>, Error> {
    if grouped {
        Ok(sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(connection)
            .await?)
    } else {
        caller.current()
    }
}

/// Result of re-entering an ordinary local policy claim after rollback.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PolicyRetry {
    /// Committed entry into the next handling attempt.
    Started(u64),
    /// Committed expiry of the supplied attempt without starting another.
    Expired,
    /// The caller stopped before admission; custody is unchanged.
    Cancelled,
}

/// Fenced post-rollback custody disposition.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum PolicySettlement {
    /// Move to the queue tail, keeping identity and policy counters.
    QueueAt(DateTime<Utc>),
    /// Move to the queue tail and pause this endpoint until the same UTC time.
    RateLimited(DateTime<Utc>),
    /// Retain a successful terminal tombstone without dead-lettering.
    Discard,
    /// Quarantine without exposing formatted application errors.
    DeadLetter,
    /// Quarantine because replay of handling effects was not authorized.
    ReplayDenied,
}

/// Operator assertion after reconciling an uncertain policy execution.
#[derive(Clone, Copy, Debug)]
pub enum PolicyRecovery {
    /// All failed-attempt effects were verified rolled back.
    RolledBack,
    /// Stable application idempotency guards every potentially repeated effect.
    Idempotent,
}

fn until(now: DateTime<Utc>, lease: Duration) -> Result<DateTime<Utc>, Error> {
    if !(Duration::from_millis(1)..=Duration::from_secs(7200)).contains(&lease) {
        return Err(Error::Invalid("invalid policy lease"));
    }
    now.checked_add_signed(
        chrono::Duration::from_std(lease).map_err(|_| Error::Invalid("invalid lease"))?,
    )
    .ok_or(Error::Invalid("policy lease overflow"))
}

async fn fence(
    tx: &mut Transaction<'_, Postgres>,
    claim: &Claim,
    clock: &EffectiveNow,
    kind: Fence,
) -> Result<DateTime<Utc>, Error> {
    if claim.grouping_mode == Some(crate::grouping::Mode::Direct) {
        return Err(Error::Invalid(
            "grouped direct job cannot use policy custody",
        ));
    }
    let held = sqlx::query("SELECT lease_until,expires_at FROM raddle_jobs WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' FOR UPDATE")
        .bind(claim.id).bind(claim.owner).bind(claim.generation).fetch_optional(&mut **tx).await?;
    let held = held.ok_or(Error::StaleClaim)?;
    // Sample after BOTH connection admission and the actual row-lock wait. The
    // row remains locked until settlement or the original scoped transaction ends.
    let now = authority_time(tx, claim.grouping_mode.is_some(), clock).await?;
    let lease: Option<DateTime<Utc>> = held.try_get("lease_until")?;
    let expiry: Option<DateTime<Utc>> = held.try_get("expires_at")?;
    if lease.is_none_or(|until| until <= now)
        || (matches!(kind, Fence::Execution) && expiry.is_some_and(|until| until <= now))
    {
        return Err(Error::StaleClaim);
    }
    Ok(now)
}

async fn pause_claim(
    tx: &mut Transaction<'_, Postgres>,
    claim: &Claim,
    paused_until: DateTime<Utc>,
    clock: &EffectiveNow,
) -> Result<DateTime<Utc>, Error> {
    // Match claim_policy_for's pause-row -> job-row lock order.
    sqlx::query(
        "SELECT destination FROM raddle_endpoint_policy_pauses WHERE destination=$1 FOR UPDATE",
    )
    .bind(&claim.destination)
    .execute(&mut **tx)
    .await?;
    let now = fence(tx, claim, clock, Fence::Custody).await?;
    let changed = sqlx::query("INSERT INTO raddle_endpoint_policy_pauses(destination,paused_until) SELECT $1,$2 WHERE EXISTS(SELECT 1 FROM raddle_jobs WHERE id=$3 AND lease_until>$4) ON CONFLICT(destination) DO UPDATE SET paused_until=GREATEST(raddle_endpoint_policy_pauses.paused_until,excluded.paused_until)")
        .bind(&claim.destination).bind(paused_until).bind(claim.id).bind(now).execute(&mut **tx).await?;
    if changed.rows_affected() != 1 {
        return Err(Error::StaleClaim);
    }
    Ok(now)
}

impl Store {
    /// Claims only this local policy endpoint. Claim acquisition is not an actual
    /// handling attempt. Expired leases remain recoverable without sampling a
    /// fictitious handler failure. Endpoint pauses are persisted across owners.
    pub async fn claim_policy_for(
        &self,
        destination: &str,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        let clock = EffectiveNow::new(now);
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid policy endpoint"))?;
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid("invalid policy batch"));
        }
        until(now, lease)?;
        let mut tx = self.pool.begin().await?;
        sqlx::query("INSERT INTO raddle_endpoint_policy_pauses(destination,paused_until) VALUES($1,$2) ON CONFLICT DO NOTHING")
            .bind(destination).bind(now).execute(&mut *tx).await?;
        let paused: DateTime<Utc> = sqlx::query_scalar("SELECT paused_until FROM raddle_endpoint_policy_pauses WHERE destination=$1 FOR UPDATE")
            .bind(destination).fetch_one(&mut *tx).await?;
        let now = clock.current()?;
        let lease_until = until(now, lease)?;
        if paused > now {
            return Ok(Vec::new());
        }
        sqlx::query("WITH expired AS (SELECT id FROM raddle_jobs WHERE kind='local' AND grouping_domain IS NULL AND destination=$1 AND expires_at <= $2 AND (status='ready' OR (status='active' AND lease_until <= $2)) FOR UPDATE SKIP LOCKED) UPDATE raddle_jobs j SET status='dead',last_error='expired',owner=NULL,lease_until=NULL FROM expired e WHERE j.id=e.id")
            .bind(destination).bind(now).execute(&mut *tx).await?;
        let rows = sqlx::query("WITH candidates AS (SELECT j.id FROM raddle_jobs j WHERE j.kind='local' AND j.grouping_domain IS NULL AND j.destination=$1 AND j.available_at <= $2 AND (j.expires_at IS NULL OR j.expires_at > $2) AND (j.status='ready' OR (j.status='active' AND j.lease_until <= $2)) AND NOT EXISTS (SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=j.id AND p.uncertain) AND NOT EXISTS (SELECT 1 FROM raddle_jobs previous WHERE j.partition_key IS NOT NULL AND previous.tenant=j.tenant AND previous.kind=j.kind AND previous.destination=j.destination AND previous.partition_key=j.partition_key AND previous.sequence < j.sequence AND previous.status NOT IN ('completed','dead','discarded')) ORDER BY j.sequence LIMIT $3 FOR UPDATE OF j SKIP LOCKED) UPDATE raddle_jobs j SET status='active',owner=$4,lease_until=$5,generation=generation+1 FROM candidates c WHERE j.id=c.id
            RETURNING j.id,j.owner,j.generation,j.envelope,j.source,j.tenant,j.destination,j.attempts,j.max_attempts,
                      j.kafka_topic,j.kafka_partition,j.kafka_offset")
            .bind(destination).bind(now).bind(i64::from(limit)).bind(Uuid::new_v4()).bind(lease_until)
            .fetch_all(&mut *tx).await?;
        let claims = rows
            .iter()
            .map(|row| Claim::from_row(row, None, None))
            .collect::<Result<Vec<_>, Error>>()?;
        tx.commit().await?;
        Ok(claims)
    }

    /// Persists one actual attempt before entering its execution transaction.
    /// Renews only an unexpired matching lease; a stale owner cannot resurrect
    /// itself. Returns a 1-based count retained across requeue and operator replay.
    /// A crash between this call and handler entry can conservatively consume a slot.
    /// Grouped leases and expiry use the database clock. Ordinary claims use
    /// caller time plus monotonic admission and row-lock waits.
    pub async fn begin_policy_attempt(
        &self,
        claim: &Claim,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<u64, Error> {
        let clock = EffectiveNow::new(now);
        if claim.grouping_mode.is_none() {
            until(now, lease)?;
        }
        let mut tx = self.pool.begin().await?;
        let now = fence(&mut tx, claim, &clock, Fence::Execution).await?;
        Self::start_attempt(tx, claim, lease, now).await
    }

    /// Retry a decoded ordinary handler failure only after its rollback was
    /// acknowledged. Check cancellation and time after both row locks. Only
    /// `Expired` authorizes a notification; errors (including commit errors)
    /// give the caller no such evidence. Grouped claims use their own admission.
    pub async fn begin_policy_retry(
        &self,
        claim: &Claim,
        previous: u64,
        lease: Duration,
        now: DateTime<Utc>,
        cancelled: impl FnOnce() -> bool,
    ) -> Result<PolicyRetry, Error> {
        self.begin_policy_retry_with_fault(claim, previous, lease, now, cancelled, || Ok(None))
            .await
    }

    /// As [`Self::begin_policy_retry`], preparing an optional outbox fault only
    /// on fenced expiry. Preparation must be synchronous and side-effect free.
    pub async fn begin_policy_retry_with_fault(
        &self,
        claim: &Claim,
        previous: u64,
        lease: Duration,
        now: DateTime<Utc>,
        cancelled: impl FnOnce() -> bool,
        prepare: impl FnOnce() -> Result<Option<PolicyFault>, Error>,
    ) -> Result<PolicyRetry, Error> {
        if claim.grouping_mode.is_some() || previous == 0 {
            return Err(Error::Invalid("expected ordinary policy retry"));
        }
        let clock = EffectiveNow::new(now);
        until(now, lease)?;
        let mut tx = self.pool.begin().await?;
        // Policy claim acquisition snapshots attempts without incrementing it.
        // A successor cannot adopt its predecessor's cleared handling marker.
        let held = sqlx::query(
            "SELECT j.lease_until,j.expires_at FROM raddle_jobs j
             JOIN raddle_policy_attempts p ON p.job_id=j.id
             WHERE j.id=$1 AND j.owner=$2 AND j.generation=$3 AND j.status='active'
               AND j.kind='local' AND j.grouping_domain IS NULL
               AND p.handling=$4 AND NOT p.uncertain AND j.attempts>$5 FOR UPDATE OF j,p",
        )
        .bind(claim.id)
        .bind(claim.owner)
        .bind(claim.generation)
        .bind(i64::try_from(previous).map_err(|_| Error::Invalid("invalid handling count"))?)
        .bind(claim.attempts)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::StaleClaim)?;
        if cancelled() {
            tx.rollback().await?;
            return Ok(PolicyRetry::Cancelled);
        }
        let now = clock.current()?;
        let expiry: Option<DateTime<Utc>> = held.try_get("expires_at")?;
        let lease_until: Option<DateTime<Utc>> = held.try_get("lease_until")?;
        if lease_until.is_none_or(|end| end <= now) {
            return Err(Error::StaleClaim);
        }
        if expiry.is_some_and(|end| end <= now) {
            let changed = sqlx::query(
                "UPDATE raddle_jobs SET status='dead',last_error='expired',owner=NULL,lease_until=NULL
                 WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active'
                   AND lease_until>$4 AND expires_at<=$4",
            )
            .bind(claim.id)
            .bind(claim.owner)
            .bind(claim.generation)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            if changed.rows_affected() != 1 {
                return Err(Error::StaleClaim);
            }
            match prepare() {
                Ok(Some(fault)) => fault.commit(tx, claim, now).await?,
                Ok(None) => tx.commit().await?,
                Err(error) => {
                    tx.rollback().await?;
                    return Err(error);
                }
            }
            return Ok(PolicyRetry::Expired);
        }
        Self::start_attempt(tx, claim, lease, now)
            .await
            .map(PolicyRetry::Started)
    }

    async fn start_attempt(
        mut tx: Transaction<'_, Postgres>,
        claim: &Claim,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<u64, Error> {
        let lease_until = until(now, lease)?;
        let changed = sqlx::query("UPDATE raddle_jobs SET lease_until=$5,attempts=LEAST(attempts::bigint+1,2147483647)::integer WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' AND lease_until>$4 AND (expires_at IS NULL OR expires_at>$4) AND NOT EXISTS (SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=raddle_jobs.id AND p.uncertain)")
            .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(now).bind(lease_until).execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            return Err(Error::StaleClaim);
        }
        // Persist uncertainty before any business effect. A lost connection can
        // never make an uncertain attempt silently eligible for lease recovery.
        let count: i64 = sqlx::query_scalar("INSERT INTO raddle_policy_attempts(job_id,handling,uncertain) VALUES($1,1,true) ON CONFLICT(job_id) DO UPDATE SET handling=raddle_policy_attempts.handling+1,uncertain=true RETURNING handling")
            .bind(claim.id).fetch_one(&mut *tx).await?;
        tx.commit().await?;
        Ok(count as u64)
    }

    /// Acquires the original scoped transaction after checking lease AND message
    /// expiry. Samples database time for grouped claims and effective caller
    /// time otherwise, after pool and row-lock waits.
    pub async fn policy_execution(
        &self,
        claim: &Claim,
        now: DateTime<Utc>,
    ) -> Result<Scope<'static>, Error> {
        let clock = EffectiveNow::new(now);
        let mut tx = self.pool.begin().await?;
        if let Some(slot) = &claim.slot {
            slot.fence_transaction(&mut tx).await?;
        }
        fence(&mut tx, claim, &clock, Fence::Execution).await?;
        let scope = Scope::enroll(tx).with_claim(claim.clone());
        Ok(if claim.grouping_mode.is_some() {
            // Policy entry already recorded its conservative in-flight marker.
            scope.with_grouped_pool(self.pool.clone(), false)
        } else {
            scope
        })
    }

    /// Records an authorized cooldown after joined rollback and successful repair.
    /// Keep the live lease and partition order. If ownership ends during the
    /// wait, ordinary claim acquisition still observes the original retry time.
    /// Grouped jobs retain their separate admission and timing rules.
    pub async fn prepare_policy_cooldown(
        &self,
        claim: &Claim,
        delay: Duration,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        if claim.grouping_mode.is_some() {
            return Ok(());
        }
        let clock = EffectiveNow::new(now);
        let due = chrono::Duration::from_std(delay)
            .ok()
            .and_then(|delay| now.checked_add_signed(delay))
            .ok_or(Error::Invalid("invalid policy cooldown"))?;
        let mut tx = self.pool.begin().await?;
        fence(&mut tx, claim, &clock, Fence::Custody).await?;
        sqlx::query(
            "SELECT job_id FROM raddle_policy_attempts WHERE job_id=$1 AND uncertain FOR UPDATE",
        )
        .bind(claim.id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::StaleClaim)?;
        let changed =
            sqlx::query("UPDATE raddle_jobs SET available_at=$2 WHERE id=$1 AND lease_until>$3")
                .bind(claim.id)
                .bind(due)
                .bind(clock.current()?)
                .execute(&mut *tx)
                .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::StaleClaim);
        }
        sqlx::query("UPDATE raddle_policy_attempts SET uncertain=false WHERE job_id=$1")
            .bind(claim.id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Clears the conservative in-flight marker only after the complete failed
    /// scoped attempt has joined a successful rollback and its cleanup. A stale
    /// owner cannot authorize retry by a successor.
    pub async fn policy_rolled_back(&self, claim: &Claim, now: DateTime<Utc>) -> Result<(), Error> {
        let clock = EffectiveNow::new(now);
        let mut tx = self.pool.begin().await?;
        let now = fence(&mut tx, claim, &clock, Fence::Custody).await?;
        let changed = sqlx::query("UPDATE raddle_policy_attempts SET uncertain=false WHERE job_id=$1 AND EXISTS(SELECT 1 FROM raddle_jobs j WHERE j.id=$1 AND j.lease_until>$2)")
            .bind(claim.id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::StaleClaim);
        }
        tx.commit().await?;
        Ok(())
    }

    /// Optional first-admission JSON for this exact active policy claim.
    /// Omit bytes exceeding a restarted worker's capture budget. Release the
    /// row before observers run; settlement independently rechecks the lease.
    pub async fn unknown_json(
        &self,
        claim: &Claim,
        max_bytes: usize,
        now: DateTime<Utc>,
    ) -> Result<Option<Vec<u8>>, Error> {
        let clock = EffectiveNow::new(now);
        let mut tx = self.pool.begin().await?;
        fence(&mut tx, claim, &clock, Fence::Custody).await?;
        let original = sqlx::query_scalar(
            "SELECT CASE WHEN octet_length(unknown_json) <= $5 THEN unknown_json END
             FROM raddle_jobs WHERE id=$1 AND envelope=$2 AND tenant=$3 AND source=$4",
        )
        .bind(claim.id)
        .bind(&claim.envelope)
        .bind(&claim.tenant)
        .bind(&claim.source)
        .bind(i32::try_from(max_bytes).unwrap_or(i32::MAX))
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::StaleClaim)?;
        tx.rollback().await?;
        Ok(original)
    }

    /// Atomically settles only the live fenced claim after the attempt's SQL
    /// transaction has rolled back. Database failure leaves custody recoverable.
    pub async fn settle_policy(
        &self,
        claim: &Claim,
        settlement: PolicySettlement,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        self.settle_policy_with_fault(claim, settlement, now, None)
            .await
    }

    /// Commit a prepared fault only with an ordinary fenced dead letter.
    /// Reconcile an ambiguous commit before attempting any further action.
    pub async fn settle_policy_with_fault(
        &self,
        claim: &Claim,
        settlement: PolicySettlement,
        now: DateTime<Utc>,
        fault: Option<PolicyFault>,
    ) -> Result<(), Error> {
        if fault.is_some()
            && (claim.grouping_mode.is_some()
                || !matches!(
                    settlement,
                    PolicySettlement::DeadLetter | PolicySettlement::ReplayDenied
                ))
        {
            return Err(Error::Invalid("fault requires ordinary dead letter"));
        }
        let clock = EffectiveNow::new(now);
        let (status, due, code, tail) = match settlement {
            PolicySettlement::QueueAt(due) => ("ready", due, "policy-retry", true),
            PolicySettlement::RateLimited(due) => ("ready", due, "policy-rate-limited", true),
            PolicySettlement::Discard => ("completed", now, "policy-discard", false),
            PolicySettlement::DeadLetter => ("dead", now, "policy-dead-letter", false),
            PolicySettlement::ReplayDenied => ("dead", now, "policy-replay-denied", false),
        };
        let mut tx = self.pool.begin().await?;
        let now = if let PolicySettlement::RateLimited(due) = settlement {
            pause_claim(&mut tx, claim, due, &clock).await?
        } else {
            fence(&mut tx, claim, &clock, Fence::Custody).await?
        };
        let changed = sqlx::query("UPDATE raddle_jobs SET status=$4,available_at=$5,last_error=$6,sequence=CASE WHEN $7 THEN nextval('raddle_jobs_sequence_seq') ELSE sequence END,completed_at=CASE WHEN $4='completed' THEN $8 ELSE NULL END,owner=NULL,lease_until=NULL WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' AND lease_until>$8")
            .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(status).bind(due).bind(code).bind(tail).bind(now)
            .execute(&mut *tx).await?;
        if changed.rows_affected() == 1 {
            // Authorizing recovery and changing custody are one transaction.
            // A lost terminal transition cannot open an unauthorized retry gap.
            if let Some(fault) = fault {
                // Require an actual handling attempt in this claim generation.
                // The policy claim snapshots attempts before handler admission.
                let cleared = sqlx::query(
                    "UPDATE raddle_policy_attempts p SET uncertain=false
                     FROM raddle_jobs j WHERE p.job_id=j.id AND j.id=$1
                       AND j.kind='local' AND j.grouping_domain IS NULL
                       AND j.attempts>$2 AND p.uncertain",
                )
                .bind(claim.id)
                .bind(claim.attempts)
                .execute(&mut *tx)
                .await?;
                if cleared.rows_affected() != 1 {
                    tx.rollback().await?;
                    return Err(Error::StaleClaim);
                }
                fault.commit(tx, claim, now).await
            } else {
                sqlx::query("UPDATE raddle_policy_attempts SET uncertain=false WHERE job_id=$1")
                    .bind(claim.id)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                Ok(())
            }
        } else {
            Err(Error::StaleClaim)
        }
    }

    /// Pauses only the configured endpoint under the active claim's fence.
    /// A failed custody transition may leave the conservative pause in place.
    pub async fn pause_policy(
        &self,
        claim: &Claim,
        paused_until: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let clock = EffectiveNow::new(now);
        let mut tx = self.pool.begin().await?;
        pause_claim(&mut tx, claim, paused_until, &clock).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Explicit tenant-scoped, audited resolution of uncertain execution after
    /// its lease expires. Never revives expired input or resets policy counters.
    /// The caller must establish the asserted safety before authorizing replay.
    /// Advances caller time through pool/job/attempt-row waits and rechecks both
    /// lease and message expiry under lock before changing custody or audit.
    pub async fn recover_policy_uncertain(
        &self,
        tenant: &str,
        id: Uuid,
        _safety: PolicyRecovery,
        actor: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let clock = EffectiveNow::new(now);
        if actor.is_empty() || actor.len() > 128 || reason.is_empty() || reason.len() > 1024 {
            return Err(Error::Invalid("invalid policy recovery audit"));
        }
        let mut tx = self.pool.begin().await?;
        // Use job -> attempt lock order, as attempt/settlement operations do.
        // Predicates sampled before FOR UPDATE cannot establish post-wait TTLs.
        let held = sqlx::query("SELECT j.lease_until,j.expires_at,j.grouping_domain IS NOT NULL AS grouped FROM raddle_jobs j WHERE j.id=$1 AND j.tenant=$2 AND j.status='active' FOR UPDATE")
            .bind(id).bind(tenant).fetch_optional(&mut *tx).await?;
        let Some(held) = held else {
            return Ok(false);
        };
        let uncertain: Option<bool> = sqlx::query_scalar(
            "SELECT uncertain FROM raddle_policy_attempts WHERE job_id=$1 FOR UPDATE",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        // Both actual lock waits and pool admission have completed. No marker,
        // state or audit mutation is permitted until caller time is refreshed.
        let now = authority_time(&mut tx, held.try_get("grouped")?, &clock).await?;
        let lease: Option<DateTime<Utc>> = held.try_get("lease_until")?;
        let expiry: Option<DateTime<Utc>> = held.try_get("expires_at")?;
        if uncertain != Some(true)
            || lease.is_none_or(|until| until > now)
            || expiry.is_some_and(|until| until <= now)
        {
            return Ok(false);
        }
        sqlx::query("UPDATE raddle_policy_attempts SET uncertain=false WHERE job_id=$1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE raddle_jobs SET status='ready',owner=NULL,lease_until=NULL,available_at=$2,last_error='policy-reconciled' WHERE id=$1").bind(id).bind(now).execute(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO raddle_replay_audit(job_id,actor,reason,replayed_at) VALUES($1,$2,$3,$4)",
        )
        .bind(id)
        .bind(actor)
        .bind(reason)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(true)
    }
}
