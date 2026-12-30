use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use crate::dead_letters::{ReplayMode, edited_replay_bytes};
use crate::{
    Claim, DeliveryKind, Error, FailureDisposition, Job, JobStatus, LogicalDeduplicationMode,
    RetryPolicy, Scope,
};

static MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!();
const OUTBOX_KINDS: &[&str] = &[
    DeliveryKind::Remote.as_str(),
    DeliveryKind::SameStoreQueue.as_str(),
];
const CLAIM_SCOPE: &str = "j.kind=ANY($1) AND j.grouping_domain IS NULL
    AND (j.kind<>'remote' OR NOT EXISTS (
        SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=j.id AND p.uncertain))
    AND ($3::text[] IS NULL OR j.destination=ANY($3))
    AND ($5::text IS NULL OR j.tenant=$5) AND ($6::uuid[] IS NULL OR j.id=ANY($6))";
const READY_OR_STALE: &str = "(j.status='ready' OR (j.status='active' AND j.lease_until <= $2))";
pub(crate) const DORMANT_INBOX: &str =
    "j.status='ready' AND j.owner IS NULL AND j.lease_until IS NULL";
pub(crate) const ORDINARY_INBOX_CUSTODY: &str = "j.grouping_domain IS NULL
    AND NOT EXISTS (SELECT 1 FROM raddle_endpoint_policy_pauses p WHERE p.destination=j.destination)
    AND NOT EXISTS (SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=j.id)
    AND NOT EXISTS (SELECT 1 FROM raddle_batch_members m WHERE m.job_id=j.id)";
const TERMINAL: &str = "(j.expires_at <= $4 OR j.attempts >= j.max_attempts)";
const ELIGIBLE: &str = "j.available_at <= $2 AND j.attempts < j.max_attempts
    AND (j.expires_at IS NULL OR j.expires_at > $4)
    AND NOT EXISTS (
        SELECT 1 FROM raddle_jobs previous
        WHERE j.partition_key IS NOT NULL AND previous.tenant=j.tenant
          AND previous.kind=j.kind AND previous.destination=j.destination
          AND previous.partition_key=j.partition_key AND previous.sequence < j.sequence
          AND previous.status NOT IN ('completed','dead','discarded'))";

enum ClaimMode<'a> {
    Ordinary,
    ScopedInbox {
        tenant: &'a str,
        source: &'a str,
    },
    ExactRemote {
        tenant: &'a str,
        source: &'a str,
        message: Uuid,
        bytes: &'a [u8],
        expires: Option<DateTime<Utc>>,
    },
    DormantInbox,
    Receipt {
        tenant: &'a str,
        jobs: &'a [Uuid],
    },
    Recovery {
        cutoff: DateTime<Utc>,
    },
}

/// PostgreSQL-backed inbox/outbox. Clones share SQLx's pool and copy store settings.
#[derive(Clone)]
pub struct Store {
    pub(crate) pool: PgPool,
    pub(crate) logical_deduplication_mode: LogicalDeduplicationMode,
    #[cfg(feature = "store-metrics")]
    pub(crate) metrics: Option<crate::store_metrics::StoreMetrics>,
}

impl Scope<'_> {
    /// Deletes a bounded page of old idempotency records without live jobs.
    /// The deletion shares this transaction and any enforced agent fence.
    pub async fn prune_idempotency(
        &mut self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        prune_idempotency(self.connection(), tenant, before, limit).await
    }
}

async fn prune_idempotency<'connection>(
    executor: impl sqlx::PgExecutor<'connection>,
    tenant: &str,
    before: DateTime<Utc>,
    limit: u32,
) -> Result<u64, Error> {
    if !(1..=1000).contains(&limit) {
        return Err(Error::Invalid("invalid retention batch"));
    }
    let result = sqlx::query("WITH old AS (SELECT tenant,source,key FROM raddle_idempotency i WHERE tenant=$1 AND created_at < $2 AND NOT EXISTS(SELECT 1 FROM raddle_jobs j WHERE j.tenant=i.tenant AND j.message_id=i.message_id AND j.status IN ('ready','active')) ORDER BY created_at LIMIT $3 FOR UPDATE SKIP LOCKED) DELETE FROM raddle_idempotency i USING old WHERE i.tenant=old.tenant AND i.source=old.source AND i.key=old.key")
        .bind(tenant).bind(before).bind(i64::from(limit)).execute(executor).await?;
    Ok(result.rows_affected())
}

impl Store {
    /// Uses an application-provided pool. Does not migrate automatically.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            logical_deduplication_mode: LogicalDeduplicationMode::CompareByHash,
            #[cfg(feature = "store-metrics")]
            metrics: None,
        }
    }
    /// Whether two stores share the exact same SQLx pool. Distinct pools can
    /// point at the same database, but their effective schema may differ.
    pub fn shares_pool(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.pool.connect_options(), &other.pool.connect_options())
    }
    /// Applies checksummed versioned migrations explicitly.
    pub async fn migrate(&self) -> Result<(), Error> {
        Ok(MIGRATIONS.run(&self.pool).await?)
    }
    /// Versioned migrations used by this store, in SQLx order.
    pub fn migration_catalog() -> &'static [sqlx::migrate::Migration] {
        &MIGRATIONS.migrations
    }
    /// Starts a runtime-owned application transaction.
    pub async fn begin(&self) -> Result<Scope<'static>, Error> {
        Ok(Scope::enroll(self.pool.begin().await?).with_store(self))
    }

    /// Deletes a bounded page of expired idempotency records without live jobs.
    /// The caller explicitly chooses the end of the HTTP duplicate-protection window.
    pub async fn prune_idempotency(
        &self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        prune_idempotency(&self.pool, tenant, before, limit).await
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
    /// Retains recurring tombstones while a poller can still repair that firing.
    pub async fn prune_completed(
        &self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid("invalid retention batch"));
        }
        let result = sqlx::query("WITH old AS (SELECT id FROM raddle_jobs j WHERE tenant=$1 AND status='completed' AND completed_at < $2 AND NOT EXISTS(SELECT 1 FROM raddle_replay_audit a WHERE a.job_id=j.id) AND NOT EXISTS(SELECT 1 FROM raddle_discard_audit a WHERE a.job_id=j.id) AND NOT EXISTS(SELECT 1 FROM raddle_recurring r WHERE r.tenant=j.tenant AND cardinality(r.pending_jobs)>0 AND r.pending_jobs @> ARRAY[j.id]) ORDER BY completed_at LIMIT $3 FOR UPDATE SKIP LOCKED) DELETE FROM raddle_jobs j USING old WHERE j.id=old.id")
            .bind(tenant).bind(before).bind(i64::from(limit)).execute(&self.pool).await?;
        Ok(result.rows_affected())
    }

    /// Claims bounded due work, fencing every takeover with a new generation.
    ///
    /// For a partition key, only its earliest unfinished visible job is eligible.
    /// Remote jobs are prioritized by when they became eligible, so a requeued
    /// failure does not jump ahead of older due work in another partition.
    /// Database sequence order is not an ordering guarantee between uncommitted producers.
    /// Leases must be between one millisecond and two hours; timestamp overflow is rejected.
    pub async fn claim(
        &self,
        kind: DeliveryKind,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        self.claim_inner(
            &[kind.as_str()],
            None,
            limit,
            lease,
            now,
            ClaimMode::Ordinary,
        )
        .await
        .map(|(claims, _)| claims)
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
            ClaimMode::Ordinary,
        )
        .await
        .map(|(claims, _)| claims)
    }

    /// Claims one due or abandoned ordinary local delivery for this exact route.
    /// The same scope fences the terminal sweep. Uses the database clock.
    pub async fn claim_scoped_inbox(
        &self,
        tenant: &str,
        source: &str,
        destination: &str,
        lease: Duration,
    ) -> Result<Option<Claim>, Error> {
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid destination alias"))?;
        if [tenant, source]
            .iter()
            .any(|s| s.is_empty() || s.len() > 128 || s.contains('\0'))
        {
            return Err(Error::Invalid("invalid inbox scope"));
        }
        let now = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&self.pool)
            .await?;
        let (mut claims, _) = self
            .claim_inner(
                &[DeliveryKind::Local.as_str()],
                Some(&[destination]),
                1,
                lease,
                now,
                ClaimMode::ScopedInbox { tenant, source },
            )
            .await?;
        Ok(claims.pop())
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
            ClaimMode::Ordinary,
        )
        .await
        .map(|(claims, _)| claims)
    }

    pub(crate) async fn claim_dormant_local(
        &self,
        destination: &str,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        self.claim_inner(
            &[DeliveryKind::Local.as_str()],
            Some(&[destination]),
            limit,
            lease,
            now,
            ClaimMode::DormantInbox,
        )
        .await
        .map(|(claims, _)| claims)
    }

    pub(crate) async fn claim_exact_remote(
        &self,
        source: &str,
        tenant: &str,
        envelope: &raddle::wire::Envelope,
        delivery: &crate::Delivery,
        lease: Duration,
    ) -> Result<Option<Claim>, Error> {
        delivery.validate()?;
        if delivery.kind != DeliveryKind::Remote
            || [source, tenant]
                .iter()
                .any(|v| v.is_empty() || v.len() > 128 || v.contains('\0'))
        {
            return Err(Error::Invalid("invalid remote receipt"));
        }
        let now = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&self.pool)
            .await?;
        if now < delivery.available_at {
            return Ok(None);
        }
        let bytes = envelope.to_vec()?;
        let (mut claims, _) = self
            .claim_inner(
                &[DeliveryKind::Remote.as_str()],
                Some(&[&delivery.destination]),
                1,
                lease,
                now,
                ClaimMode::ExactRemote {
                    tenant,
                    source,
                    message: envelope.id(),
                    bytes: &bytes,
                    expires: delivery.expires_at,
                },
            )
            .await?;
        Ok(claims.pop())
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
            ClaimMode::Receipt { tenant, jobs },
        )
        .await
        .map(|(claims, _)| claims)
    }

    pub(crate) async fn claim_outbox_recovery(
        &self,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
        cutoff: DateTime<Utc>,
    ) -> Result<(Vec<Claim>, u64), Error> {
        self.claim_inner(
            OUTBOX_KINDS,
            None,
            limit,
            lease,
            now,
            ClaimMode::Recovery { cutoff },
        )
        .await
    }

    pub(crate) async fn recovery_remaining(
        connection: &mut sqlx::PgConnection,
        kind: DeliveryKind,
        destinations: Option<&[&str]>,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        // Read eligibility without locks. A skipped row can still have work;
        // examining it here grants no claim or authority to send.
        let single = [kind.as_str()];
        let kinds = if kind == DeliveryKind::Remote {
            OUTBOX_KINDS
        } else {
            single.as_slice()
        };
        Ok(sqlx::query_scalar(&format!(
            "SELECT EXISTS(
                 SELECT 1 FROM raddle_jobs j
                 WHERE {CLAIM_SCOPE} AND {READY_OR_STALE} AND ({TERMINAL} OR ({ELIGIBLE})))",
        ))
        .bind(kinds)
        .bind(cutoff)
        .bind(destinations)
        .bind(now)
        .bind(Option::<&str>::None)
        .bind(Option::<&[Uuid]>::None)
        .fetch_one(connection)
        .await?)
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
            OUTBOX_KINDS,
            destinations.as_ref().map(|names| names.as_slice()),
            limit,
            lease,
            now,
            ClaimMode::Ordinary,
        )
        .await
        .map(|(claims, _)| claims)
    }

    async fn claim_inner(
        &self,
        kinds: &[&str],
        destinations: Option<&[&str]>,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
        mode: ClaimMode<'_>,
    ) -> Result<(Vec<Claim>, u64), Error> {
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
        let dormant = matches!(mode, ClaimMode::DormantInbox);
        let exact = match mode {
            ClaimMode::ExactRemote {
                source,
                message,
                bytes,
                expires,
                ..
            } => Some((source, message, bytes, expires)),
            _ => None,
        };
        let scoped_source = match mode {
            ClaimMode::ScopedInbox { source, .. } => Some(source),
            _ => None,
        };
        let (cutoff, terminal_limit, tenant, jobs) = match mode {
            ClaimMode::ScopedInbox { tenant, .. } | ClaimMode::ExactRemote { tenant, .. } => {
                (now, Some(1), Some(tenant), None)
            }
            ClaimMode::Ordinary | ClaimMode::DormantInbox => (now, None, None, None),
            ClaimMode::Receipt { tenant, jobs } => (now, None, Some(tenant), Some(jobs)),
            ClaimMode::Recovery { cutoff } => (cutoff, Some(i64::from(limit)), None, None),
        };
        let mut transaction = self.pool.begin().await?;
        if dormant || terminal_limit.is_some() {
            sqlx::query("SET LOCAL statement_timeout='2s'")
                .execute(&mut *transaction)
                .await?;
        }
        // Dormant plans dispatch only; they never sweep expired or stale custody.
        let expired = if dormant {
            0
        } else {
            let filter = if scoped_source.is_some() {
                format!(" AND j.source=$8 AND {ORDINARY_INBOX_CUSTODY}")
            } else if exact.is_some() {
                " AND j.source=$8 AND j.message_id=$9 AND j.envelope=$10 AND j.expires_at IS NOT DISTINCT FROM $11".into()
            } else {
                String::new()
            };
            let sql = format!(
            "WITH expired AS (
                SELECT j.id FROM raddle_jobs j
                WHERE {CLAIM_SCOPE} AND {READY_OR_STALE} AND {TERMINAL}{filter}
                LIMIT $7 FOR UPDATE OF j SKIP LOCKED
             )
             UPDATE raddle_jobs j SET status='dead',
                last_error=CASE WHEN j.expires_at <= $4 THEN 'expired' ELSE 'attempts-exhausted' END,
                owner=NULL,lease_until=NULL FROM expired e WHERE j.id=e.id",
        );
            let query = sqlx::query(&sql)
                .bind(kinds)
                .bind(cutoff)
                .bind(destinations)
                .bind(now)
                .bind(tenant)
                .bind(jobs)
                // Existing claim entry points keep their expiry sweep. A pass bounds
                // terminalization separately from its batch of sends.
                .bind(terminal_limit);
            let query = if let Some(source) = scoped_source {
                query.bind(source)
            } else if let Some((source, message, bytes, expires)) = exact {
                query.bind(source).bind(message).bind(bytes).bind(expires)
            } else {
                query
            };
            query.execute(&mut *transaction).await?.rows_affected()
        };
        let order = if kinds.contains(&DeliveryKind::Remote.as_str()) && jobs.is_none() {
            // A failed send becomes eligible at its retry time; an abandoned
            // active claim becomes eligible when its last lease actually ends.
            "GREATEST(j.available_at,j.lease_until),j.sequence"
        } else {
            "j.sequence"
        };
        let (ownership, custody) = if dormant {
            (DORMANT_INBOX, ORDINARY_INBOX_CUSTODY)
        } else {
            (READY_OR_STALE, "TRUE")
        };
        let filter = if scoped_source.is_some() {
            format!(" AND j.source=$10 AND {ORDINARY_INBOX_CUSTODY}")
        } else if exact.is_some() {
            " AND j.source=$10 AND j.message_id=$11 AND j.envelope=$12 AND j.expires_at IS NOT DISTINCT FROM $13".into()
        } else {
            String::new()
        };
        let sql = format!("WITH candidates AS (
                SELECT j.id FROM raddle_jobs j
                 WHERE {CLAIM_SCOPE} AND {ownership} AND {custody} AND {ELIGIBLE}{filter}
                ORDER BY {order} LIMIT $7 FOR UPDATE OF j SKIP LOCKED
            )
            UPDATE raddle_jobs j
            SET status='active', owner=$8, lease_until=$9, generation=generation+1, attempts=attempts+1
            FROM candidates c WHERE j.id=c.id
            RETURNING j.id,j.owner,j.generation,j.envelope,j.source,j.tenant,j.destination,j.kind,
                      j.attempts,j.max_attempts,j.kafka_topic,j.kafka_partition,j.kafka_offset");
        let query = sqlx::query(&sql)
            .bind(kinds)
            .bind(cutoff)
            .bind(destinations)
            .bind(now)
            .bind(tenant)
            .bind(jobs)
            .bind(i64::from(limit))
            .bind(Uuid::new_v4())
            .bind(until);
        let query = if let Some(source) = scoped_source {
            query.bind(source)
        } else if let Some((source, message, bytes, expires)) = exact {
            query.bind(source).bind(message).bind(bytes).bind(expires)
        } else {
            query
        };
        let rows = query.fetch_all(&mut *transaction).await?;
        let claims = rows
            .iter()
            .map(|row| {
                let mut claim = Claim::from_row(row, None, None)?;
                let kind: &str = row.try_get("kind")?;
                claim.same_store_queue = kind == DeliveryKind::SameStoreQueue.as_str();
                claim.ordinary_inbox = kind == DeliveryKind::Local.as_str();
                Ok(claim)
            })
            .collect::<Result<Vec<_>, Error>>()?;
        transaction.commit().await?;
        Ok((claims, expired))
    }

    /// Locks and verifies a claim before the application touches business data.
    /// A database row lock fences recovery while the execution transaction lives.
    pub async fn execution(
        &self,
        claim: &Claim,
        now: DateTime<Utc>,
    ) -> Result<Scope<'static>, Error> {
        self.execution_in(self.pool.begin().await?, claim, now)
            .await
    }

    pub(crate) async fn execution_in(
        &self,
        mut transaction: Transaction<'static, Postgres>,
        claim: &Claim,
        now: DateTime<Utc>,
    ) -> Result<Scope<'static>, Error> {
        if claim.grouping_mode == Some(crate::grouping::Mode::Policy) {
            return Err(Error::Invalid(
                "grouped policy job requires policy execution",
            ));
        }
        if let Some(slot) = &claim.slot {
            slot.fence_transaction(&mut transaction).await?;
        }
        let held = if claim.grouping_mode.is_some() {
            let row = sqlx::query(
                "SELECT lease_until,expires_at FROM raddle_jobs \
                 WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' \
                 FOR NO KEY UPDATE",
            )
            .bind(claim.id)
            .bind(claim.owner)
            .bind(claim.generation)
            .fetch_optional(&mut *transaction)
            .await?;
            let Some(row) = row else {
                return Err(Error::StaleClaim);
            };
            let Some(until) = row.try_get::<Option<DateTime<Utc>>, _>("lease_until")? else {
                return Err(Error::StaleClaim);
            };
            let expiry: Option<DateTime<Utc>> = row.try_get("expires_at")?;
            // Take the database clock sample after obtaining the row lock: a
            // previous executor or operator wait can consume the lease.
            let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut *transaction)
                .await?;
            until > now && expiry.is_none_or(|expiry| expiry > now)
        } else {
            sqlx::query_scalar::<_, bool>("SELECT true FROM raddle_jobs WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' AND lease_until > $4 FOR UPDATE")
                .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(now).fetch_optional(&mut *transaction).await?.is_some()
        };
        if !held {
            return Err(Error::StaleClaim);
        }
        let scope = Scope::enroll(transaction).with_claim(claim.clone());
        #[cfg(feature = "store-metrics")]
        let scope = scope.with_store_metrics(self.metrics.clone());
        Ok(if claim.grouping_mode.is_some() {
            scope.with_grouped_pool(self.pool.clone(), true)
        } else {
            scope.with_store(self)
        })
    }

    /// Conditionally marks a confirmed outgoing delivery complete.
    pub async fn complete(&self, claim: &Claim, now: DateTime<Utc>) -> Result<(), Error> {
        Self::complete_on(&self.pool, claim, now).await?;
        #[cfg(feature = "store-metrics")]
        if let Some(metrics) = &self.metrics {
            metrics.record_settlement("completed");
        }
        Ok(())
    }

    async fn complete_on<'e>(
        executor: impl sqlx::Executor<'e, Database = Postgres>,
        claim: &Claim,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        if claim.grouping_mode.is_some() {
            return Err(Error::Invalid("grouped job requires scoped completion"));
        }
        let changed = sqlx::query("UPDATE raddle_jobs SET status='completed',completed_at=$4,owner=NULL,lease_until=NULL,last_error=NULL WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' AND lease_until > $4")
            .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(now).execute(executor).await?;
        if changed.rows_affected() == 1 {
            Ok(())
        } else {
            Err(Error::StaleClaim)
        }
    }

    // No transaction spans broker I/O. Waiting for this exact generation can
    // consume the execution lease. Sample the claim's clock only after locking.
    pub(crate) async fn settle_publication(
        &self,
        claim: &Claim,
        failure: Option<(FailureDisposition, &'static str)>,
        policy: RetryPolicy,
        database_clock: bool,
    ) -> Result<JobStatus, Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "SELECT id FROM raddle_jobs WHERE id=$1 AND owner=$2
            AND generation=$3 AND status='active' FOR UPDATE",
        )
        .bind(claim.id)
        .bind(claim.owner)
        .bind(claim.generation)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::StaleClaim)?;
        let now = if database_clock {
            sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut *tx)
                .await?
        } else {
            Utc::now()
        };
        let status = if let Some((disposition, code)) = failure {
            Self::fail_on(&mut *tx, claim, disposition, policy, code, now).await?;
            if claim.terminal(disposition) {
                JobStatus::Dead
            } else {
                JobStatus::Ready
            }
        } else {
            Self::complete_on(&mut *tx, claim, now).await?;
            JobStatus::Completed
        };
        tx.commit().await?;
        #[cfg(feature = "store-metrics")]
        if let Some((disposition, _)) = failure {
            self.record_failure_settlement(claim, disposition);
        } else if let Some(metrics) = &self.metrics {
            metrics.record_settlement("completed");
        }
        Ok(status)
    }

    /// Returns an interrupted outbox claim without recording a send outcome.
    /// Only the current, unexpired owner can undo its own claim increment.
    pub(crate) async fn release_interrupted_send(&self, claim: &Claim) -> Result<(), Error> {
        self.release_unsent(claim, None).await
    }

    pub(crate) async fn release_unsent(
        &self,
        claim: &Claim,
        not_before: Option<DateTime<Utc>>,
    ) -> Result<(), Error> {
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
             UPDATE raddle_jobs j SET status='ready',attempts=j.attempts-1,
                available_at=GREATEST(j.available_at,$5),owner=NULL,lease_until=NULL
             FROM owned WHERE j.id=owned.id AND owned.lease_until > clock_timestamp()",
        )
        .bind(claim.id)
        .bind(claim.owner)
        .bind(claim.generation)
        .bind(kind.as_str())
        .bind(not_before)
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
        let now = if claim.grouping_mode.is_some() {
            sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&self.pool)
                .await?
        } else {
            now
        };
        Self::fail_on(&self.pool, claim, disposition, policy, code, now).await?;
        #[cfg(feature = "store-metrics")]
        self.record_failure_settlement(claim, disposition);
        Ok(())
    }

    #[cfg(feature = "store-metrics")]
    pub(crate) fn record_failure_settlement(&self, claim: &Claim, disposition: FailureDisposition) {
        if let Some(metrics) = &self.metrics {
            metrics.record_settlement(if claim.terminal(disposition) {
                "dead_lettered"
            } else {
                "retry_scheduled"
            });
        }
    }

    pub(crate) async fn settle_faulting_claim(
        &self,
        claim: &Claim,
        disposition: FailureDisposition,
        policy: RetryPolicy,
        code: &'static str,
    ) -> Result<DateTime<Utc>, Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM raddle_jobs
             WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' FOR UPDATE",
        )
        .bind(claim.id)
        .bind(claim.owner)
        .bind(claim.generation)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::StaleClaim)?;
        // Waiting for the row can consume the lease. Settle against the database
        // clock only after taking the lock, then commit before staging any fault.
        let now = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await?;
        Self::fail_on(&mut *tx, claim, disposition, policy, code, now).await?;
        tx.commit().await?;
        #[cfg(feature = "store-metrics")]
        self.record_failure_settlement(claim, disposition);
        Ok(now)
    }

    pub(crate) async fn fail_on<'e>(
        executor: impl sqlx::Executor<'e, Database = Postgres>,
        claim: &Claim,
        disposition: FailureDisposition,
        policy: RetryPolicy,
        code: &'static str,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        if claim.grouping_mode == Some(crate::grouping::Mode::Policy) {
            return Err(Error::Invalid(
                "grouped policy job requires policy settlement",
            ));
        }
        let terminal = claim.terminal(disposition);
        let due = if terminal {
            now
        } else {
            now.checked_add_signed(
                chrono::Duration::from_std(policy.delay(claim))
                    .map_err(|_| Error::Invalid("invalid retry duration"))?,
            )
            .ok_or(Error::Invalid("retry timestamp overflow"))?
        };
        let changed: i64 = sqlx::query_scalar(
            "WITH failed AS (
                UPDATE raddle_jobs SET status=$4,available_at=$5,owner=NULL,lease_until=NULL,last_error=$6
                WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' AND lease_until > $7 RETURNING id
             ), rolled_back AS (
                UPDATE raddle_policy_attempts SET uncertain=false
                FROM failed WHERE $8 AND job_id=failed.id
             ) SELECT count(*) FROM failed",
        )
            .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(if terminal { "dead" } else { "ready" }).bind(due).bind(code).bind(now).bind(claim.grouping_mode.is_some()).fetch_one(executor).await?;
        if changed == 1 {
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
        self.replay_inner(tenant, id, actor, reason, now, ReplayMode::Original(None))
            .await
    }

    pub(crate) async fn replay_inner(
        &self,
        tenant: &str,
        id: Uuid,
        actor: &str,
        reason: &str,
        now: DateTime<Utc>,
        mode: ReplayMode,
    ) -> Result<bool, Error> {
        if actor.is_empty() || actor.len() > 128 || reason.is_empty() || reason.len() > 1024 {
            return Err(Error::Invalid("invalid replay audit"));
        }
        let statement_timeout = match &mode {
            ReplayMode::Original(timeout) => *timeout,
            ReplayMode::Edited(_) => Some(Duration::from_secs(2)),
        };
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
        let capacity = lock_replay_quota(&mut transaction, tenant).await?;
        // Never wait on a running execution while holding the admission lock.
        let edited = match mode {
            ReplayMode::Original(_) => {
                let candidate: Option<Uuid> = sqlx::query_scalar("SELECT id FROM raddle_jobs WHERE tenant=$1 AND id=$2 AND status='dead' AND archived_at IS NULL AND (expires_at IS NULL OR expires_at>$3) FOR UPDATE SKIP LOCKED")
                    .bind(tenant).bind(id).bind(now).fetch_optional(&mut *transaction).await?;
                if candidate.is_none() {
                    return Ok(false);
                }
                None
            }
            ReplayMode::Edited(payload) => {
                let candidate: Option<(Uuid, Vec<u8>)> = sqlx::query_as(
                    "SELECT message_id,envelope FROM raddle_jobs \
                     WHERE tenant=$1 AND id=$2 AND kind='local' AND grouping_domain IS NULL \
                       AND status='dead' AND archived_at IS NULL AND (expires_at IS NULL OR expires_at>$3) \
                     FOR UPDATE SKIP LOCKED",
                )
                .bind(tenant)
                .bind(id)
                .bind(now)
                .fetch_optional(&mut *transaction)
                .await?;
                let Some((message_id, envelope)) = candidate else {
                    return Ok(false);
                };
                Some(edited_replay_bytes(&envelope, message_id, payload)?)
            }
        };
        let pending = pending_count(&mut transaction, tenant).await?;
        if pending >= i64::from(capacity) {
            return Err(Error::Capacity);
        }
        if let Some(edited) = edited {
            sqlx::query("UPDATE raddle_jobs SET admitted_envelope=COALESCE(admitted_envelope,envelope),envelope=$3 WHERE tenant=$1 AND id=$2")
                .bind(tenant).bind(id).bind(edited).execute(&mut *transaction).await?;
        }
        if !replay_locked(&mut transaction, tenant, id, actor, reason, now).await? {
            return Ok(false);
        }
        transaction.commit().await?;
        Ok(true)
    }
}

pub(crate) async fn lock_replay_quota(
    transaction: &mut PgConnection,
    tenant: &str,
) -> Result<i32, Error> {
    sqlx::query("INSERT INTO raddle_quotas(tenant) VALUES($1) ON CONFLICT DO NOTHING")
        .bind(tenant)
        .execute(&mut *transaction)
        .await?;
    // Use the same tuple-version fence as staging, including older Repeatable Read snapshots.
    Ok(sqlx::query_scalar(
        "UPDATE raddle_quotas SET max_pending=max_pending WHERE tenant=$1 RETURNING max_pending",
    )
    .bind(tenant)
    .fetch_one(transaction)
    .await?)
}

pub(crate) async fn pending_count(
    transaction: &mut PgConnection,
    tenant: &str,
) -> Result<i64, Error> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND status IN ('ready','active')",
    )
    .bind(tenant)
    .fetch_one(transaction)
    .await?)
}

pub(crate) async fn replay_locked(
    transaction: &mut PgConnection,
    tenant: &str,
    id: Uuid,
    actor: &str,
    reason: &str,
    now: DateTime<Utc>,
) -> Result<bool, Error> {
    let result = sqlx::query("UPDATE raddle_jobs SET status='ready',available_at=$3,attempts=0,last_error=NULL WHERE tenant=$1 AND id=$2 AND status='dead' AND archived_at IS NULL AND (expires_at IS NULL OR expires_at > $3)")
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
    .execute(transaction)
    .await?;
    Ok(true)
}
