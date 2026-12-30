use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{QueryBuilder, Row, Sqlite, SqlitePool};
use uuid::Uuid;

use crate::clock::Clock;
use crate::dead_letters::Diagnostic;
use crate::events::{self, Boundary, BoundaryExistence, EventError, EventPage, EventStream};
use crate::execution::Execution;
use crate::{
    Claim, DeliveryKind, Error, FailureDisposition, Job, LogicalDeduplicationMode, Saga, SagaState,
    Scope, saga,
};

mod clear;
mod scheduled;
mod state;
pub use clear::ClearedCustody;
pub use scheduled::{
    Schedule, ScheduleChange, ScheduleChangeResult, ScheduleFilter, ScheduledCursor, ScheduledJob,
    ScheduledPage, ScheduledSelector,
};
pub use state::{CustodyCounts, DeliveryStatus};

static MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!();

enum RetentionCutoff {
    Before(i64),
    AgeMillis(i64),
}

enum ClaimMode<'a> {
    Ordinary(Option<&'a crate::grouping::Grouping>),
    Pass(&'a crate::outbox_pass::Lease),
}

/// Single-node SQLite store. `open` uses WAL, full synchronization and one connection.
#[derive(Clone)]
pub struct Store {
    pub(super) pool: SqlitePool,
    logical_deduplication_mode: LogicalDeduplicationMode,
}
impl Store {
    /// Opens an embedded database without silently running schema migrations.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::open_file(path.as_ref(), true).await
    }

    pub(crate) async fn open_file(path: &Path, create: bool) -> Result<Self, Error> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(create)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(Duration::from_secs(5));
        Ok(Self::new(
            SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(options)
                .await?,
        ))
    }
    /// Uses an application-owned pool whose durability options it controls.
    /// Workers reserve each execution connection's SQLite progress-handler slot.
    pub fn new(pool: SqlitePool) -> Self {
        Self {
            pool,
            logical_deduplication_mode: LogicalDeduplicationMode::default(),
        }
    }
    /// Applies versioned checksummed migrations explicitly.
    pub async fn migrate(&self) -> Result<(), Error> {
        Ok(MIGRATIONS.run(&self.pool).await?)
    }
    /// Versioned migrations used by this store, in SQLx order.
    pub fn migration_catalog() -> &'static [sqlx::migrate::Migration] {
        &MIGRATIONS.migrations
    }
    /// Explicitly provisions and enables replayable response claims on this
    /// database. Normal opens and messaging migrations leave them unprovisioned.
    pub async fn enable_response_claims(&self) -> Result<crate::ResponseClaims, Error> {
        crate::ResponseClaims::enable(&self.pool).await
    }
    /// Reads open saga state for an application-authorized tenant without
    /// creating state or starting a write transaction.
    pub async fn load_saga<S: SagaState>(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<Saga<S>>, Error> {
        saga::load(&self.pool, tenant, id, false).await
    }
    /// Loads a bounded, revision-ordered page from a committed read snapshot.
    /// `after_revision` is exclusive; `limit` is 1 through 256. `None` means
    /// the stream does not exist in the application-authorized tenant.
    pub async fn load_events(
        &self,
        stream: &EventStream,
        after_revision: u64,
        limit: u32,
    ) -> Result<Option<EventPage>, EventError> {
        let mut transaction = self.pool.begin().await?;
        let page = events::load_page(&mut transaction, stream, after_revision, limit).await?;
        transaction.commit().await?;
        Ok(page)
    }
    /// Reads a committed cross-stream boundary for the trusted tenant.
    /// Append against the returned snapshot in a later write scope.
    pub async fn load_boundary(
        &self,
        tenant: &str,
        tags: &[&str],
        existence: BoundaryExistence,
        limit: u32,
    ) -> Result<Boundary, EventError> {
        let mut transaction = self.pool.begin().await?;
        let boundary =
            events::load_boundary(&mut transaction, tenant, tags, existence, limit).await?;
        transaction.commit().await?;
        Ok(boundary)
    }

    /// Selects logical comparison for this store handle and its workers.
    /// Configure the same mode on every worker for the file. Changing mode
    /// selects a separate claim table; old claims are retained, not consulted.
    /// Call [`Self::enable_logical_deduplication`] to provision the selected mode.
    pub fn with_logical_deduplication_mode(mut self, mode: LogicalDeduplicationMode) -> Self {
        self.logical_deduplication_mode = mode;
        self
    }
    pub(crate) fn logical_deduplication_mode(&self) -> LogicalDeduplicationMode {
        self.logical_deduplication_mode
    }
    /// Provisions only the selected logical comparison table (SHA-256 by default).
    /// Normal opens and messaging migrations do not create logical tables.
    pub async fn enable_logical_deduplication(&self) -> Result<(), Error> {
        self.logical_deduplication_mode.enable(&self.pool).await
    }
    /// Removes expired logical claims from the selected table (expiry at or
    /// before `now`) in committed batches of 1–1000 rows. No background reaper.
    pub async fn delete_expired_logical_claims(
        &self,
        now: DateTime<Utc>,
        batch_size: u32,
    ) -> Result<u64, Error> {
        self.logical_deduplication_mode
            .delete_expired(&self.pool, now, batch_size)
            .await
    }
    /// Starts an immediate write transaction, preventing deferred upgrade races.
    pub async fn begin(&self) -> Result<Scope<'static>, Error> {
        Ok(Scope::enroll(
            self.pool.begin_with("BEGIN IMMEDIATE").await?,
        ))
    }
    /// Closes the pool and waits for its checked-out connection to return.
    pub async fn close(&self) {
        self.pool.close().await;
    }
    /// Sets a finite pending-job budget for a tenant.
    pub async fn set_capacity(&self, tenant: &str, maximum: u32) -> Result<(), Error> {
        if tenant.is_empty() || tenant.len() > 128 || !(1..=10_000_000).contains(&maximum) {
            return Err(Error::Invalid("invalid capacity"));
        }
        sqlx::query("INSERT INTO raddle_quotas(tenant,max_pending) VALUES(?,?) ON CONFLICT(tenant) DO UPDATE SET max_pending=excluded.max_pending").bind(tenant).bind(i64::from(maximum)).execute(&self.pool).await?;
        Ok(())
    }
    /// Claims due work atomically, including lease takeover and attempt exhaustion.
    /// Leases must be between one millisecond and two hours to survive storage precision.
    pub async fn claim(
        &self,
        kind: DeliveryKind,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        self.claim_inner(kind, None, limit, lease, now, ClaimMode::Ordinary(None))
            .await
            .map(|r| r.0)
    }

    /// Claims one configured destination, including its expiry/exhaustion sweep.
    /// Other destinations' custody and attempts remain untouched.
    pub async fn claim_for(
        &self,
        kind: DeliveryKind,
        destination: &str,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid destination"))?;
        self.claim_inner(
            kind,
            Some(&[destination]),
            limit,
            lease,
            now,
            ClaimMode::Ordinary(None),
        )
        .await
        .map(|r| r.0)
    }

    /// Claims one ordinary local delivery only after its file-wide slot is free.
    /// A busy slot does not increment attempts, generation or lease.
    pub async fn claim_grouped_for(
        &self,
        destination: &str,
        grouping: &crate::grouping::Grouping,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<Claim>, Error> {
        Ok(self
            .claim_registered(&[destination], Some(grouping), lease, now)
            .await?
            .pop())
    }

    pub(crate) async fn claim_registered(
        &self,
        destinations: &[&str],
        grouping: Option<&crate::grouping::Grouping>,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Vec<Claim>, Error> {
        self.claim_inner(
            DeliveryKind::Local,
            Some(destinations),
            1,
            lease,
            now,
            ClaimMode::Ordinary(grouping),
        )
        .await
        .map(|r| r.0)
    }

    pub(crate) async fn claim_pass(
        &self,
        destination: &str,
        lease: Duration,
        pass: &crate::outbox_pass::Lease,
    ) -> Result<(Vec<Claim>, u64), Error> {
        self.claim_inner(
            DeliveryKind::Remote,
            Some(&[destination]),
            1,
            lease,
            Utc::now(),
            ClaimMode::Pass(pass),
        )
        .await
    }

    async fn claim_inner(
        &self,
        kind: DeliveryKind,
        destinations: Option<&[&str]>,
        limit: u32,
        lease: Duration,
        now: DateTime<Utc>,
        mode: ClaimMode<'_>,
    ) -> Result<(Vec<Claim>, u64), Error> {
        let clock = Clock::new(now);
        if !(1..=256).contains(&limit)
            || !(Duration::from_millis(1)..=Duration::from_secs(7200)).contains(&lease)
        {
            return Err(Error::Invalid("invalid claim limits"));
        }
        if destinations.is_some_and(<[&str]>::is_empty) {
            return Ok((Vec::new(), 0));
        }
        let begin = self.pool.begin_with("BEGIN IMMEDIATE");
        let (mut transaction, grouping, pass) = match mode {
            ClaimMode::Ordinary(grouping) => (begin.await?, grouping, None),
            ClaimMode::Pass(pass) => {
                let Ok(tx) = tokio::time::timeout_at(pass.deadline, begin).await else {
                    return Ok((Vec::new(), 0));
                };
                let mut tx = tx?;
                pass.renew(&mut tx).await?;
                (tx, None, Some(pass))
            }
        };
        if let Some(grouping) = grouping {
            for destination in destinations.into_iter().flatten() {
                grouping.enroll(&mut transaction, destination).await?;
            }
        }
        let now = clock.now()?;
        let until = now
            .checked_add(lease.as_millis() as i64)
            .ok_or(Error::Invalid("lease overflow"))?;
        let mut expired = QueryBuilder::<Sqlite>::new(
            "UPDATE raddle_jobs SET status='dead',last_error='expired-or-exhausted',lease_until=NULL,failed_at=",
        );
        expired.push_bind(now);
        if pass.is_some() {
            expired.push(" WHERE sequence IN (SELECT sequence FROM raddle_jobs");
        }
        expired.push(" WHERE kind=").push_bind(kind.as_str());
        restrict_destinations(&mut expired, "destination", destinations);
        expired
            .push(" AND grouping_domain IS ")
            .push_bind(grouping.map(|value| value.domain()));
        let cutoff = pass.map_or(now, |p| p.cutoff);
        if let Some(pass) = pass {
            expired
                .push(" AND sequence<=")
                .push_bind(pass.last)
                .push(" AND available_at<=")
                .push_bind(cutoff);
        }
        expired.push(" AND (expires_at<=").push_bind(now)
            .push(" OR attempts>=max_attempts) AND (status='ready' OR (status='active' AND lease_until<=")
            .push_bind(cutoff).push("))");
        if pass.is_some() {
            expired.push(" ORDER BY sequence LIMIT 1)");
        }
        let terminal = expired
            .build()
            .execute(&mut *transaction)
            .await?
            .rows_affected();
        let mut selection = QueryBuilder::<Sqlite>::new(
            "UPDATE raddle_jobs SET status='active',generation=generation+1,attempts=attempts+1,lease_until=",
        );
        selection
            .push_bind(until)
            .push(" WHERE id IN (SELECT j.id FROM raddle_jobs j WHERE j.kind=")
            .push_bind(kind.as_str());
        restrict_destinations(&mut selection, "j.destination", destinations);
        selection
            .push(" AND j.grouping_domain IS ")
            .push_bind(grouping.map(|value| value.domain()));
        if grouping.is_some() {
            // BEGIN IMMEDIATE covers both the slot check and the claim mutation.
            // The active generation's lease represents the slot across all connections.
            selection.push(" AND (j.grouping_slot IS NULL OR NOT EXISTS(SELECT 1 FROM raddle_jobs held \
                WHERE held.grouping_domain=j.grouping_domain AND held.grouping_slot=j.grouping_slot \
                AND held.status='active' AND held.lease_until>").push_bind(now).push("))");
        }
        if let Some(pass) = pass {
            selection
                .push(" AND j.sequence<=")
                .push_bind(pass.last)
                .push(" AND j.attempts<j.max_attempts AND (j.expires_at IS NULL OR j.expires_at>")
                .push_bind(now)
                .push(")");
        }
        selection.push(" AND j.available_at<=").push_bind(cutoff)
            .push(" AND (j.status='ready' OR (j.status='active' AND j.lease_until<=")
            .push_bind(cutoff)
            .push(")) AND NOT EXISTS(SELECT 1 FROM raddle_jobs previous WHERE j.partition_key IS NOT NULL AND previous.tenant=j.tenant AND previous.kind=j.kind AND previous.destination=j.destination AND previous.partition_key=j.partition_key AND previous.sequence<j.sequence AND previous.status NOT IN ('completed','dead')) ORDER BY j.sequence LIMIT ")
            .push_bind(i64::from(limit))
            .push(") RETURNING id,generation,envelope,destination,tenant,attempts,max_attempts, \
                 (scheduled_contract IS NOT NULL AND generation=1) AS promoted_schedule");
        let rows = selection.build().fetch_all(&mut *transaction).await?;
        let claims = rows
            .into_iter()
            .map(|row| {
                Ok(Claim {
                    id: row.try_get("id")?,
                    generation: row.try_get("generation")?,
                    bytes: row.try_get("envelope")?,
                    destination: row.try_get("destination")?,
                    tenant: row.try_get("tenant")?,
                    attempts: row.try_get("attempts")?,
                    max_attempts: row.try_get("max_attempts")?,
                    promoted_schedule: row.try_get("promoted_schedule")?,
                })
            })
            .collect::<Result<Vec<_>, sqlx::Error>>()?;
        if let Some(pass) = pass {
            pass.renew(&mut transaction).await?;
            // Do not race cancellation against COMMIT. Once admitted, the
            // worker owns this one job through its normal settlement bound.
            if tokio::time::Instant::now() >= pass.deadline {
                transaction.rollback().await?;
                return Ok((Vec::new(), 0));
            }
        }
        transaction.commit().await?;
        Ok((claims, terminal))
    }
    /// Begins the write transaction that fences a local execution's generation.
    pub async fn execution(
        &self,
        claim: &Claim,
        now: DateTime<Utc>,
    ) -> Result<Scope<'static>, Error> {
        let clock = Clock::new(now);
        let scope = self.begin().await?;
        Self::fence_execution(scope, claim, clock.now()?).await
    }

    pub(crate) async fn worker_execution(
        &self,
        claim: &Claim,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Scope<'static>, Error> {
        let clock = Clock::new(now);
        let execution = Execution::begin(&self.pool).await?;
        let mut scope =
            Self::fence_execution(Scope::execution(execution), claim, clock.now()?).await?;
        scope.start_deadline(timeout).await?;
        Ok(scope)
    }

    async fn fence_execution(
        mut scope: Scope<'static>,
        claim: &Claim,
        now: i64,
    ) -> Result<Scope<'static>, Error> {
        let expired: Option<bool> = sqlx::query_scalar(
            "SELECT kind='local' AND grouping_domain IS NOT NULL AND COALESCE(expires_at<=?,0) \
             FROM raddle_jobs WHERE id=? AND generation=? AND status='active' AND lease_until>?",
        )
        .bind(now)
        .bind(&claim.id)
        .bind(claim.generation)
        .bind(now)
        .fetch_optional(scope.connection())
        .await?;
        match expired {
            None => Err(Error::StaleClaim),
            Some(false) => Ok(scope.with_claim(claim.clone())),
            Some(true) => {
                sqlx::query(
                    "UPDATE raddle_jobs SET status='dead',last_error='expired-or-exhausted', \
                             lease_until=NULL,failed_at=? WHERE id=? AND generation=?",
                )
                .bind(now)
                .bind(&claim.id)
                .bind(claim.generation)
                .execute(scope.connection())
                .await?;
                // No claim is attached yet: commit only the expiry disposition.
                scope
                    .commit(
                        DateTime::from_timestamp_millis(now)
                            .ok_or(Error::Invalid("invalid execution clock"))?,
                    )
                    .await?;
                Err(Error::StaleClaim)
            }
        }
    }
    /// Completes an acknowledged outgoing delivery only while its generation is owned.
    pub async fn complete(&self, claim: &Claim, now: DateTime<Utc>) -> Result<(), Error> {
        let clock = Clock::new(now);
        let mut transaction = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let now = clock.now()?;
        let result=sqlx::query("UPDATE raddle_jobs SET status='completed',completed_at=?,lease_until=NULL WHERE id=? AND generation=? AND status='active' AND lease_until>?").bind(now).bind(&claim.id).bind(claim.generation).bind(now).execute(&mut *transaction).await?;
        if result.rows_affected() == 1 {
            transaction.commit().await?;
            Ok(())
        } else {
            transaction.rollback().await?;
            Err(Error::StaleClaim)
        }
    }
    /// Retries with bounded backoff or dead-letters a permanent failure.
    pub async fn fail(
        &self,
        claim: &Claim,
        disposition: FailureDisposition,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        self.fail_inner(claim, disposition, now, None).await
    }

    /// Settles a failed claim like [`Self::fail`], attaching explicitly
    /// supplied redacted text and a native fingerprint to a terminal episode.
    /// Transient retries do not retain the diagnostic.
    pub async fn fail_with_diagnostic(
        &self,
        claim: &Claim,
        disposition: FailureDisposition,
        diagnostic: &Diagnostic<'_>,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        if diagnostic
            .message
            .is_some_and(|message| message.len() > 1024 || message.contains('\0'))
        {
            return Err(Error::Invalid("invalid failure diagnostic"));
        }
        self.fail_inner(claim, disposition, now, Some(diagnostic))
            .await
    }

    async fn fail_inner(
        &self,
        claim: &Claim,
        disposition: FailureDisposition,
        now: DateTime<Utc>,
        diagnostic: Option<&Diagnostic<'_>>,
    ) -> Result<(), Error> {
        let clock = Clock::new(now);
        let mut transaction = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let now = clock.now()?;
        let terminal =
            disposition == FailureDisposition::Reject || claim.attempts >= claim.max_attempts;
        let delay = match disposition {
            FailureDisposition::RetryAfter(millis) if !terminal => i64::from(millis.get()),
            _ => 1000i64
                .saturating_mul(1 << claim.attempts.saturating_sub(1).min(18))
                .min(300000),
        };
        let due = now
            .checked_add(delay)
            .ok_or(Error::Invalid("retry overflow"))?;
        let diagnostic = diagnostic.filter(|_| terminal);
        let result=sqlx::query("UPDATE raddle_jobs SET status=?,available_at=?,lease_until=NULL,last_error=?,failed_at=?,diagnostic_category=?,diagnostic_site=?,diagnostic_message=?,failure_fingerprint=? WHERE id=? AND generation=? AND status='active' AND lease_until>?")
            .bind(if terminal{"dead"}else{"ready"}).bind(due).bind(if terminal{"rejected-or-exhausted"}else{"retry"}).bind(terminal.then_some(now))
            .bind(diagnostic.map(|value| value.category.as_str())).bind(diagnostic.map(|value| value.site.as_str()))
            .bind(diagnostic.and_then(|value| value.message)).bind(diagnostic.map(|value| value.fingerprint().as_bytes().to_vec()))
            .bind(&claim.id).bind(claim.generation).bind(now).execute(&mut *transaction).await?;
        if result.rows_affected() == 1 {
            transaction.commit().await?;
            Ok(())
        } else {
            transaction.rollback().await?;
            Err(Error::StaleClaim)
        }
    }
    /// Reads status without revealing stored payloads.
    pub async fn inspect(&self, tenant: &str, id: Uuid) -> Result<Option<Job>, Error> {
        let row = sqlx::query("SELECT id,status,attempts FROM raddle_jobs WHERE tenant=? AND id=?")
            .bind(tenant)
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| {
            Ok(Job {
                id: Uuid::parse_str(row.try_get("id")?)
                    .map_err(|_| Error::Invalid("corrupt ID"))?,
                status: row.try_get("status")?,
                attempts: row.try_get::<i64, _>("attempts")? as u32,
            })
        })
        .transpose()
    }
    /// Removes a bounded tenant-scoped page of old completed tombstones without replay audits.
    pub async fn prune_completed(
        &self,
        tenant: &str,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        self.prune_completed_page(
            tenant,
            RetentionCutoff::Before(before.timestamp_millis()),
            limit,
        )
        .await
    }

    /// Like [`Self::prune_completed`], using SQLite's clock and a positive
    /// whole-millisecond age. Records exactly at the cutoff are retained.
    pub async fn prune_completed_older_than(
        &self,
        tenant: &str,
        age: Duration,
        limit: u32,
    ) -> Result<u64, Error> {
        if age.is_zero() || !age.subsec_nanos().is_multiple_of(1_000_000) {
            return Err(Error::Invalid("retention age"));
        }
        let millis = i64::try_from(age.as_millis()).map_err(|_| Error::Invalid("retention age"))?;
        self.prune_completed_page(tenant, RetentionCutoff::AgeMillis(millis), limit)
            .await
    }

    async fn prune_completed_page(
        &self,
        tenant: &str,
        cutoff: RetentionCutoff,
        limit: u32,
    ) -> Result<u64, Error> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid("invalid retention batch"));
        }
        let mut sql = QueryBuilder::<Sqlite>::new(
            "DELETE FROM raddle_jobs WHERE id IN(SELECT j.id FROM raddle_jobs j WHERE j.tenant=",
        );
        sql.push_bind(tenant)
            .push(" AND j.status='completed' AND j.completed_at < ");
        match cutoff {
            RetentionCutoff::Before(before) => {
                sql.push_bind(before);
            }
            RetentionCutoff::AgeMillis(ms) => {
                sql.push(
                    "CAST(strftime('%s','now') AS INTEGER)*1000
                          + CAST(substr(strftime('%f','now'),4,3) AS INTEGER) - ",
                )
                .push_bind(ms);
            }
        }
        sql.push(
            " AND NOT EXISTS(SELECT 1 FROM raddle_replay_audit a WHERE a.job_id=j.id)
                  ORDER BY j.sequence LIMIT ",
        )
        .push_bind(i64::from(limit))
        .push(")");
        Ok(sql.build().execute(&self.pool).await?.rows_affected())
    }
}

fn restrict_destinations<'args>(
    query: &mut QueryBuilder<'args, Sqlite>,
    column: &'static str,
    destinations: Option<&'args [&'args str]>,
) {
    if let Some(destinations) = destinations {
        query.push(" AND ").push(column).push(" IN (");
        let mut values = query.separated(",");
        for destination in destinations {
            values.push_bind(*destination);
        }
        values.push_unseparated(")");
    }
}
