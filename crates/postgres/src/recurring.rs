//! Persistent interval and cron scheduling with schedule-local transactions.

use std::time::Duration;
use std::{borrow::Cow, collections::BTreeMap};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::{Delivery, DeliveryKind, Error, Scope, Store};

mod control;
mod cron;
mod timer;
pub use control::ScheduleState;
pub use cron::{CronExecutionOptions, CronExecutionPath, CronSchedule};
pub use timer::RecurringTimer;

const SCHEDULE_HEADER: &str = "raddle-recurring-schedule";

// 9999-12-31 UTC is outside Croner's calendar but remains finite and readable
// by old pollers. Only unbound cron rows use it; interval dates are real.
const EXHAUSTED_CRON: DateTime<Utc> =
    DateTime::from_timestamp(253_402_214_400, 0).expect("valid dormant cron timestamp");

/// Attribution carried by an opted-in recurring occurrence. This is
/// application metadata, not proof of custody or authorization.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecurringOccurrence<'a> {
    /// Stable schedule name.
    pub schedule: &'a str,
    /// Original UTC firing time, or request time for a manual trigger.
    pub occurred_at: DateTime<Utc>,
    /// Identity shared by every delivery and retry of this occurrence.
    pub id: Uuid,
}

impl<'a> RecurringOccurrence<'a> {
    /// Reads attribution from a wire envelope, including through [`Scope::envelope`]
    /// inside a transactional receiver.
    pub fn from_envelope(envelope: &'a Envelope) -> Option<Self> {
        Some(Self {
            schedule: envelope.headers().get(SCHEDULE_HEADER)?,
            occurred_at: envelope.created_at(),
            id: envelope.id(),
        })
    }
}

/// Tenant/source/name identity; no part is taken from message headers.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ScheduleKey {
    tenant: String,
    source: String,
    name: String,
}

impl ScheduleKey {
    /// Validates bounded identity fields and the stable schedule name.
    pub fn new(tenant: &str, source: &str, name: &str) -> Result<Self, Error> {
        if tenant.is_empty() || tenant.len() > 128 || source.is_empty() || source.len() > 128 {
            return Err(Error::Invalid("invalid recurring scope"));
        }
        raddle::SubscriptionName::try_new(name)
            .map_err(|_| Error::Invalid("invalid recurring name"))?;
        Ok(Self {
            tenant: tenant.into(),
            source: source.into(),
            name: name.into(),
        })
    }

    /// Authenticated/configured owner.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }
    /// Configured producer namespace.
    pub fn source(&self) -> &str {
        &self.source
    }
    /// Stable schedule name.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// Explicit handling of elapsed interval occurrences.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MissedTickPolicy {
    /// Emits the stored due occurrence, then skips intervening missed ticks without a loop.
    SkipMissed,
    /// Emits oldest due occurrences, retaining backlog; capped per schedule per page.
    CatchUp {
        /// Between 1 and 256 occurrences.
        max_occurrences: u32,
    },
}

#[derive(Clone, Serialize, Deserialize)]
struct Route {
    kind: String,
    destination: String,
    expires_at: Option<DateTime<Utc>>,
    partition_key: Option<String>,
    max_attempts: u32,
}

/// A typed, validated persistent recurring definition.
pub struct RecurringSchedule {
    key: ScheduleKey,
    first: DateTime<Utc>,
    interval_us: Option<i64>,
    cron: Option<CronSchedule>,
    catch_up: i32,
    envelope: Vec<u8>,
    deliveries: serde_json::Value,
    hash: Vec<u8>,
    preschedule: bool,
    attributed: bool,
}

impl RecurringSchedule {
    /// Encodes a typed message once. Each occurrence gets its own stable identity.
    ///
    /// Intervals are whole microseconds from 1ms through 365 days. The first time
    /// is truncated to PostgreSQL microsecond precision. Delivery availability is
    /// replaced by the original occurrence time; all other delivery settings persist.
    pub fn new<M: WireMessage>(
        key: ScheduleKey,
        first: DateTime<Utc>,
        interval: Duration,
        policy: MissedTickPolicy,
        message: &M,
        deliveries: &[Delivery],
    ) -> Result<Self, Error> {
        let interval_us = i64::try_from(interval.as_micros())
            .map_err(|_| Error::Invalid("recurring interval overflow"))?;
        if !(1000..=31_536_000_000_000).contains(&interval_us)
            || !interval.subsec_nanos().is_multiple_of(1000)
            || deliveries.is_empty()
            || deliveries.len() > 256
        {
            return Err(Error::Invalid("invalid recurring interval or fan-out"));
        }
        let catch_up = match policy {
            MissedTickPolicy::SkipMissed => 0,
            MissedTickPolicy::CatchUp { max_occurrences }
                if (1..=256).contains(&max_occurrences) =>
            {
                max_occurrences as i32
            }
            _ => return Err(Error::Invalid("invalid recurring catch-up bound")),
        };
        let first = DateTime::from_timestamp_micros(first.timestamp_micros())
            .ok_or(Error::Invalid("invalid recurring timestamp"))?;
        first
            .checked_add_signed(TimeDelta::microseconds(interval_us))
            .ok_or(Error::Invalid("recurring timestamp overflow"))?;
        let (envelope, deliveries) = definition_payload(first, message, deliveries)?;
        let hash = Sha256::digest(
            serde_json::to_vec(&(first, interval_us, catch_up, &envelope, &deliveries))
                .map_err(raddle::wire::WireError::from)?,
        )
        .to_vec();
        Ok(Self {
            key,
            first,
            interval_us: Some(interval_us),
            cron: None,
            catch_up,
            envelope,
            deliveries,
            hash,
            preschedule: false,
            attributed: false,
        })
    }

    /// Creates a zoned cron definition, beginning strictly after `after`.
    ///
    /// Re-registering the same definition preserves the existing cursor;
    /// `after` seeds the first registration and explicit replacements only.
    pub fn cron<M: WireMessage>(
        key: ScheduleKey,
        after: DateTime<Utc>,
        cron: CronSchedule,
        message: &M,
        deliveries: &[Delivery],
    ) -> Result<Self, Error> {
        if deliveries.is_empty() || deliveries.len() > 256 {
            return Err(Error::Invalid("invalid recurring fan-out"));
        }
        let first = cron::require_next(&cron, after)?;
        let (envelope, deliveries) = definition_payload(DateTime::UNIX_EPOCH, message, deliveries)?;
        let mut digest = Sha256::new();
        digest.update(b"raddle.recurring.cron.v1\0");
        digest.update(
            serde_json::to_vec(&(cron.expression(), cron.timezone(), &envelope, &deliveries))
                .map_err(raddle::wire::WireError::from)?,
        );
        Ok(Self {
            key,
            first,
            interval_us: None,
            cron: Some(cron),
            catch_up: 0,
            envelope,
            deliveries,
            hash: digest.finalize().to_vec(),
            preschedule: false,
            attributed: false,
        })
    }

    /// Opts a skip-missed definition into keeping one future occurrence in
    /// canonical delivery custody. The scheduler adopts or repairs those jobs
    /// after restart. Existing interval definitions remain due-only.
    pub fn prescheduled(mut self) -> Result<Self, Error> {
        if self.catch_up != 0 {
            return Err(Error::Invalid("prescheduling requires skip-missed cadence"));
        }
        if !self.preschedule {
            let mut digest = Sha256::new();
            digest.update(b"raddle.recurring.prescheduled.v1\0");
            digest.update(&self.hash);
            self.hash = digest.finalize().to_vec();
            self.preschedule = true;
        }
        Ok(self)
    }

    /// Stamps the schedule name on new occurrences; receivers can also read the
    /// original time and identity from the same envelope after dispatch.
    ///
    /// Attribution changes the definition. Use [`Scope::update_recurring`] to
    /// opt in on an existing schedule; messages already in custody stay unchanged.
    pub fn with_occurrence_attribution(mut self) -> Result<Self, Error> {
        self.envelope = Envelope::from_slice(&self.envelope, Default::default())?
            .with_header(SCHEDULE_HEADER.into(), self.key.name.clone())?
            .to_vec()?;
        self.attributed = true;
        Ok(self)
    }

    fn definition_hash(&self) -> Cow<'_, [u8]> {
        if !self.attributed {
            return Cow::Borrowed(&self.hash);
        }
        let mut digest = Sha256::new();
        digest.update(b"raddle.recurring.attribution.v1\0");
        digest.update(&self.hash);
        Cow::Owned(digest.finalize().to_vec())
    }
}

fn definition_payload<M: WireMessage>(
    created_at: DateTime<Utc>,
    message: &M,
    deliveries: &[Delivery],
) -> Result<(Vec<u8>, serde_json::Value), Error> {
    let envelope = Envelope::with_identity(Uuid::from_u128(1), created_at, message)?.to_vec()?;
    let routes = deliveries
        .iter()
        .map(|delivery| {
            delivery.validate()?;
            Ok(Route {
                kind: delivery.kind.as_str().into(),
                destination: delivery.destination.clone(),
                expires_at: delivery.expires_at,
                partition_key: delivery.partition_key.clone(),
                max_attempts: delivery.max_attempts,
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let deliveries = serde_json::to_value(routes).map_err(raddle::wire::WireError::from)?;
    Ok((envelope, deliveries))
}

impl Scope<'_> {
    /// Prepares the canonical envelope for a computed UTC cron firing.
    ///
    /// The firing must come from the registered cron schedule. This uses the
    /// same incarnation, timestamp, payload and attribution as prescheduling.
    /// It does not change the cadence cursor or create a delivery. For a leased
    /// timer, enforce the agent lease and stage effects in this same scope.
    pub async fn recurring_timer_envelope(
        &mut self,
        key: &ScheduleKey,
        due: DateTime<Utc>,
    ) -> Result<Envelope, Error> {
        if due.timestamp_subsec_nanos() != 0 {
            return Err(Error::Invalid("cron timer firing must be a whole second"));
        }
        let row = sqlx::query(
            "SELECT incarnation,envelope,cron_expression IS NOT NULL AS is_cron,paused_at,cancelled \
             FROM raddle_recurring WHERE tenant=$1 AND source=$2 AND name=$3 FOR SHARE",
        )
        .bind(&key.tenant)
        .bind(&key.source)
        .bind(&key.name)
        .fetch_optional(self.connection())
        .await?
        .ok_or(Error::UnknownSchedule)?;
        require_active_cron(&row)?;
        let mut template = OccurrenceEnvelope::from_bytes(row.try_get("envelope")?)?;
        template.materialize(due, occurrence_id(row.try_get("incarnation")?, due))
    }

    /// Stages one immediate, manual firing for a configured cron timer.
    ///
    /// Uses the registered routes in this transaction without advancing the cron
    /// grid or replacing its pending scheduled delivery. If the scheduled path
    /// already recorded a manual trigger, take over that exact request and clear
    /// it only with the commit that stages its original occurrence identity.
    /// The same pause and assignment contention rules apply as for
    /// [`Scope::trigger_recurring`].
    pub async fn stage_manual_cron_occurrence(
        &mut self,
        key: &ScheduleKey,
    ) -> Result<Vec<Uuid>, Error> {
        let operation = RecurringOperation::new(self);
        let result = async {
            let row = control::lock_manual(operation.scope, key).await?;
            if row.try_get::<Option<&str>, _>("cron_expression")?.is_none() {
                return Err(Error::Invalid("cron timer requires a cron definition"));
            }
            let requested: Option<DateTime<Utc>> = row.try_get("trigger_requested_at")?;
            let (due, id) = match requested {
                Some(due) => (due, row.try_get("trigger_id")?),
                None => (row.try_get("requested")?, Uuid::new_v4()),
            };
            let routes = recurring_routes(&row)?;
            let mut template = OccurrenceEnvelope::from_bytes(row.try_get("envelope")?)?;
            let jobs =
                dispatch_occurrence(operation.scope, key, &mut template, &routes, due, id).await?;
            if requested.is_some() {
                sqlx::query(
                    "UPDATE raddle_recurring SET trigger_requested_at=NULL,trigger_id=NULL \
                     WHERE tenant=$1 AND source=$2 AND name=$3",
                )
                .bind(&key.tenant)
                .bind(&key.source)
                .bind(&key.name)
                .execute(operation.scope.connection())
                .await?;
            }
            Ok(jobs)
        }
        .await;
        operation.finish(result)
    }

    /// Registers without resetting progress. Equivalent registration is idempotent;
    /// changed configuration conflicts. A cancelled schedule remains cancelled.
    pub async fn register_recurring(&mut self, schedule: &RecurringSchedule) -> Result<(), Error> {
        let mut operation = RecurringOperation::new(self);
        let definition_hash = schedule.definition_hash();
        let result = async {
            sqlx::query("INSERT INTO raddle_recurring(tenant,source,name,incarnation,definition_hash,next_due,interval_us,catch_up,envelope,deliveries,preschedule,cron_expression,cron_timezone,pending_work_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,CASE WHEN $11 THEN clock_timestamp() END) ON CONFLICT DO NOTHING")
                .bind(&schedule.key.tenant).bind(&schedule.key.source).bind(&schedule.key.name).bind(Uuid::new_v4())
                .bind(definition_hash.as_ref()).bind(schedule.first).bind(schedule.interval_us).bind(schedule.catch_up).bind(&schedule.envelope).bind(&schedule.deliveries)
                .bind(schedule.preschedule).bind(schedule.cron.as_ref().map(CronSchedule::expression))
                .bind(schedule.cron.as_ref().map(CronSchedule::timezone)).execute(operation.scope.connection()).await?;
            let hash: Vec<u8> = sqlx::query_scalar("SELECT definition_hash FROM raddle_recurring WHERE tenant=$1 AND source=$2 AND name=$3 FOR UPDATE")
                .bind(&schedule.key.tenant).bind(&schedule.key.source).bind(&schedule.key.name).fetch_one(operation.scope.connection()).await?;
            if hash != definition_hash.as_ref() { return Err(Error::IdentityConflict); }
            Ok(())
        }.await;
        if result.is_ok() {
            operation.armed = false;
        }
        result
    }

    /// Explicitly replaces/restarts an existing definition under the same row lock
    /// as dispatch. Withdraws never-started tracked jobs and starts a new incarnation.
    pub async fn update_recurring(&mut self, schedule: &RecurringSchedule) -> Result<bool, Error> {
        let operation = RecurringOperation::new(self);
        let definition_hash = schedule.definition_hash();
        let result = async {
            let Some(row) = control::lock_optional(operation.scope, &schedule.key).await? else {
                return Ok(false);
            };
            let pending: Vec<Uuid> = row.try_get("pending_jobs")?;
            control::cancel_pending(operation.scope, &pending).await?;
            sqlx::query("UPDATE raddle_recurring SET incarnation=$4,definition_hash=$5,next_due=$6,interval_us=$7,catch_up=$8,envelope=$9,deliveries=$10,cancelled=false,retry_after=NULL,last_error=NULL,preschedule=$11,pending_jobs='{}',pending_needs_repair=false,trigger_requested_at=NULL,trigger_id=NULL,cron_expression=$12,cron_timezone=$13,pending_work_at=CASE WHEN $11 AND paused_at IS NULL THEN clock_timestamp() END WHERE tenant=$1 AND source=$2 AND name=$3")
            .bind(&schedule.key.tenant).bind(&schedule.key.source).bind(&schedule.key.name).bind(Uuid::new_v4())
            .bind(definition_hash.as_ref()).bind(schedule.first).bind(schedule.interval_us).bind(schedule.catch_up).bind(&schedule.envelope).bind(&schedule.deliveries)
            .bind(schedule.preschedule).bind(schedule.cron.as_ref().map(CronSchedule::expression))
            .bind(schedule.cron.as_ref().map(CronSchedule::timezone)).execute(operation.scope.connection()).await?;
            Ok(true)
        }.await;
        operation.finish(result)
    }

    /// Cancels future scheduling and withdraws any never-started tracked jobs.
    /// Already released or executing occurrences remain in custody.
    pub async fn cancel_recurring(&mut self, key: &ScheduleKey) -> Result<bool, Error> {
        let operation = RecurringOperation::new(self);
        let result = async {
            let Some(row) = control::lock_optional(operation.scope, key).await? else {
                return Ok(false);
            };
            if row.try_get::<bool, _>("cancelled")? {
                return Ok(false);
            }
            let pending: Vec<Uuid> = row.try_get("pending_jobs")?;
            control::cancel_pending(operation.scope, &pending).await?;
            sqlx::query("UPDATE raddle_recurring SET cancelled=true,trigger_requested_at=NULL,trigger_id=NULL,pending_jobs='{}',pending_needs_repair=false,pending_work_at=NULL WHERE tenant=$1 AND source=$2 AND name=$3")
                .bind(&key.tenant).bind(&key.source).bind(&key.name).execute(operation.scope.connection()).await?;
            Ok(true)
        }.await;
        operation.finish(result)
    }
}

// A borrowed future can disappear after SQL accepted a write but before its
// result is observed. Poison on both errors and cancellation, not just Err.
struct RecurringOperation<'borrow, 'connection> {
    scope: &'borrow mut Scope<'connection>,
    armed: bool,
}

impl<'borrow, 'connection> RecurringOperation<'borrow, 'connection> {
    fn new(scope: &'borrow mut Scope<'connection>) -> Self {
        Self { scope, armed: true }
    }

    fn finish<T>(mut self, result: Result<T, Error>) -> Result<T, Error> {
        self.armed = result.is_err();
        result
    }
}

impl Drop for RecurringOperation<'_, '_> {
    fn drop(&mut self) {
        if self.armed {
            self.scope.mark_rollback_only();
        }
    }
}

/// A schedule-local failure; no payload or raw database error is exposed.
#[derive(Clone, Debug)]
pub struct ScheduleFailure {
    /// Failed identity; other schedules still run.
    pub key: ScheduleKey,
    /// Stable diagnostic classification.
    pub classification: &'static str,
}

/// Bounded work performed, including isolated failures.
#[derive(Default, Debug)]
pub struct SchedulePage {
    /// Schedules attempted, each in its own transaction.
    pub schedules: u32,
    /// Occurrences committed (not destination fan-out).
    pub occurrences: u32,
    /// Failures left safely retryable at their original occurrence.
    pub failures: Vec<ScheduleFailure>,
}

/// Explicit recurring scheduler; starts no background tasks.
pub struct RecurringScheduler {
    store: Store,
}

impl RecurringScheduler {
    /// Shares the application's pool through its store.
    pub fn new(store: Store) -> Self {
        Self { store }
    }

    /// Uses PostgreSQL's real clock, not the caller's process clock.
    pub async fn run_once(&self, schedules: u32, occurrences: u32) -> Result<SchedulePage, Error> {
        let mut scope = self.store.begin().await?;
        let now = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(scope.connection())
            .await?;
        scope.rollback().await?;
        self.run_at(schedules, occurrences, now).await
    }

    /// Runs against an explicitly supplied authoritative time (also useful in tests).
    /// Caps are 1..=256 schedules and 1..=1024 total occurrences per call. Each
    /// schedule is visited at most once, even when backlog or failures remain.
    pub async fn run_at(
        &self,
        schedules: u32,
        occurrences: u32,
        now: DateTime<Utc>,
    ) -> Result<SchedulePage, Error> {
        if !(1..=256).contains(&schedules) || !(1..=1024).contains(&occurrences) {
            return Err(Error::Invalid("invalid recurring page bounds"));
        }
        let retry_at = now
            .checked_add_signed(TimeDelta::seconds(30))
            .ok_or(Error::Invalid("recurring retry timestamp overflow"))?;
        let mut page = SchedulePage::default();
        let mut visited = Vec::<ScheduleKey>::new();
        for _ in 0..schedules {
            if page.occurrences == occurrences {
                break;
            }
            let mut scope = self.store.begin().await?;
            let seen = serde_json::to_value(&visited).map_err(raddle::wire::WireError::from)?;
            // Check the agent after ordering, before charging the page. Doing
            // this inside the sort would lock every eligible timer's agent.
            // OFFSET 0 keeps the locking predicate outside that sort.
            let row = sqlx::query("SELECT candidate.* FROM (
                SELECT r.*,work.cadence_at,work.manual_at,inventory.missing FROM raddle_recurring r
                CROSS JOIN LATERAL (
                    SELECT preschedule AND EXISTS (
                        SELECT 1 FROM unnest(pending_jobs) AS pending(job_id)
                         WHERE NOT EXISTS (SELECT 1 FROM raddle_jobs j WHERE j.id=pending.job_id)
                    ) AS missing
                ) inventory
                CROSS JOIN LATERAL (
                    SELECT CASE
                        WHEN timer_after IS NOT NULL THEN NULL
                        WHEN cron_expression IS NOT NULL AND next_due=$3 THEN NULL
                        WHEN preschedule AND (cardinality(pending_jobs)=0 OR pending_needs_repair OR inventory.missing)
                            THEN LEAST(next_due,pending_work_at,$1)
                        WHEN next_due <= $1 THEN next_due
                    END AS cadence_at,
                    CASE WHEN trigger_requested_at <= $1 THEN trigger_requested_at END AS manual_at
                 ) work
                WHERE NOT cancelled AND paused_at IS NULL
                 AND (r.timer_namespace IS NULL OR EXISTS (SELECT FROM raddle_cluster_agents a
                     WHERE a.namespace=r.timer_namespace AND a.name=r.timer_agent AND NOT a.paused))
                 AND (work.cadence_at IS NOT NULL OR work.manual_at IS NOT NULL)
                 AND (retry_after IS NULL OR retry_after <= $1)
                 AND NOT EXISTS (SELECT 1 FROM jsonb_to_recordset($2) AS seen(tenant text,source text,name text)
                    WHERE seen.tenant=r.tenant AND seen.source=r.source AND seen.name=r.name)
                 ORDER BY LEAST(work.cadence_at,work.manual_at),tenant,source,name OFFSET 0 FOR UPDATE OF r SKIP LOCKED
                ) candidate
                WHERE candidate.timer_namespace IS NULL OR EXISTS (
                    SELECT FROM raddle_cluster_agents a WHERE a.namespace=candidate.timer_namespace
                      AND a.name=candidate.timer_agent AND NOT a.paused FOR SHARE SKIP LOCKED
                ) LIMIT 1")
                .bind(now).bind(seen).bind(EXHAUSTED_CRON).fetch_optional(scope.connection()).await?;
            let Some(row) = row else {
                scope.rollback().await?;
                break;
            };
            let incarnation: Uuid = row.try_get("incarnation")?;
            let key = ScheduleKey {
                tenant: row.try_get("tenant")?,
                source: row.try_get("source")?,
                name: row.try_get("name")?,
            };
            let due: DateTime<Utc> = row.try_get("next_due")?;
            let trigger: Option<Uuid> = row.try_get("trigger_id")?;
            let pending: Vec<Uuid> = row.try_get("pending_jobs")?;
            let pending_work_at: Option<DateTime<Utc>> = row.try_get("pending_work_at")?;
            visited.push(key.clone());
            page.schedules += 1;
            let result = dispatch(
                &mut scope,
                &row,
                &key,
                incarnation,
                now,
                occurrences - page.occurrences,
            )
            .await;
            match result {
                Ok(count) => {
                    scope.commit(now).await?;
                    page.occurrences += count;
                }
                Err(error) => {
                    scope.mark_rollback_only();
                    scope.rollback().await?;
                    let classification = match error {
                        Error::Capacity => "capacity",
                        Error::Database(_) => "database",
                        _ => "invalid-schedule",
                    };
                    // New incarnation and due comparison fence concurrent updates
                    // and successful dispatches between rollback and diagnostics.
                    let mut diagnostic = self.store.begin().await?;
                    sqlx::query("WITH failed AS (SELECT tenant,source,name FROM raddle_recurring WHERE tenant=$1 AND source=$2 AND name=$3 AND incarnation=$4 AND next_due=$5 AND NOT cancelled AND paused_at IS NULL AND trigger_id IS NOT DISTINCT FROM $8 AND pending_jobs=$9 AND pending_work_at IS NOT DISTINCT FROM $10 FOR UPDATE SKIP LOCKED) UPDATE raddle_recurring r SET retry_after=$6,last_error=$7 FROM failed f WHERE r.tenant=f.tenant AND r.source=f.source AND r.name=f.name")
                        .bind(&key.tenant).bind(&key.source).bind(&key.name).bind(incarnation).bind(due).bind(retry_at).bind(classification).bind(trigger).bind(pending).bind(pending_work_at)
                        .execute(diagnostic.connection()).await?;
                    diagnostic.commit(now).await?;
                    page.failures.push(ScheduleFailure {
                        key,
                        classification,
                    });
                }
            }
        }
        Ok(page)
    }
}

#[derive(Serialize, Deserialize)]
struct OccurrenceEnvelope {
    id: Uuid,
    contract: String,
    version: u32,
    created_at: DateTime<Utc>,
    correlation_id: Option<Uuid>,
    causation_id: Option<Uuid>,
    headers: BTreeMap<String, String>,
    payload: serde_json::Value,
}

impl OccurrenceEnvelope {
    fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        Envelope::from_slice(bytes, Default::default())?;
        Ok(serde_json::from_slice(bytes).map_err(raddle::wire::WireError::from)?)
    }

    fn materialize(&mut self, due: DateTime<Utc>, id: Uuid) -> Result<Envelope, Error> {
        self.id = id;
        self.created_at = due;
        Ok(Envelope::from_slice(
            &serde_json::to_vec(self).map_err(raddle::wire::WireError::from)?,
            Default::default(),
        )?)
    }
}

async fn dispatch(
    scope: &mut Scope<'_>,
    row: &sqlx::postgres::PgRow,
    key: &ScheduleKey,
    incarnation: Uuid,
    now: DateTime<Utc>,
    remaining: u32,
) -> Result<u32, Error> {
    let mut due: DateTime<Utc> = row.try_get("next_due")?;
    let manual_at: Option<DateTime<Utc>> = row.try_get("manual_at")?;
    let mut cadence_at: Option<DateTime<Utc>> = row.try_get("cadence_at")?;
    let pending: Vec<Uuid> = row.try_get("pending_jobs")?;
    let mut repair: bool = row.try_get("pending_needs_repair")?;
    if !repair && row.try_get::<bool, _>("missing")? {
        // The row lock can see a concurrent poller's new pending IDs while
        // the selecting statement's snapshot cannot see that poller's jobs.
        // Check those IDs with a fresh snapshot while holding the row lock.
        repair = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM unnest($1::uuid[]) AS pending(id) \
             WHERE NOT EXISTS (SELECT 1 FROM raddle_jobs j WHERE j.id=pending.id))",
        )
        .bind(&pending)
        .fetch_one(scope.connection())
        .await?;
        if !repair {
            cadence_at = (due <= now).then_some(due);
        }
    }
    if cadence_at.is_none() && manual_at.is_none() {
        return Ok(0);
    }
    let cadence = Cadence::from_row(row)?;
    let catch_up: i32 = row.try_get("catch_up")?;
    if !(0..=256).contains(&catch_up) {
        return Err(Error::Invalid("invalid persisted recurring bounds"));
    }
    let routes = recurring_routes(row)?;
    let mut template = OccurrenceEnvelope::from_bytes(row.try_get("envelope")?)?;
    // Stable cadence wins exact ties. Do not clear the unchosen manual ID.
    if let Some(requested) =
        manual_at.filter(|requested| cadence_at.is_none_or(|cadence| *requested < cadence))
    {
        let id: Uuid = row.try_get("trigger_id")?;
        dispatch_occurrence(scope, key, &mut template, &routes, requested, id).await?;
        sqlx::query("UPDATE raddle_recurring SET trigger_requested_at=NULL,trigger_id=NULL,retry_after=NULL,last_error=NULL WHERE tenant=$1 AND source=$2 AND name=$3")
            .bind(&key.tenant).bind(&key.source).bind(&key.name).execute(scope.connection()).await?;
        return Ok(1);
    }
    if row.try_get::<bool, _>("preschedule")? {
        // A due, already materialized occurrence can be picked up by ordinary
        // workers. The next poll tracks its successor, not its terminal tombstone.
        if due <= now && !pending.is_empty() && !repair {
            let Some(next) = cadence.next_after(due, now)? else {
                // Delivery already owns the final firing. Retire only its
                // scheduler tracking, without cancelling any job or retry.
                exhaust_cron(scope, key).await?;
                return Ok(0);
            };
            due = next;
        }
        let ids = dispatch_occurrence(
            scope,
            key,
            &mut template,
            &routes,
            due,
            occurrence_id(incarnation, due),
        )
        .await?;
        if due <= now
            && matches!(cadence, Cadence::Cron(_))
            && cadence.next_after(due, now)?.is_none()
        {
            // A late first booking or a repair must enter custody before
            // the terminal cursor is committed in this same transaction.
            exhaust_cron(scope, key).await?;
            return Ok(1);
        }
        sqlx::query("UPDATE raddle_recurring SET next_due=$4,pending_jobs=$5,pending_needs_repair=false,pending_work_at=NULL,retry_after=NULL,last_error=NULL WHERE tenant=$1 AND source=$2 AND name=$3")
            .bind(&key.tenant).bind(&key.source).bind(&key.name).bind(due).bind(ids)
            .execute(scope.connection()).await?;
        return Ok(1);
    }
    let limit = if catch_up == 0 {
        1
    } else {
        (catch_up as u32).min(remaining)
    };
    let mut count = 0;
    while due <= now && count < limit && manual_at.is_none_or(|manual| due <= manual) {
        let next = cadence.next_after(due, if catch_up == 0 { now } else { due })?;
        dispatch_occurrence(
            scope,
            key,
            &mut template,
            &routes,
            due,
            occurrence_id(incarnation, due),
        )
        .await?;
        count += 1;
        let Some(next) = next else {
            exhaust_cron(scope, key).await?;
            return Ok(count);
        };
        due = next;
    }
    sqlx::query("UPDATE raddle_recurring SET next_due=$4,retry_after=NULL,last_error=NULL WHERE tenant=$1 AND source=$2 AND name=$3")
        .bind(&key.tenant).bind(&key.source).bind(&key.name).bind(due).execute(scope.connection()).await?;
    Ok(count)
}

async fn exhaust_cron(scope: &mut Scope<'_>, key: &ScheduleKey) -> Result<(), Error> {
    sqlx::query(
        "UPDATE raddle_recurring SET next_due=$4,preschedule=false,pending_jobs='{}', \
                 pending_needs_repair=false,pending_work_at=NULL,retry_after=NULL,last_error=NULL \
                 WHERE tenant=$1 AND source=$2 AND name=$3",
    )
    .bind(&key.tenant)
    .bind(&key.source)
    .bind(&key.name)
    .bind(EXHAUSTED_CRON)
    .execute(scope.connection())
    .await?;
    Ok(())
}

enum Cadence {
    Interval(i64),
    Cron(Box<CronSchedule>),
}

impl Cadence {
    fn from_row(row: &PgRow) -> Result<Self, Error> {
        if let Some(interval) = row.try_get::<Option<i64>, _>("interval_us")? {
            if !(1000..=31_536_000_000_000).contains(&interval) {
                return Err(Error::Invalid("invalid persisted recurring bounds"));
            }
            return Ok(Self::Interval(interval));
        }
        let expression: &str = row.try_get("cron_expression")?;
        let zone: &str = row.try_get("cron_timezone")?;
        Ok(Self::Cron(Box::new(CronSchedule::new(
            expression,
            Some(zone),
        )?)))
    }

    fn next_after(
        &self,
        due: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, Error> {
        if matches!(self, Self::Cron(_)) && due == EXHAUSTED_CRON {
            return Ok(None);
        }
        if due > now {
            return Ok(Some(due));
        }
        match self {
            Self::Interval(interval) => next_interval_after(due, *interval, now).map(Some),
            Self::Cron(schedule) => schedule.advance(due, now),
        }
    }
}

fn next_interval_after(
    due: DateTime<Utc>,
    interval: i64,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, Error> {
    let elapsed = now
        .signed_duration_since(due)
        .num_microseconds()
        .ok_or(Error::Invalid("recurring elapsed overflow"))?;
    let skipped = (elapsed / interval)
        .checked_add(1)
        .and_then(|count| count.checked_mul(interval))
        .ok_or(Error::Invalid("recurring skip overflow"))?;
    due.checked_add_signed(TimeDelta::microseconds(skipped))
        .ok_or(Error::Invalid("recurring timestamp overflow"))
}

fn occurrence_id(incarnation: Uuid, due: DateTime<Utc>) -> Uuid {
    let mut digest = Sha256::new();
    digest.update(incarnation.as_bytes());
    digest.update(due.timestamp_micros().to_be_bytes());
    let digest = digest.finalize();
    let mut id = [0; 16];
    id.copy_from_slice(&digest[..16]);
    // RFC 9562 custom version, derived from the original scheduled time.
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    Uuid::from_bytes(id)
}

fn require_active_cron(row: &PgRow) -> Result<(), Error> {
    if row.try_get::<bool, _>("cancelled")? {
        return Err(Error::ScheduleCancelled);
    }
    if row
        .try_get::<Option<DateTime<Utc>>, _>("paused_at")?
        .is_some()
    {
        return Err(Error::SchedulePaused);
    }
    if !row.try_get::<bool, _>("is_cron")? {
        return Err(Error::Invalid("cron timer requires a cron definition"));
    }
    Ok(())
}

fn recurring_routes(row: &PgRow) -> Result<Vec<Route>, Error> {
    let routes: Vec<Route> = serde_json::from_value(row.try_get("deliveries")?)
        .map_err(raddle::wire::WireError::from)?;
    if routes.is_empty() || routes.len() > 256 {
        return Err(Error::Invalid("invalid recurring fan-out"));
    }
    Ok(routes)
}

async fn dispatch_occurrence(
    scope: &mut Scope<'_>,
    key: &ScheduleKey,
    template: &mut OccurrenceEnvelope,
    routes: &[Route],
    due: DateTime<Utc>,
    id: Uuid,
) -> Result<Vec<Uuid>, Error> {
    let envelope = template.materialize(due, id)?;
    let deliveries = routes
        .iter()
        .map(|route| {
            let kind = match route.kind.as_str() {
                "local" => DeliveryKind::Local,
                "remote" => DeliveryKind::Remote,
                "exclusive-inbox" => DeliveryKind::ExclusiveInbox,
                "leader-pinned-inbox" => DeliveryKind::LeaderPinnedInbox,
                "same-store-queue" => DeliveryKind::SameStoreQueue,
                _ => return Err(Error::Invalid("invalid recurring delivery kind")),
            };
            Ok(Delivery {
                kind,
                destination: route.destination.clone(),
                available_at: due,
                expires_at: route.expires_at,
                partition_key: route.partition_key.clone(),
                max_attempts: route.max_attempts,
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    scope
        .stage(&key.source, &key.tenant, &envelope, &deliveries)
        .await
}
