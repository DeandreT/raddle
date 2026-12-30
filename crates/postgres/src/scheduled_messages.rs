use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use raddle::wire::Envelope;
use sqlx::Row;
use uuid::Uuid;

use crate::scheduled::valid_discard_audit;
use crate::{Error, Store};

mod changes;
pub use changes::{ScheduleChange, ScheduleChangeResult};

/// Pending one-off bookings of a single canonical wire contract within a tenant.
#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct ScheduledMessageCount {
    /// The envelope contract recorded at admission, independent of its headers.
    pub contract: String,
    /// Number of still-unclaimed booked deliveries of this contract.
    pub count: i64,
}

/// Filters and bounds a page of pending explicit bookings within one tenant.
pub struct ScheduledMessageQuery<'a> {
    /// Optional exact wire contract.
    pub contract: Option<&'a str>,
    /// Optional inclusive lower bound on due time.
    pub from: Option<DateTime<Utc>>,
    /// Optional inclusive upper bound on due time.
    pub through: Option<DateTime<Utc>>,
    /// Optional envelope IDs (empty means any; at most 100).
    pub message_ids: &'a [Uuid],
    /// Optional explicit `saga-id` from the stored envelope.
    pub saga_id: Option<&'a str>,
    /// One-based page number.
    pub page: u32,
    /// Maximum rows per page, from 1 through 100.
    pub page_size: u32,
}

impl Default for ScheduledMessageQuery<'_> {
    fn default() -> Self {
        Self {
            contract: None,
            from: None,
            through: None,
            message_ids: &[],
            saga_id: None,
            page: 1,
            page_size: 100,
        }
    }
}

/// One pending booking without raw envelope contents.
#[derive(Debug, PartialEq, Eq)]
pub struct ScheduledMessage {
    /// Delivery ID used for cancellation or rescheduling.
    pub id: Uuid,
    /// Envelope ID, shared by copies sent to several local destinations.
    pub message_id: Uuid,
    /// Authorized tenant recorded in durable custody.
    pub tenant: String,
    /// Canonical wire contract recorded when booked.
    pub contract: String,
    /// Explicit, nonempty `saga-id`, if present in the booked envelope.
    pub saga_id: Option<String>,
    /// Resolved local destination.
    pub destination: String,
    /// Earliest execution time.
    pub due: DateTime<Utc>,
}

/// Matching bookings in due-time/insertion order and the count before paging.
#[derive(Debug, PartialEq, Eq)]
pub struct ScheduledMessagePage {
    /// The requested slice of matching bookings.
    pub items: Vec<ScheduledMessage>,
    /// Exact number matching all filters in this query's snapshot.
    pub total_count: u64,
}

/// One explicit booking with its management metadata.
#[derive(Debug, PartialEq, Eq)]
pub struct ScheduledBooking {
    /// The original delivery and envelope identities.
    pub message: ScheduledMessage,
    /// Exact booking group, absent for legacy and oversized groups.
    pub group_id: Option<String>,
    /// Future at the read snapshot. A subsequent change rechecks eligibility.
    pub cancellable: bool,
}

/// Due-time/insertion ordered bookings including those already due.
pub struct ScheduledBookingPage {
    /// Matching rows on this page.
    pub items: Vec<ScheduledBooking>,
    /// Matching rows before pagination.
    pub total_count: u64,
}

struct Selection {
    page: ScheduledBookingPage,
    too_late: u64,
}

enum CancelSelection<'a> {
    Contract(&'a str),
    Deliveries(&'a [Uuid]),
}

fn validate_tenant(tenant: &str) -> Result<(), Error> {
    if tenant.is_empty() || tenant.len() > 128 {
        return Err(Error::Invalid("invalid tenant"));
    }
    Ok(())
}

impl Store {
    /// Lists pending explicit bookings in an independently authorized tenant.
    ///
    /// Tenant, type, time and envelope-ID filters narrow the database scan.
    /// The saga filter matches only a stored `saga-id` header and runs before
    /// paging or counting. Each page has its own snapshot and a two-second
    /// read budget.
    pub async fn scheduled_messages(
        &self,
        tenant: &str,
        query: &ScheduledMessageQuery<'_>,
    ) -> Result<ScheduledMessagePage, Error> {
        let page = self.scheduled_bookings(tenant, query, None).await?;
        Ok(ScheduledMessagePage {
            items: page.items.into_iter().map(|row| row.message).collect(),
            total_count: page.total_count,
        })
    }

    /// Intersects an optional exact management group with every query filter
    /// before counting and paging. The caller must authorize the tenant.
    pub async fn scheduled_bookings(
        &self,
        tenant: &str,
        query: &ScheduledMessageQuery<'_>,
        group_id: Option<&str>,
    ) -> Result<ScheduledBookingPage, Error> {
        Ok(self
            .select_bookings(tenant, query, group_id, None, None)
            .await?
            .page)
    }

    async fn select_bookings(
        &self,
        tenant: &str,
        query: &ScheduledMessageQuery<'_>,
        group_id: Option<&str>,
        change_limit: Option<u32>,
        target: Option<DateTime<Utc>>,
    ) -> Result<Selection, Error> {
        validate_tenant(tenant)?;
        if (change_limit.is_none() && (query.page == 0 || !(1..=100).contains(&query.page_size)))
            || group_id.is_some_and(|id| id.contains('\0'))
            || query
                .contract
                .is_some_and(|contract| raddle::SubscriptionName::try_new(contract).is_err())
            || query
                .from
                .zip(query.through)
                .is_some_and(|(from, through)| from > through)
            || query.message_ids.len() > 100
            || query.message_ids.iter().any(Uuid::is_nil)
            || query
                .saga_id
                .is_some_and(|id| id.is_empty() || id.len() > 2048)
        {
            return Err(Error::Invalid("invalid scheduled message query"));
        }
        tokio::time::timeout(
            Duration::from_secs(2),
            self.scheduled_messages_inner(tenant, query, group_id, change_limit, target),
        )
        .await
        .map_err(|_| Error::Database(sqlx::Error::PoolTimedOut))?
    }

    async fn scheduled_messages_inner(
        &self,
        tenant: &str,
        query: &ScheduledMessageQuery<'_>,
        group_id: Option<&str>,
        change_limit: Option<u32>,
        target: Option<DateTime<Utc>>,
    ) -> Result<Selection, Error> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION READ ONLY")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *transaction)
            .await?;
        let mut rows = sqlx::query(
            "SELECT id,message_id,scheduled_contract,destination,available_at,envelope,scheduled_group,
                    available_at > statement_timestamp() AS waiting,
                    available_at IS NOT DISTINCT FROM $7::timestamptz AS at_target
             FROM raddle_jobs
             WHERE tenant=$1 AND scheduled_contract IS NOT NULL AND status='ready'
               AND generation=0 AND attempts=0 AND owner IS NULL AND lease_until IS NULL
               AND ($2::text IS NULL OR scheduled_contract=$2)
               AND ($3::timestamptz IS NULL OR available_at >= $3)
               AND ($4::timestamptz IS NULL OR available_at <= $4)
               AND (cardinality($5::uuid[]) = 0 OR message_id=ANY($5))
               AND ($6::text IS NULL OR scheduled_group=$6)
             ORDER BY available_at,sequence",
        )
        .bind(tenant)
        .bind(query.contract)
        .bind(query.from)
        .bind(query.through)
        .bind(query.message_ids)
        .bind(group_id)
        .bind(target)
        .fetch(&mut *transaction);
        let (offset, limit) = match change_limit {
            Some(limit) => (0, limit),
            None => (
                u64::from(query.page - 1) * u64::from(query.page_size),
                query.page_size,
            ),
        };
        let mut missing: HashSet<_> = query.message_ids.iter().copied().collect();
        let mut too_late = 0;
        let mut total_count = 0;
        let mut items = Vec::new();
        while let Some(row) = rows.try_next().await? {
            let message_id: Uuid = row.try_get("message_id")?;
            let contract: String = row.try_get("scheduled_contract")?;
            let saga_id = Envelope::from_slice(row.try_get("envelope")?, Default::default())
                .ok()
                .filter(|envelope| envelope.id() == message_id && envelope.contract() == contract)
                .and_then(|envelope| {
                    envelope
                        .headers()
                        .get("saga-id")
                        .filter(|id| !id.is_empty())
                        .cloned()
                });
            if query
                .saga_id
                .is_some_and(|expected| saga_id.as_deref() != Some(expected))
            {
                continue;
            }
            missing.remove(&message_id);
            let cancellable: bool = row.try_get("waiting")?;
            if change_limit.is_some() && !cancellable {
                too_late += 1;
                continue;
            }
            // An unchanged booking still satisfies a named envelope filter.
            if target.is_some() && row.try_get::<bool, _>("at_target")? {
                continue;
            }
            if total_count >= offset && items.len() < limit as usize {
                items.push(ScheduledBooking {
                    group_id: row.try_get("scheduled_group")?,
                    cancellable,
                    message: ScheduledMessage {
                        id: row.try_get("id")?,
                        message_id,
                        tenant: tenant.to_owned(),
                        contract,
                        saga_id,
                        destination: row.try_get("destination")?,
                        due: row.try_get("available_at")?,
                    },
                });
            }
            total_count += 1;
        }
        drop(rows);
        transaction.commit().await?;
        Ok(Selection {
            page: ScheduledBookingPage { items, total_count },
            too_late: too_late + missing.len() as u64,
        })
    }

    /// Summarizes explicitly booked local deliveries in an authorized tenant.
    ///
    /// Counts include due bookings until their first claim. Neither ordinary
    /// ready work nor a delivery parked after an attempt counts as scheduled.
    /// The caller authorizes the tenant; results are ordered by wire contract.
    pub async fn summarize_scheduled_messages(
        &self,
        tenant: &str,
    ) -> Result<Vec<ScheduledMessageCount>, Error> {
        validate_tenant(tenant)?;
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut transaction = self.pool.begin().await?;
            sqlx::query("SET TRANSACTION READ ONLY")
                .execute(&mut *transaction)
                .await?;
            sqlx::query("SET LOCAL statement_timeout='2s'")
                .execute(&mut *transaction)
                .await?;
            let counts = sqlx::query_as(
                "SELECT scheduled_contract AS contract, count(*) AS count FROM raddle_jobs
                 WHERE tenant=$1 AND scheduled_contract IS NOT NULL AND status='ready'
                   AND generation=0 AND attempts=0 AND owner IS NULL AND lease_until IS NULL
                 GROUP BY scheduled_contract ORDER BY scheduled_contract",
            )
            .bind(tenant)
            .fetch_all(&mut *transaction)
            .await?;
            transaction.commit().await?;
            Ok(counts)
        })
        .await
        .map_err(|_| Error::Database(sqlx::Error::PoolTimedOut))?
    }

    /// Cancels up to `limit` pending bookings of one exact wire contract.
    ///
    /// The caller authorizes the tenant. This takes only available row locks,
    /// in due-time/insertion order, after applying both filters. Cancellation
    /// retains terminal custody and commits with one audit per retired row.
    /// A commit transport failure can leave an uncertain outcome.
    pub async fn cancel_scheduled_messages_by_type(
        &self,
        tenant: &str,
        contract: &str,
        limit: u32,
        actor: &str,
        reason: &str,
    ) -> Result<u64, Error> {
        if raddle::SubscriptionName::try_new(contract).is_err() {
            return Err(Error::Invalid(
                "invalid scheduled message cancellation selection",
            ));
        }
        self.cancel_scheduled_selection(
            tenant,
            CancelSelection::Contract(contract),
            limit,
            actor,
            reason,
        )
        .await
    }

    /// Cancels one pending booking by delivery ID in an authorized tenant.
    ///
    /// Other destinations of the same envelope keep their custody. A missing,
    /// ineligible or locked booking returns `false`.
    pub async fn cancel_scheduled_message(
        &self,
        tenant: &str,
        id: Uuid,
        actor: &str,
        reason: &str,
    ) -> Result<bool, Error> {
        if id.is_nil() {
            return Err(Error::Invalid("invalid scheduled delivery ID"));
        }
        let canceled = self
            .cancel_scheduled_selection(
                tenant,
                CancelSelection::Deliveries(&[id]),
                1,
                actor,
                reason,
            )
            .await?;
        Ok(canceled == 1)
    }

    /// Cancels up to `limit` bookings carrying one exact stored `saga-id`.
    ///
    /// The caller authorizes the tenant. The filter uses envelope metadata, not
    /// a saga-state lookup or a message UUID. Only the first matching delivery
    /// IDs are attempted; rows claimed after selection are not replaced.
    pub async fn cancel_scheduled_messages_by_saga(
        &self,
        tenant: &str,
        saga_id: &str,
        limit: u32,
        actor: &str,
        reason: &str,
    ) -> Result<u64, Error> {
        if !valid_discard_audit(actor, reason) {
            return Err(Error::Invalid(
                "invalid scheduled message cancellation audit",
            ));
        }
        let page = self
            .scheduled_messages(
                tenant,
                &ScheduledMessageQuery {
                    saga_id: Some(saga_id),
                    page_size: limit,
                    ..ScheduledMessageQuery::default()
                },
            )
            .await?;
        let ids = page.items.iter().map(|item| item.id).collect::<Vec<_>>();
        self.cancel_scheduled_selection(
            tenant,
            CancelSelection::Deliveries(&ids),
            limit,
            actor,
            reason,
        )
        .await
    }

    async fn cancel_scheduled_selection(
        &self,
        tenant: &str,
        selection: CancelSelection<'_>,
        limit: u32,
        actor: &str,
        reason: &str,
    ) -> Result<u64, Error> {
        validate_tenant(tenant)?;
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid(
                "invalid scheduled message cancellation limit",
            ));
        }
        if !valid_discard_audit(actor, reason) {
            return Err(Error::Invalid(
                "invalid scheduled message cancellation audit",
            ));
        }
        let (contract, ids) = match selection {
            CancelSelection::Contract(contract) => (Some(contract), None),
            CancelSelection::Deliveries([]) => return Ok(0),
            CancelSelection::Deliveries(ids) => (None, Some(ids)),
        };
        let mut transaction = self.begin_scheduled_mutation().await?;
        let changed = sqlx::query(
            "WITH candidates AS (
                 SELECT id FROM raddle_jobs WHERE tenant=$1 AND scheduled_contract IS NOT NULL AND status='ready'
                   AND generation=0 AND attempts=0 AND owner IS NULL AND lease_until IS NULL
                   AND ($2::text IS NULL OR scheduled_contract=$2)
                   AND ($3::uuid[] IS NULL OR id=ANY($3))
                 ORDER BY available_at,sequence LIMIT $4 FOR UPDATE SKIP LOCKED
             ), canceled AS (
                 UPDATE raddle_jobs j SET status='discarded' FROM candidates c
                 WHERE j.id=c.id RETURNING j.id
             )
             INSERT INTO raddle_discard_audit(job_id,actor,reason,discarded_at)
             SELECT id,$5,$6,clock_timestamp() FROM canceled",
        )
        .bind(tenant)
        .bind(contract)
        .bind(ids)
        .bind(i64::from(limit))
        .bind(actor)
        .bind(reason)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(changed.rows_affected())
    }

    /// Moves a pending explicit booking to a new future time before any expiry.
    ///
    /// The caller authorizes the tenant. Moving earlier or later changes only
    /// eligibility of this delivery. A missing, foreign, locked, already
    /// attempted, or terminal delivery returns `false`; a target time that is
    /// already due or outside expiry also returns `false`. A commit transport
    /// failure can leave an uncertain outcome.
    pub async fn reschedule_scheduled_message(
        &self,
        tenant: &str,
        id: Uuid,
        new_due: DateTime<Utc>,
    ) -> Result<bool, Error> {
        validate_tenant(tenant)?;
        if id.is_nil() {
            return Err(Error::Invalid("invalid scheduled delivery ID"));
        }
        let mut transaction = self.begin_scheduled_mutation().await?;
        let changed = sqlx::query(
            "WITH candidate AS (
                 SELECT id FROM raddle_jobs WHERE tenant=$1 AND id=$2 AND scheduled_contract IS NOT NULL
                   AND status='ready' AND generation=0 AND attempts=0 AND owner IS NULL AND lease_until IS NULL
                 FOR UPDATE SKIP LOCKED
             )
             UPDATE raddle_jobs j SET available_at=$3 FROM candidate c WHERE j.id=c.id
               AND $3>clock_timestamp() AND (j.expires_at IS NULL OR $3<j.expires_at)",
        )
        .bind(tenant)
        .bind(id)
        .bind(new_due)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(changed.rows_affected() == 1)
    }
}
