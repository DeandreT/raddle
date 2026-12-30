use chrono::{DateTime, Utc};
use sqlx::{FromRow, QueryBuilder, Row, Sqlite, sqlite::SqliteRow};
use uuid::Uuid;

use super::Store;
use super::state::validate_tenant;
use crate::{DeliveryKind, Error};

mod changes;
pub use changes::{ScheduleChange, ScheduleChangeResult, ScheduleFilter};

/// Exact filter for scheduled jobs. A job ID identifies a delivery, so another
/// destination for the same message has a different job ID.
#[derive(Clone, Copy)]
pub enum ScheduledSelector<'a> {
    /// Unique delivery ID returned by staging.
    Job(Uuid),
    /// Exact wire message name.
    Contract(&'a str),
    /// Exact original `saga-id` header.
    Saga(&'a str),
}

/// A booking's immutable identity and current due time, without its body.
#[derive(Debug)]
pub struct ScheduledJob {
    sequence: i64,
    id: Uuid,
    message_id: Uuid,
    /// Tenant used when booking.
    pub tenant: String,
    /// Original wire message name.
    pub contract: String,
    /// Original saga identity, if present.
    pub saga: Option<String>,
    group_id: Option<String>,
    cancellable: bool,
    due_ms: i64,
}

impl FromRow<'_, SqliteRow> for ScheduledJob {
    fn from_row(row: &SqliteRow) -> Result<Self, sqlx::Error> {
        let uuid = |name: &str| {
            let value: &str = row.try_get(name)?;
            Uuid::parse_str(value).map_err(|source| sqlx::Error::ColumnDecode {
                index: name.into(),
                source: Box::new(source),
            })
        };
        Ok(Self {
            sequence: row.try_get("sequence")?,
            id: uuid("id")?,
            message_id: uuid("message_id")?,
            tenant: row.try_get("tenant")?,
            contract: row.try_get("contract")?,
            saga: row.try_get("saga")?,
            group_id: row.try_get("scheduled_group")?,
            cancellable: row.try_get("cancellable")?,
            due_ms: row.try_get("available_at")?,
        })
    }
}

impl ScheduledJob {
    /// Exact booking group, absent for legacy and oversized groups.
    pub fn group_id(&self) -> Option<&str> {
        self.group_id.as_deref()
    }

    /// Future at the page snapshot. A subsequent filtered change rechecks this.
    pub fn cancellable(&self) -> bool {
        self.cancellable
    }

    /// Unique delivery ID.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// Original message ID.
    pub fn message_id(&self) -> Uuid {
        self.message_id
    }

    /// The current UTC due time.
    pub fn due_at(&self) -> Result<DateTime<Utc>, Error> {
        DateTime::from_timestamp_millis(self.due_ms)
            .ok_or(Error::Invalid("invalid stored due time"))
    }
}

/// Cursor for the same scope and selector, ordered by due time and insertion.
#[derive(Clone, Copy, Debug)]
pub struct ScheduledCursor {
    due_ms: i64,
    sequence: i64,
}

/// A bounded page of scheduled deliveries and the count before pagination.
pub struct ScheduledPage {
    /// Bookings matching this page, sorted by due time and insertion.
    pub jobs: Vec<ScheduledJob>,
    /// Count of all matching bookings at the time of the read.
    pub total: i64,
    /// Available if further bookings matched at the time of the read.
    pub next: Option<ScheduledCursor>,
}

/// Administrative access to explicit bookings in one trusted SQLite binding.
pub struct Schedule<'a> {
    store: &'a Store,
    tenant: &'a str,
    destination: &'a str,
    kind: DeliveryKind,
}

impl Store {
    /// Selects a trusted tenant, destination and delivery kind. The caller
    /// must authorize inspection, cancellation and rescheduling separately.
    pub fn schedule<'a>(
        &'a self,
        tenant: &'a str,
        destination: &'a str,
        kind: DeliveryKind,
    ) -> Result<Schedule<'a>, Error> {
        validate_tenant(tenant)?;
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid destination"))?;
        Ok(Schedule {
            store: self,
            tenant,
            destination,
            kind,
        })
    }
}

impl Schedule<'_> {
    /// Reads the next page after `cursor`. Eligibility and the optional
    /// selector are applied before paging; totals use the same read snapshot.
    pub async fn page(
        &self,
        selector: Option<ScheduledSelector<'_>>,
        cursor: Option<ScheduledCursor>,
        limit: u16,
    ) -> Result<ScheduledPage, Error> {
        self.read_page(selector, &ScheduleFilter::default(), cursor, limit)
            .await
    }

    /// Intersects all criteria before counting and paging in this trusted binding.
    pub async fn page_matching(
        &self,
        filter: &ScheduleFilter<'_>,
        cursor: Option<ScheduledCursor>,
        limit: u16,
    ) -> Result<ScheduledPage, Error> {
        filter.validate()?;
        self.read_page(None, filter, cursor, limit).await
    }

    async fn read_page(
        &self,
        selector: Option<ScheduledSelector<'_>>,
        filter: &ScheduleFilter<'_>,
        cursor: Option<ScheduledCursor>,
        limit: u16,
    ) -> Result<ScheduledPage, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid("invalid schedule page size"));
        }
        let mut tx = self.store.pool.begin().await?;
        let mut count = QueryBuilder::new("SELECT COUNT(*) FROM raddle_jobs");
        self.restrict(&mut count, selector);
        filter.apply(&mut count);
        let total = count.build_query_scalar().fetch_one(&mut *tx).await?;

        let mut page = QueryBuilder::new(
            "SELECT sequence,id,message_id,tenant,scheduled_contract AS contract,scheduled_saga AS saga,
             scheduled_group,available_at,available_at > ",
        );
        page.push_bind(Utc::now().timestamp_millis())
            .push(" AS cancellable FROM raddle_jobs");
        self.restrict(&mut page, selector);
        filter.apply(&mut page);
        if let Some(cursor) = cursor {
            page.push(" AND (available_at,sequence) > (")
                .push_bind(cursor.due_ms)
                .push(",")
                .push_bind(cursor.sequence)
                .push(")");
        }
        page.push(" ORDER BY available_at,sequence LIMIT ")
            .push_bind(i64::from(limit) + 1);
        let mut jobs: Vec<ScheduledJob> = page.build_query_as().fetch_all(&mut *tx).await?;
        tx.commit().await?;
        let mut next = None;
        if jobs.len() > usize::from(limit) {
            jobs.pop();
            next = jobs.last().map(|job| ScheduledCursor {
                due_ms: job.due_ms,
                sequence: job.sequence,
            });
        }
        Ok(ScheduledPage { jobs, total, next })
    }

    /// Returns booking counts by exact wire message name.
    pub async fn summarize(&self) -> Result<Vec<(String, i64)>, Error> {
        let mut query = QueryBuilder::new("SELECT scheduled_contract, COUNT(*) FROM raddle_jobs");
        self.restrict(&mut query, None);
        query.push(" GROUP BY scheduled_contract ORDER BY scheduled_contract");
        Ok(query.build_query_as().fetch_all(&self.store.pool).await?)
    }

    /// Removes all unclaimed bookings in this binding matching `selector`,
    /// independently of preview paging. Cancellation frees the booking key.
    /// Already promoted work is unchanged.
    pub async fn cancel(&self, selector: ScheduledSelector<'_>) -> Result<u64, Error> {
        let mut query = QueryBuilder::new("DELETE FROM raddle_jobs");
        self.restrict(&mut query, Some(selector));
        Ok(query
            .build()
            .execute(&self.store.pool)
            .await?
            .rows_affected())
    }

    /// Changes one unclaimed booking's due time. The original delivery and
    /// its producer identity remain intact. Returns false if it is no longer booked.
    pub async fn reschedule(&self, id: Uuid, due: DateTime<Utc>) -> Result<bool, Error> {
        let mut query = QueryBuilder::new("UPDATE raddle_jobs SET available_at=");
        query.push_bind(due.timestamp_millis());
        self.restrict(&mut query, Some(ScheduledSelector::Job(id)));
        Ok(query
            .build()
            .execute(&self.store.pool)
            .await?
            .rows_affected()
            == 1)
    }

    fn restrict<'q>(
        &'q self,
        query: &mut QueryBuilder<'q, Sqlite>,
        selector: Option<ScheduledSelector<'q>>,
    ) {
        query.push(" WHERE scheduled_contract IS NOT NULL AND status='ready' AND generation=0 AND tenant=")
            .push_bind(self.tenant)
            .push(" AND destination=").push_bind(self.destination)
            .push(" AND kind=").push_bind(self.kind.as_str());
        match selector {
            Some(ScheduledSelector::Job(id)) => query.push(" AND id=").push_bind(id.to_string()),
            Some(ScheduledSelector::Contract(contract)) => {
                query.push(" AND scheduled_contract=").push_bind(contract)
            }
            Some(ScheduledSelector::Saga(saga)) => {
                query.push(" AND scheduled_saga=").push_bind(saga)
            }
            None => query,
        };
    }
}
