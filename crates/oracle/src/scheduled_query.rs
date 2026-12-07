use chrono::{DateTime, FixedOffset, Utc};
use oracle::sql_type::OracleType;
use raddle::SubscriptionName;
use uuid::Uuid;

use crate::{DeliveryKey, Error, Store, transaction, valid_tenant};

// Bookings from earlier releases already carry native JSON envelopes in this
// BLOB. Read metadata from those same bytes rather than requiring a backfill.
const CONTRACT: &str = "JSON_VALUE(envelope FORMAT JSON, '$.contract' RETURNING VARCHAR2(128))";
const SAGA: &str =
    "JSON_VALUE(envelope FORMAT JSON, '$.headers.\"saga-id\"' RETURNING VARCHAR2(4000 BYTE))";
const BINDING: &str =
    "tenant_key=:tenant AND destination_key=:destination AND lane='I' AND state='S'";
// The driver normally binds Rust strings as NVARCHAR2. Bind filters in the
// same character set as the extracted VARCHAR2 metadata.
const CONTRACT_BIND: OracleType = OracleType::Varchar2(128);
const SAGA_BIND: OracleType = OracleType::Varchar2(2048);

/// Optional exact wire metadata filters, intersected within the configured binding.
#[derive(Default)]
pub struct ScheduledFilter {
    /// Exact native wire contract, independently of its version.
    pub contract: Option<String>,
    /// Exact original `saga-id` metadata.
    pub saga: Option<String>,
}

/// Metadata for one scheduled Oracle incoming delivery, excluding the body.
pub struct ScheduledBooking {
    /// Tenant, destination and original message identity.
    pub key: DeliveryKey,
    /// Scheduled UTC execution time.
    pub due_at: DateTime<Utc>,
    /// Original native wire contract.
    pub contract: String,
    /// Original `saga-id`, if present.
    pub saga: Option<String>,
}

/// One page of current scheduled incoming deliveries.
pub struct ScheduledPage {
    /// Number of bookings matching the filter, independent of the page size.
    pub matched: u64,
    /// Bookings ordered by due time, then by message identity.
    pub bookings: Vec<ScheduledBooking>,
    /// Offset for the next page if one was present at the time of the read.
    pub next_offset: Option<u32>,
}

impl Store {
    /// Pages only bookings belonging to the authorized Oracle tenant and
    /// destination. Metadata filters apply before paging. Each call uses
    /// one Oracle read snapshot and does not hold it between pages.
    pub async fn scheduled_incoming_page(
        &self,
        tenant: String,
        destination: SubscriptionName,
        filter: ScheduledFilter,
        offset: u32,
        limit: u16,
    ) -> Result<ScheduledPage, Error> {
        validate(&tenant, &filter)?;
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid("invalid scheduled page size"));
        }
        self.run(move |connection| {
            let criteria = criteria();
            let sql = format!(
                "WITH matches AS (
                     SELECT message_id, scheduled_at, {CONTRACT} AS contract, {SAGA} AS saga
                     FROM raddle_custody WHERE {criteria}
                 ), totals AS (SELECT COUNT(*) AS matched FROM matches), entries AS (
                     SELECT message_id, scheduled_at, contract, saga
                     FROM matches ORDER BY scheduled_at, message_id
                     OFFSET :offset_rows ROWS FETCH NEXT :page_size ROWS ONLY
                 )
                 SELECT totals.matched, entries.message_id, entries.scheduled_at,
                        entries.contract, entries.saga
                 FROM totals LEFT JOIN entries ON 1=1
                 ORDER BY entries.scheduled_at, entries.message_id"
            );
            let tenant_bytes = tenant.as_bytes();
            let destination_bytes = destination.as_str().as_bytes();
            let limit = u32::from(limit);
            let mut rows = connection.query_as_named::<PageRow>(
                &sql,
                &[
                    ("tenant", &tenant_bytes),
                    ("destination", &destination_bytes),
                    ("contract", &(&filter.contract, &CONTRACT_BIND)),
                    ("saga", &(&filter.saga, &SAGA_BIND)),
                    ("offset_rows", &offset),
                    ("page_size", &limit),
                ],
            )?;
            let mut matched = 0;
            let mut bookings = Vec::new();
            for row in &mut rows {
                let (total, id, due, contract, saga) = row?;
                matched = total;
                if let Some(id) = id {
                    let id = Uuid::from_slice(&id).map_err(|_| Error::Custody)?;
                    let key = DeliveryKey::new(tenant.clone(), destination.clone(), id)?;
                    bookings.push(ScheduledBooking {
                        key,
                        due_at: due.ok_or(Error::Custody)?.to_utc(),
                        contract: contract.ok_or(Error::Custody)?,
                        saga,
                    });
                }
            }
            let next = offset.saturating_add(bookings.len() as u32);
            let next_offset = (!bookings.is_empty() && next > offset && u64::from(next) < matched)
                .then_some(next);
            Ok(ScheduledPage {
                matched,
                bookings,
                next_offset,
            })
        })
        .await
    }

    /// Counts all current bookings by exact wire contract in the authorized
    /// tenant and destination.
    pub async fn summarize_scheduled_incoming(
        &self,
        tenant: String,
        destination: SubscriptionName,
    ) -> Result<Vec<(String, u64)>, Error> {
        validate(&tenant, &ScheduledFilter::default())?;
        self.run(move |connection| {
            let sql = format!(
                "SELECT MIN(contract), COUNT(*) FROM (
                     SELECT {CONTRACT} AS contract FROM raddle_custody WHERE {BINDING}
                 ) GROUP BY RAWTOHEX(contract) ORDER BY RAWTOHEX(contract)"
            );
            let rows = connection.query_as_named(
                &sql,
                &[
                    ("tenant", &tenant.as_bytes()),
                    ("destination", &destination.as_str().as_bytes()),
                ],
            )?;
            Ok(rows.collect::<Result<_, _>>()?)
        })
        .await
    }

    /// Cancels every still-scheduled booking in the binding with the exact
    /// contract and/or saga. The filter must name at least one field. Returns
    /// committed transitions; on error the caller must recheck custody.
    pub async fn cancel_scheduled_matching(
        &self,
        tenant: String,
        destination: SubscriptionName,
        filter: ScheduledFilter,
    ) -> Result<u64, Error> {
        validate(&tenant, &filter)?;
        if filter.contract.is_none() && filter.saga.is_none() {
            return Err(Error::Invalid("scheduled cancellation requires a filter"));
        }
        self.run(move |connection| {
            transaction(connection, || {
                let sql = format!("DELETE FROM raddle_custody WHERE {}", criteria());
                let changed = connection.execute_named(
                    &sql,
                    &[
                        ("tenant", &tenant.as_bytes()),
                        ("destination", &destination.as_str().as_bytes()),
                        ("contract", &(&filter.contract, &CONTRACT_BIND)),
                        ("saga", &(&filter.saga, &SAGA_BIND)),
                    ],
                )?;
                Ok(changed.row_count()?)
            })
        })
        .await
    }
}

type PageRow = (
    u64,
    Option<Vec<u8>>,
    Option<DateTime<FixedOffset>>,
    Option<String>,
    Option<String>,
);

fn criteria() -> String {
    // Hex comparison is bounded for contracts. A valid saga ID can expand
    // beyond the SQL VARCHAR2 limit when hex-encoded; compare the full LOB
    // instead, independently of the session's linguistic comparison settings.
    format!(
        "{BINDING}
         AND (:contract IS NULL OR RAWTOHEX({CONTRACT})=RAWTOHEX(:contract))
         AND (:saga IS NULL OR (
             LENGTHB({SAGA})=LENGTHB(:saga)
             AND DBMS_LOB.COMPARE(TO_CLOB({SAGA}), TO_CLOB(:saga))=0
         ))"
    )
}

fn validate(tenant: &str, filter: &ScheduledFilter) -> Result<(), Error> {
    let bounded =
        |value: &str, max: usize| !value.is_empty() && value.len() <= max && !value.contains('\0');
    if !valid_tenant(tenant)
        || filter
            .contract
            .as_deref()
            .is_some_and(|value| !bounded(value, 128))
        || filter
            .saga
            .as_deref()
            .is_some_and(|value| !bounded(value, 2048))
    {
        return Err(Error::Invalid("invalid scheduled selection"));
    }
    Ok(())
}
