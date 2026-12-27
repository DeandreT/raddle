//! Tenant-scoped metadata searches and archival of dead SQLite deliveries.

use chrono::{DateTime, Utc};
use raddle::SubscriptionName;
use sqlx::{QueryBuilder, Row, Sqlite};
use uuid::Uuid;

use crate::{Error, Store};

mod diagnostics;
mod operations;
pub use diagnostics::{Diagnostic, Fingerprint, GroupBy, GroupCount, TextMatch};
pub use operations::ReplayEntry;

const ENVELOPE: &str =
    "CASE WHEN json_valid(CAST(envelope AS TEXT)) THEN CAST(envelope AS TEXT) ELSE NULL END";
const SENT_AT: &str = "CAST(round(unixepoch(json_extract(CASE WHEN json_valid(CAST(envelope AS TEXT)) THEN CAST(envelope AS TEXT) ELSE NULL END, '$.created_at'),'subsec') * 1000) AS INTEGER)";

/// A bounded conjunction of exact filters on storage-native metadata.
#[derive(Default)]
pub struct Filter<'a> {
    /// Match the exact stored destination.
    pub destination: Option<&'a SubscriptionName>,
    /// Match the exact native wire contract.
    pub contract: Option<&'a SubscriptionName>,
    /// Match the native terminal failure code.
    pub failure_code: Option<&'a str>,
    /// Include only deliveries at or after this UTC time.
    pub from: Option<DateTime<Utc>>,
    /// Include only deliveries strictly before this UTC time.
    pub until: Option<DateTime<Utc>>,
    /// Which timestamp the range compares.
    pub range: RangeTime,
    /// Match every exact header name/value pair.
    pub headers: &'a [(&'a str, &'a str)],
    /// Match only these physical deliveries. An explicit empty batch matches none.
    pub deliveries: Option<&'a [Uuid]>,
    /// Match the replayable flag at the given time, without consulting quota.
    pub replayable_at: Option<(bool, DateTime<Utc>)>,
    /// Match the stored native failure fingerprint.
    pub fingerprint: Option<Fingerprint>,
    /// Match explicit operator-safe diagnostic text, when present.
    pub message: Option<TextMatch<'a>>,
}

/// The timestamp compared by a dead-letter filter.
#[derive(Clone, Copy, Default)]
pub enum RangeTime {
    /// Time of terminal failure, falling back to original send time.
    #[default]
    Failure,
    /// Original send time regardless of when the delivery failed.
    Sent,
}

/// Select the active dead letters or the archive.
#[derive(Clone, Copy)]
pub enum Collection {
    /// Currently dead and visible to ordinary replay.
    Active,
    /// Retained in the archive, which must be restored before replay.
    Archived,
}

/// An opaque continuation position for the same tenant and filters.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cursor(i64);

/// Payload-free metadata for one exact physical delivery.
#[derive(Debug, Eq, PartialEq)]
pub struct Record {
    /// Native physical delivery UUID used for replay.
    pub delivery: Uuid,
    /// Original logical message UUID.
    pub message: Uuid,
    /// Configured destination.
    pub destination: String,
    /// Contract recorded in the original envelope, if readable.
    pub contract: Option<String>,
    /// Stored failure classification.
    pub failure_code: Option<String>,
    /// Stable application-defined diagnostic category, when available.
    pub diagnostic_category: Option<String>,
    /// Stable application-defined failure site, when available.
    pub diagnostic_site: Option<String>,
    /// Native fingerprint, absent on historical or unclassified failures.
    pub fingerprint: Option<Fingerprint>,
    /// Native failure time, or original sent time for a legacy delivery.
    pub failed_at: Option<DateTime<Utc>>,
    /// Eligible for ordinary replay at the time of the search, subject to admission capacity.
    pub replayable: bool,
}

/// Records and an exact count from the same read snapshot.
pub struct Page {
    /// Matching rows for this page.
    pub records: Vec<Record>,
    /// Total matches before applying the page cursor.
    pub total: u64,
    /// Continue after this position, if there are more rows.
    pub next: Option<Cursor>,
}

/// A grouped count of one native failure code.
pub struct FailureGroup {
    /// Terminal failure code or `None` for older unclassified rows.
    pub failure_code: Option<String>,
    /// Matching records with this code.
    pub count: u64,
}

impl Store {
    /// Searches the authorized tenant with a bounded stable page. Neither
    /// canonical envelope bytes nor header values are returned.
    pub async fn search_dead_letters(
        &self,
        tenant: &str,
        filter: &Filter<'_>,
        collection: Collection,
        after: Option<Cursor>,
        limit: u32,
        now: DateTime<Utc>,
    ) -> Result<Page, Error> {
        validate(tenant, filter, limit)?;
        let mut tx = self.pool.begin().await?;
        let mut count = QueryBuilder::new("SELECT count(*) FROM raddle_jobs");
        restrict(&mut count, tenant, filter, collection);
        let total: i64 = count.build_query_scalar().fetch_one(&mut *tx).await?;
        let mut rows = QueryBuilder::new(
            "SELECT id,message_id,destination,last_error,sequence,
            diagnostic_category,diagnostic_site,failure_fingerprint,",
        );
        rows.push(format!(
            "json_extract({ENVELOPE}, '$.contract') AS contract,COALESCE(failed_at,{SENT_AT}) AS failure_time,"
        ));
        rows.push("(archived_at IS NULL AND (expires_at IS NULL OR expires_at>")
            .push_bind(now.timestamp_millis())
            .push(")")
            .push(crate::grouping::REPLAY_COMPATIBLE)
            .push(") AS replayable FROM raddle_jobs");
        restrict(&mut rows, tenant, filter, collection);
        if let Some(after) = after {
            rows.push(" AND sequence>").push_bind(after.0);
        }
        rows.push(" ORDER BY sequence LIMIT ")
            .push_bind(i64::from(limit) + 1);
        let rows = rows.build().fetch_all(&mut *tx).await?;
        let next = if rows.len() > limit as usize {
            Some(Cursor(rows[limit as usize - 1].try_get("sequence")?))
        } else {
            None
        };
        let records = rows
            .into_iter()
            .take(limit as usize)
            .map(|row| {
                Ok(Record {
                    delivery: parse_id(row.try_get("id")?)?,
                    message: parse_id(row.try_get("message_id")?)?,
                    destination: row.try_get("destination")?,
                    contract: row.try_get("contract")?,
                    failure_code: row.try_get("last_error")?,
                    diagnostic_category: row.try_get("diagnostic_category")?,
                    diagnostic_site: row.try_get("diagnostic_site")?,
                    fingerprint: row
                        .try_get::<Option<Vec<u8>>, _>("failure_fingerprint")?
                        .map(|bytes| {
                            bytes
                                .try_into()
                                .map(Fingerprint)
                                .map_err(|_| Error::Invalid("invalid failure fingerprint"))
                        })
                        .transpose()?,
                    failed_at: row
                        .try_get::<Option<i64>, _>("failure_time")?
                        .and_then(DateTime::from_timestamp_millis),
                    replayable: row.try_get("replayable")?,
                })
            })
            .collect::<Result<_, Error>>()?;
        tx.commit().await?;
        Ok(Page {
            records,
            total: total as u64,
            next,
        })
    }

    /// Counts this tenant's matching dead letters by native failure code,
    /// independently of any preview page.
    pub async fn summarize_dead_letters(
        &self,
        tenant: &str,
        filter: &Filter<'_>,
        collection: Collection,
    ) -> Result<Vec<FailureGroup>, Error> {
        validate(tenant, filter, 1)?;
        let mut query = QueryBuilder::new("SELECT last_error,count(*) FROM raddle_jobs");
        restrict(&mut query, tenant, filter, collection);
        let rows: Vec<(Option<String>, i64)> = query
            .push(" GROUP BY last_error ORDER BY last_error")
            .build_query_as()
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|(failure_code, count)| FailureGroup {
                failure_code,
                count: count as u64,
            })
            .collect())
    }

    /// Archives at most `limit` matching active dead letters (1–1000).
    /// The original bytes, dead custody and replay audits stay intact.
    pub async fn archive_dead_letters(
        &self,
        tenant: &str,
        filter: &Filter<'_>,
        limit: u32,
        now: DateTime<Utc>,
    ) -> Result<u64, Error> {
        self.change_archive(tenant, filter, Collection::Active, Some(now), limit)
            .await
    }

    /// Restores at most `limit` matching archive rows (1–1000).
    /// A restored delivery is still dead until explicitly replayed.
    pub async fn restore_dead_letters(
        &self,
        tenant: &str,
        filter: &Filter<'_>,
        limit: u32,
    ) -> Result<u64, Error> {
        self.change_archive(tenant, filter, Collection::Archived, None, limit)
            .await
    }

    async fn change_archive(
        &self,
        tenant: &str,
        filter: &Filter<'_>,
        collection: Collection,
        at: Option<DateTime<Utc>>,
        limit: u32,
    ) -> Result<u64, Error> {
        validate(tenant, filter, limit)?;
        let mut query = QueryBuilder::new("UPDATE raddle_jobs SET archived_at=");
        query
            .push_bind(at.map(|at| at.timestamp_millis()))
            .push(" WHERE sequence IN (SELECT sequence FROM raddle_jobs");
        restrict(&mut query, tenant, filter, collection);
        let result = query
            .push(" ORDER BY sequence LIMIT ")
            .push_bind(i64::from(limit))
            .push(")")
            .build()
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected())
    }
}

fn validate(tenant: &str, filter: &Filter<'_>, limit: u32) -> Result<(), Error> {
    validate_batch(tenant, limit)?;
    if filter.deliveries.is_some_and(|ids| ids.len() > 1000)
        || filter.headers.len() > 16
        || filter
            .headers
            .iter()
            .any(|(key, value)| key.is_empty() || key.len() > 128 || value.len() > 4096)
        || filter
            .failure_code
            .is_some_and(|code| code.is_empty() || code.len() > 128)
        || matches!(filter.message, Some(TextMatch::Exact(text) | TextMatch::Contains(text)) if text.is_empty() || text.len() > 1024)
        || matches!((filter.from, filter.until), (Some(from),Some(until)) if from >= until)
    {
        return Err(Error::Invalid("invalid dead letter selection"));
    }
    Ok(())
}

fn validate_batch(tenant: &str, limit: u32) -> Result<(), Error> {
    if tenant.trim().is_empty()
        || tenant.len() > 128
        || tenant.chars().any(char::is_control)
        || !(1..=1000).contains(&limit)
    {
        return Err(Error::Invalid("invalid dead letter selection"));
    }
    Ok(())
}

fn restrict<'a>(
    query: &mut QueryBuilder<'a, Sqlite>,
    tenant: &'a str,
    filter: &Filter<'a>,
    collection: Collection,
) {
    query
        .push(" WHERE status='dead' AND tenant=")
        .push_bind(tenant);
    query.push(match collection {
        Collection::Active => " AND archived_at IS NULL",
        Collection::Archived => " AND archived_at IS NOT NULL",
    });
    if let Some(destination) = filter.destination {
        query
            .push(" AND destination=")
            .push_bind(destination.as_str());
    }
    if let Some(contract) = filter.contract {
        query
            .push(format!(" AND json_extract({ENVELOPE},'$.contract')="))
            .push_bind(contract.as_str());
    }
    if let Some(code) = filter.failure_code {
        query.push(" AND last_error=").push_bind(code);
    }
    for (operator, bound) in [(">=", filter.from), ("<", filter.until)] {
        if let Some(bound) = bound {
            query.push(" AND ");
            match filter.range {
                RangeTime::Failure => query.push("COALESCE(failed_at,").push(SENT_AT).push(")"),
                RangeTime::Sent => query.push(SENT_AT),
            };
            query.push(operator).push_bind(bound.timestamp_millis());
        }
    }
    for &(key, value) in filter.headers {
        query.push(format!(" AND EXISTS(SELECT 1 FROM json_each({ENVELOPE}, '$.headers') WHERE type='text' AND key="))
            .push_bind(key).push(" AND value=").push_bind(value).push(")");
    }
    if let Some(ids) = filter.deliveries {
        if ids.is_empty() {
            query.push(" AND 0");
            return;
        }
        query.push(" AND id IN (");
        let mut values = query.separated(",");
        for id in ids {
            values.push_bind(id.to_string());
        }
        values.push_unseparated(")");
    }
    if let Some((replayable, now)) = filter.replayable_at {
        query
            .push(" AND (archived_at IS NULL AND (expires_at IS NULL OR expires_at>")
            .push_bind(now.timestamp_millis())
            .push(")")
            .push(crate::grouping::REPLAY_COMPATIBLE)
            .push(")=")
            .push_bind(replayable);
    }
    if let Some(fingerprint) = filter.fingerprint {
        query
            .push(" AND failure_fingerprint=")
            .push_bind(fingerprint.0.to_vec());
    }
    match filter.message {
        Some(TextMatch::Exact(text)) => {
            query.push(" AND diagnostic_message=").push_bind(text);
        }
        Some(TextMatch::Contains(text)) => {
            query
                .push(" AND instr(diagnostic_message,")
                .push_bind(text)
                .push(")>0");
        }
        None => {}
    }
}

fn parse_id(id: &str) -> Result<Uuid, Error> {
    Uuid::parse_str(id).map_err(|_| Error::Invalid("invalid dead letter identity"))
}
