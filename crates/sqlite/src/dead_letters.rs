//! Tenant-scoped metadata searches and archival of dead SQLite deliveries.

use chrono::{DateTime, Utc};
use raddle::SubscriptionName;
use sqlx::{QueryBuilder, Row, Sqlite};
use uuid::Uuid;

use crate::{Error, Store};

const ENVELOPE: &str =
    "CASE WHEN json_valid(CAST(envelope AS TEXT)) THEN CAST(envelope AS TEXT) ELSE NULL END";
const FAILED_AT: &str = "COALESCE(failed_at, CAST(round(unixepoch(json_extract(CASE WHEN json_valid(CAST(envelope AS TEXT)) THEN CAST(envelope AS TEXT) ELSE NULL END, '$.created_at'),'subsec') * 1000) AS INTEGER))";

/// A bounded conjunction of exact filters on storage-native metadata.
#[derive(Default)]
pub struct Filter<'a> {
    /// Match the exact stored destination.
    pub destination: Option<&'a SubscriptionName>,
    /// Match the exact native wire contract.
    pub contract: Option<&'a SubscriptionName>,
    /// Match the native terminal failure code.
    pub failure_code: Option<&'a str>,
    /// Include only failures at or after this UTC time.
    pub from: Option<DateTime<Utc>>,
    /// Include only failures strictly before this UTC time.
    pub until: Option<DateTime<Utc>>,
    /// Match every exact header name/value pair.
    pub headers: &'a [(&'a str, &'a str)],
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
        let mut rows = QueryBuilder::new("SELECT id,message_id,destination,last_error,sequence,");
        rows.push(format!(
            "json_extract({ENVELOPE}, '$.contract') AS contract,{FAILED_AT} AS failure_time,"
        ));
        rows.push("archived_at IS NULL AND (expires_at IS NULL OR expires_at>")
            .push_bind(now.timestamp_millis())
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
    if tenant.trim().is_empty()
        || tenant.len() > 128
        || tenant.chars().any(char::is_control)
        || !(1..=1000).contains(&limit)
        || filter.headers.len() > 16
        || filter
            .headers
            .iter()
            .any(|(key, value)| key.is_empty() || key.len() > 128 || value.len() > 4096)
        || filter
            .failure_code
            .is_some_and(|code| code.is_empty() || code.len() > 128)
        || matches!((filter.from, filter.until), (Some(from),Some(until)) if from >= until)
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
    if let Some(from) = filter.from {
        query
            .push(format!(" AND {FAILED_AT}>="))
            .push_bind(from.timestamp_millis());
    }
    if let Some(until) = filter.until {
        query
            .push(format!(" AND {FAILED_AT}<"))
            .push_bind(until.timestamp_millis());
    }
    for &(key, value) in filter.headers {
        query.push(format!(" AND EXISTS(SELECT 1 FROM json_each({ENVELOPE}, '$.headers') WHERE type='text' AND key="))
            .push_bind(key).push(" AND value=").push_bind(value).push(")");
    }
}

fn parse_id(id: &str) -> Result<Uuid, Error> {
    Uuid::parse_str(id).map_err(|_| Error::Invalid("invalid dead letter identity"))
}
