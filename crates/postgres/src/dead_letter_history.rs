use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{FromRow, Postgres, QueryBuilder};
use uuid::Uuid;

use crate::{Error, Store};

/// Bounds and filters for a payload-free terminal failure history page.
pub struct DeadLetterHistoryQuery<'a> {
    /// Exclusive history sequence cursor; use zero for the first page.
    pub after: i64,
    /// Between 1 and 100 entries per page.
    pub limit: u32,
    /// Optional exact durable job identity.
    pub job_id: Option<Uuid>,
    /// Optional exact terminal classifier, independent of payload or error message.
    pub failure_group: Option<&'a str>,
}

/// One committed transition into dead-letter custody.
#[derive(Clone, Debug, FromRow, Serialize)]
#[non_exhaustive]
pub struct DeadLetterFailure {
    /// Durable history cursor, distinct from the live job sequence.
    pub sequence: i64,
    /// Delivery identity; a replay retains this identity.
    pub job_id: Uuid,
    /// Stable wire message identity.
    pub message_id: Uuid,
    /// Configured destination at failure.
    pub destination: String,
    /// Bounded terminal classifier; malformed or missing classifiers are unclassified.
    pub failure_group: String,
    /// PostgreSQL's wall clock at the terminal transition.
    pub failed_at: DateTime<Utc>,
    /// Delivery attempts in this failure episode.
    pub attempts: i32,
}

/// A bounded page of failure episodes ordered by the history sequence.
#[derive(Debug, Serialize)]
pub struct DeadLetterHistoryPage {
    /// Matching episodes in ascending sequence order.
    pub items: Vec<DeadLetterFailure>,
    /// Exclusive continuation cursor, present only when this snapshot has more matches.
    pub next_after: Option<i64>,
}

impl Store {
    /// Reads terminal failures within an independently authorized tenant.
    ///
    /// This history includes failures recorded since migration, even after the
    /// job has been replayed or discarded. It does not load envelopes or infer
    /// times for legacy dead letters. Exact filters are intersections.
    pub async fn dead_letter_history(
        &self,
        tenant: &str,
        filter: &DeadLetterHistoryQuery<'_>,
    ) -> Result<DeadLetterHistoryPage, Error> {
        if tenant.trim().is_empty()
            || tenant.len() > 128
            || tenant.chars().any(char::is_control)
            || filter.after < 0
            || !(1..=100).contains(&filter.limit)
            || filter
                .failure_group
                .is_some_and(|group| !valid_group(group))
        {
            return Err(Error::Invalid("invalid dead-letter history query"));
        }

        let mut transaction = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION READ ONLY")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *transaction)
            .await?;

        let mut query = QueryBuilder::<Postgres>::new(
            "SELECT sequence,job_id,message_id,destination,failure_group,failed_at,attempts
             FROM raddle_dead_letter_history WHERE tenant=",
        );
        query
            .push_bind(tenant)
            .push(" AND sequence>")
            .push_bind(filter.after);
        if let Some(job) = filter.job_id {
            query.push(" AND job_id=").push_bind(job);
        }
        if let Some(group) = filter.failure_group {
            query.push(" AND failure_group=").push_bind(group);
        }
        query
            .push(" ORDER BY sequence LIMIT ")
            .push_bind(i64::from(filter.limit) + 1);
        let mut items: Vec<DeadLetterFailure> =
            query.build_query_as().fetch_all(&mut *transaction).await?;
        transaction.commit().await?;

        let mut next_after = None;
        if items.len() > filter.limit as usize {
            items.pop();
            next_after = items.last().map(|item| item.sequence);
        }
        Ok(DeadLetterHistoryPage { items, next_after })
    }
}

pub(crate) fn valid_group(group: &str) -> bool {
    let mut bytes = group.bytes();
    group.len() <= 64
        && bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
        && bytes.all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        })
}

pub(crate) fn classifier(code: Option<&str>) -> &str {
    code.filter(|code| valid_group(code))
        .unwrap_or("unclassified")
}
