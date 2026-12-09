use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use raddle::wire::{Codecs, Envelope};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use crate::saga::SAGA_TIMEOUT_SOURCE;
use crate::{Error, SagaTimeout, Store};

/// Selects a page of booked PostgreSQL saga wakeups in an authorized tenant.
pub struct ScheduledSagaTimeoutQuery<'a> {
    /// Stable saga type (`SagaState::NAME`).
    pub kind: &'a str,
    /// The saga's exact persisted business correlation key.
    pub correlation: &'a str,
    /// One-based page number.
    pub page: u32,
    /// Maximum rows per page, from 1 through 100.
    pub page_size: u32,
}

/// Metadata for a single booked wakeup; no message body or headers are returned.
#[derive(Debug, PartialEq, Eq)]
pub struct ScheduledSagaTimeout {
    /// Durable delivery ID, used to cancel this exact wakeup.
    pub id: Uuid,
    /// Authenticated tenant from the durable delivery.
    pub tenant: String,
    /// Stable saga type stored in the timeout envelope.
    pub kind: String,
    /// Saga correlation key stored in the timeout envelope.
    pub correlation: String,
    /// Registered local destination.
    pub destination: String,
    /// Earliest execution time.
    pub due: DateTime<Utc>,
}

/// A page and the count of all matching wakeups in the query's snapshot.
#[derive(Debug, PartialEq, Eq)]
pub struct ScheduledSagaTimeoutPage {
    /// Matching wakeups ordered by due time, then by durable insertion sequence.
    pub items: Vec<ScheduledSagaTimeout>,
    /// Count after the tenant, state and saga filters, before paging.
    pub total_count: u64,
}

fn decode_timeout(bytes: &[u8], message_id: Uuid, codecs: &Codecs) -> Option<SagaTimeout> {
    let envelope = Envelope::from_slice(bytes, Default::default()).ok()?;
    if envelope.id() != message_id {
        return None;
    }
    codecs.decode(&envelope).ok()
}

pub(super) fn valid_discard_audit(actor: &str, reason: &str) -> bool {
    [(actor, 128), (reason, 512)]
        .into_iter()
        .all(|(value, max)| {
            !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control)
        })
}

impl Store {
    /// Lists future, unowned, not-yet-attempted wakeups booked by saga scheduling.
    ///
    /// The caller independently authorizes `tenant`. Saga identity comes from
    /// the persisted timeout envelope, including wakeups written before this
    /// API existed. Superseded generations can still have booked deliveries;
    /// the query does not read live saga state or classify ordinary retries.
    /// Each page is an independent snapshot, with a two-second read budget.
    pub async fn scheduled_saga_timeouts(
        &self,
        tenant: &str,
        query: &ScheduledSagaTimeoutQuery<'_>,
    ) -> Result<ScheduledSagaTimeoutPage, Error> {
        if tenant.is_empty()
            || tenant.len() > 128
            || query.page == 0
            || !(1..=100).contains(&query.page_size)
            || raddle::SubscriptionName::try_new(query.kind).is_err()
            || query.correlation.is_empty()
            || query.correlation.len() > 256
        {
            return Err(Error::Invalid("invalid scheduled saga timeout query"));
        }
        tokio::time::timeout(
            Duration::from_secs(2),
            self.scheduled_saga_timeouts_inner(tenant, query),
        )
        .await
        .map_err(|_| Error::Database(sqlx::Error::PoolTimedOut))?
    }

    async fn scheduled_saga_timeouts_inner(
        &self,
        tenant: &str,
        query: &ScheduledSagaTimeoutQuery<'_>,
    ) -> Result<ScheduledSagaTimeoutPage, Error> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION READ ONLY")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *transaction)
            .await?;
        let mut rows = sqlx::query(
            "SELECT id,message_id,envelope,destination,available_at FROM raddle_jobs
             WHERE tenant=$1 AND source=$2 AND kind='local' AND status='ready'
               AND owner IS NULL AND lease_until IS NULL AND attempts=0
               AND available_at>statement_timestamp()
             ORDER BY available_at,sequence",
        )
        .bind(tenant)
        .bind(SAGA_TIMEOUT_SOURCE)
        .fetch(&mut *transaction);
        let codecs = Codecs::default();
        let offset = u64::from(query.page - 1) * u64::from(query.page_size);
        let mut items = Vec::new();
        let mut total_count = 0;
        while let Some(row) = rows.try_next().await? {
            let Some(timeout) = decode_timeout(
                row.try_get("envelope")?,
                row.try_get("message_id")?,
                &codecs,
            ) else {
                continue;
            };
            if timeout.kind == query.kind && timeout.correlation == query.correlation {
                if total_count >= offset && items.len() < query.page_size as usize {
                    items.push(ScheduledSagaTimeout {
                        id: row.try_get("id")?,
                        tenant: tenant.to_owned(),
                        kind: timeout.kind,
                        correlation: timeout.correlation,
                        destination: row.try_get("destination")?,
                        due: row.try_get("available_at")?,
                    });
                }
                total_count += 1;
            }
        }
        drop(rows);
        transaction.commit().await?;
        Ok(ScheduledSagaTimeoutPage { items, total_count })
    }

    /// Cancels one future, unowned, not-yet-attempted saga wakeup and audits it.
    ///
    /// The caller independently authorizes `tenant`. A missing, ineligible, or
    /// locked delivery returns `false`. Cancellation retains a terminal custody
    /// row to prevent duplicate admission. It removes only this delivery from
    /// execution, without changing the saga's state, deadline, or generation.
    /// As with other operator mutations, a transport error at commit can leave
    /// an uncertain outcome.
    pub async fn cancel_scheduled_saga_timeout(
        &self,
        tenant: &str,
        id: Uuid,
        actor: &str,
        reason: &str,
    ) -> Result<bool, Error> {
        if id.is_nil()
            || tenant.is_empty()
            || tenant.len() > 128
            || !valid_discard_audit(actor, reason)
        {
            return Err(Error::Invalid(
                "invalid scheduled saga timeout cancellation",
            ));
        }
        let mut transaction = self.begin_scheduled_mutation().await?;
        let row = sqlx::query(
            "SELECT message_id,envelope FROM raddle_jobs
             WHERE tenant=$1 AND source=$2 AND id=$3 AND kind='local' AND status='ready'
               AND owner IS NULL AND lease_until IS NULL AND attempts=0
               AND available_at>statement_timestamp()
             FOR UPDATE SKIP LOCKED",
        )
        .bind(tenant)
        .bind(SAGA_TIMEOUT_SOURCE)
        .bind(id)
        .fetch_optional(&mut *transaction)
        .await?;
        let Some(row) = row else {
            return Ok(false);
        };
        if decode_timeout(
            row.try_get("envelope")?,
            row.try_get("message_id")?,
            &Codecs::default(),
        )
        .is_none()
        {
            return Ok(false);
        }
        // The lock keeps the worker from claiming the row between the selection
        // and update. Recheck the clock in case the booking became due meanwhile.
        let changed = sqlx::query(
            "WITH canceled AS (
                 UPDATE raddle_jobs SET status='discarded'
                 WHERE id=$1 AND available_at>clock_timestamp() RETURNING id
             )
             INSERT INTO raddle_discard_audit(job_id,actor,reason,discarded_at)
             SELECT id,$2,$3,clock_timestamp() FROM canceled",
        )
        .bind(id)
        .bind(actor)
        .bind(reason)
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(changed.rows_affected() == 1)
    }

    pub(super) async fn begin_scheduled_mutation(
        &self,
    ) -> Result<Transaction<'static, Postgres>, Error> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *transaction)
            .await?;
        Ok(transaction)
    }
}
