use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Meter};
use raddle::SubscriptionName;

use crate::{Error, Store};

#[derive(Clone)]
pub(crate) struct StoreMetrics {
    store: KeyValue,
    queue: Gauge<i64>,
    settlements: Counter<u64>,
}

impl Store {
    /// Enables metrics for this store and its subsequent clones. Use one
    /// stable, application-configured name per instrumented database/schema.
    ///
    /// Confirmed completion, retry scheduling and dead letters are recorded
    /// after ordinary fenced claim settlements. Broker confirmation, unconfirmed
    /// commits, stale claims, and maintenance sweeps do not increment the counter.
    pub fn with_metrics(mut self, meter: &Meter, name: &str) -> Result<Self, Error> {
        SubscriptionName::try_new(name)
            .map_err(|_| Error::Invalid("invalid metrics store name"))?;
        self.metrics = Some(StoreMetrics {
            store: KeyValue::new("store", name.to_owned()),
            queue: meter
                .i64_gauge("raddle.postgres.store.queue.messages")
                .with_description("Last sampled PostgreSQL inbox, outbox and scheduled depth")
                .with_unit("{delivery}")
                .build(),
            settlements: meter
                .u64_counter("raddle.postgres.store.settlements")
                .with_description("Confirmed PostgreSQL claim settlements")
                .with_unit("{delivery}")
                .build(),
        });
        Ok(self)
    }

    /// Samples whole-store inbox, outbox and scheduled depths together using
    /// PostgreSQL's clock. The application controls sampling frequency.
    /// A failed read does not publish a new sample.
    pub async fn sample_queue_metrics(&self) -> Result<(), Error> {
        let metrics = self
            .metrics
            .as_ref()
            .ok_or(Error::Invalid("store metrics are not enabled"))?;
        let (inbox, outbox, scheduled): (i64, i64, i64) =
            tokio::time::timeout(Duration::from_secs(2), async {
                let mut tx = self.pool.begin().await?;
                sqlx::query("SET TRANSACTION READ ONLY").execute(&mut *tx).await?;
                sqlx::query("SET LOCAL statement_timeout='2s'").execute(&mut *tx).await?;
                let depths = sqlx::query_as(
                    "WITH deliveries AS (
                         SELECT kind, status = 'ready' AND available_at > statement_timestamp() AS scheduled
                         FROM raddle_jobs WHERE status IN ('ready', 'active')
                     )
                     SELECT count(*) FILTER (WHERE NOT scheduled AND kind IN ('local', 'exclusive-inbox', 'leader-pinned-inbox')),
                            count(*) FILTER (WHERE NOT scheduled AND kind IN ('remote', 'same-store-queue')),
                            count(*) FILTER (WHERE scheduled)
                     FROM deliveries",
                )
                .fetch_one(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok::<_, sqlx::Error>(depths)
            })
            .await
            .map_err(|_| Error::Database(sqlx::Error::PoolTimedOut))??;
        for (queue, depth) in [
            ("inbox", inbox),
            ("outbox", outbox),
            ("scheduled", scheduled),
        ] {
            metrics.queue.record(
                depth,
                &[metrics.store.clone(), KeyValue::new("queue", queue)],
            );
        }
        Ok(())
    }
}

impl StoreMetrics {
    pub(crate) fn record_settlement(&self, outcome: &'static str) {
        self.settlements
            .add(1, &[self.store.clone(), KeyValue::new("outcome", outcome)]);
    }
}
