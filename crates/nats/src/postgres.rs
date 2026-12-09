use chrono::{DateTime, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_postgres::{Delivery, DeliveryKind, Store};
use uuid::Uuid;

use crate::jetstream::{publication_error, stream_name};
use crate::{Error, JetStream, PublishOptions, Receipt, ScheduleOptions, ScheduleResult};

/// The accepted custody for a scheduled send, before any due-time publication.
#[derive(Debug)]
#[non_exhaustive]
pub enum ScheduledSend {
    /// JetStream confirmed the native scheduling entry.
    Native(Receipt),
    /// PostgreSQL committed the future remote job. Inspect it by tenant and job ID.
    Postgres {
        /// Durable job ID, distinct from the original envelope ID.
        job_id: Uuid,
    },
}

/// A failure during eligibility/native publication or PostgreSQL custody.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresScheduleError {
    /// NATS did not return an accepted schedule or a definite fallback decision.
    #[error(transparent)]
    Nats(#[from] Error),
    /// PostgreSQL did not confirm the fallback transaction. Commit can be uncertain.
    #[error(transparent)]
    Postgres(#[from] raddle_postgres::Error),
}

/// One configured outbox alias pinned to its expected JetStream stream.
///
/// Recreate this binding with the same alias, subject and stream after restart.
/// The worker only accepts a publication acknowledged by the expected stream.
pub struct PostgresRoute {
    jetstream: JetStream,
    alias: String,
    stream: String,
}

impl PostgresRoute {
    /// Binds an existing JetStream alias to an expected stream without broker I/O.
    pub fn new(jetstream: JetStream, alias: &str, stream: &str) -> Result<Self, Error> {
        stream_name(stream)?;
        if !jetstream.core.routes.contains_key(alias) {
            return Err(Error::Invalid("unknown alias"));
        }
        Ok(Self {
            jetstream,
            alias: alias.into(),
            stream: stream.into(),
        })
    }

    /// Publishes on the bound alias with a broker-enforced expected stream.
    pub async fn send(&self, envelope: &Envelope) -> Result<Receipt, Error> {
        let receipt = self
            .jetstream
            .send(
                &self.alias,
                envelope,
                PublishOptions {
                    expected_stream: Some(self.stream.clone()),
                    ..PublishOptions::default()
                },
            )
            .await?;
        if receipt.stream != self.stream {
            return Err(Error::Uncertain);
        }
        Ok(receipt)
    }

    async fn verify_target(&self) -> Result<(), Error> {
        let subject = &self.jetstream.core.routes[&self.alias];
        let stream = tokio::time::timeout(
            self.jetstream.core.bounds.operation_timeout,
            self.jetstream.context.stream_by_subject(subject.as_str()),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(|_| Error::Uncertain)?;
        if stream != self.stream {
            return Err(Error::Drift);
        }
        Ok(())
    }
}

impl Transport for PostgresRoute {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if destination != self.alias {
            return Err(TransportError::Rejected);
        }
        self.send(envelope)
            .await
            .map(|_| ())
            .map_err(publication_error)
    }
}

/// Selects an explicit PostgreSQL fallback for application-scheduled JetStream sends.
///
/// The application supplies a migrated store and runs its normal
/// [`raddle_postgres::OutboxWorker`] with the matching [`PostgresRoute`].
pub struct PostgresScheduler {
    store: Store,
    source: String,
    tenant: String,
}

impl PostgresScheduler {
    /// Configures the trusted producer source and tenant of fallback jobs.
    pub fn new(
        store: Store,
        source: impl Into<String>,
        tenant: impl Into<String>,
    ) -> Result<Self, raddle_postgres::Error> {
        let source = source.into();
        let tenant = tenant.into();
        if source.is_empty() || source.len() > 128 || tenant.is_empty() || tenant.len() > 128 {
            return Err(raddle_postgres::Error::Invalid("invalid custody scope"));
        }
        Ok(Self {
            store,
            source,
            tenant,
        })
    }

    /// Schedules a send to a configured alias. Only a definite no-publish
    /// decision from JetStream permits a committed PostgreSQL fallback.
    ///
    /// This owns its fallback transaction. An uncertain native outcome is
    /// returned to the caller; reconcile it before switching delivery paths.
    pub async fn schedule(
        &self,
        route: &PostgresRoute,
        envelope: &Envelope,
        at: DateTime<Utc>,
        options: ScheduleOptions,
    ) -> Result<ScheduledSend, PostgresScheduleError> {
        if route
            .jetstream
            .dedup_scope()
            .is_some_and(|scope| scope.tenant != self.tenant)
        {
            return Err(Error::Invalid("JetStream scope does not match scheduler tenant").into());
        }
        let native = route
            .jetstream
            .schedule_with(&route.stream, &route.alias, envelope, at, options)
            .await;
        if matches!(native, Ok(ScheduleResult::RequiresDurableScheduler)) {
            route.verify_target().await?;
        }
        self.accept(native, &route.alias, envelope, at).await
    }

    async fn accept(
        &self,
        native: Result<ScheduleResult, Error>,
        alias: &str,
        envelope: &Envelope,
        at: DateTime<Utc>,
    ) -> Result<ScheduledSend, PostgresScheduleError> {
        match native? {
            ScheduleResult::Native(receipt) => Ok(ScheduledSend::Native(receipt)),
            ScheduleResult::RequiresDurableScheduler => {
                let mut scope = self.store.begin().await?;
                let delivery = Delivery::new(DeliveryKind::Remote, alias, at);
                let jobs = scope
                    .stage(&self.source, &self.tenant, envelope, &[delivery])
                    .await?;
                let [job_id] = jobs.as_slice() else {
                    return Err(raddle_postgres::Error::Invalid("expected one fallback job").into());
                };
                scope.commit(Utc::now()).await?;
                Ok(ScheduledSend::Postgres { job_id: *job_id })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use raddle::wire::{Envelope, WireMessage};
    use raddle_postgres::Store;

    use super::{PostgresScheduleError, PostgresScheduler};
    use crate::{Error, ScheduleResult};

    #[derive(serde::Serialize, serde::Deserialize)]
    struct Order;

    impl WireMessage for Order {
        const NAME: &'static str = "test.order";
        const VERSION: u32 = 1;
    }

    #[tokio::test]
    async fn an_uncertain_native_publish_result_cannot_enter_fallback()
    -> Result<(), Box<dyn std::error::Error>> {
        let pool =
            sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/unused")?;
        pool.close().await;
        let scheduler = PostgresScheduler::new(Store::new(pool), "application", "tenant")?;
        let envelope = Envelope::encode(&Order)?;
        let due = Utc::now() + chrono::TimeDelta::seconds(1);

        // Inject the result at the adapter boundary, with no wire fault or server.
        // If the code attempted fallback, the closed pool would return a DB error.
        assert!(matches!(
            scheduler
                .accept(Err(Error::Uncertain), "orders", &envelope, due)
                .await,
            Err(PostgresScheduleError::Nats(Error::Uncertain))
        ));
        assert!(matches!(
            scheduler
                .accept(Err(Error::Refused), "orders", &envelope, due)
                .await,
            Err(PostgresScheduleError::Nats(Error::Refused))
        ));
        assert!(matches!(
            scheduler
                .accept(
                    Ok(ScheduleResult::RequiresDurableScheduler),
                    "orders",
                    &envelope,
                    due
                )
                .await,
            Err(PostgresScheduleError::Postgres(_))
        ));
        Ok(())
    }
}
