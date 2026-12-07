use std::time::Duration;

use raddle_host::{Host, HostError, RestartPolicy, ServiceFailure};
use raddle_postgres::Store;
use tokio::time::timeout;

use crate::{Connection, Error, HeldMessage, RecoveryOutcome, Source};

const OPERATION: Duration = Duration::from_secs(5);
const RECEIVE: Duration = Duration::from_secs(1);

/// Application-owned authority for recovery from one Service Bus dead-letter entity.
#[derive(Clone)]
pub struct PostgresRecoveryBinding {
    /// Stable distinct alias for the configured broker failure stream.
    pub source: String,
    /// Trusted tenant. Neither the envelope nor broker diagnostics may override it.
    pub tenant: String,
    /// Existing ungrouped local worker destination for operator replay.
    pub destination: String,
}

impl Connection {
    /// Registers opt-in recovery under the Host's external service lifecycle.
    /// Use `Source::Queue` for a designated managed error queue, or `DeadLetters`
    /// / `SubscriptionDeadLetters` for a native subqueue. Register each selected
    /// source independently and supply its own stable trusted binding.
    ///
    /// Only a fresh peek-lock link is opened. This does not change endpoint
    /// dead-letter policy or provision entities. Completion follows confirmed
    /// PostgreSQL custody. Unconfirmed operations leave the original eligible
    /// for redelivery. Allow 16 seconds of grace to finish a step and close.
    pub fn attach_postgres_dead_letter_recovery(
        &self,
        host: &mut Host,
        name: &str,
        policy: RestartPolicy,
        source: Source,
        store: Store,
        binding: PostgresRecoveryBinding,
    ) -> Result<(), HostError> {
        if matches!(source, Source::Subscription { .. }) {
            return Err(HostError::Invalid(
                "use the subscription dead-letter subqueue",
            ));
        }
        let connection = self.clone();
        host.external_service(name, policy, move |context| {
            let (connection, source, store, binding) = (
                connection.clone(),
                source.clone(),
                store.clone(),
                binding.clone(),
            );
            async move {
                let mut bridge = connection
                    .open_recovery(source, OPERATION)
                    .await
                    .map_err(classify)?;
                context.set_ready(true);
                let shutdown = context.shutdown();
                let result = loop {
                    if *shutdown.borrow() {
                        break Ok(());
                    }
                    let result = bridge
                        .recover_one(RECEIVE, async |message| {
                            persist(&store, &binding, message).await
                        })
                        .await;
                    match result {
                        Ok(None | Some(RecoveryOutcome::Recovered)) => {}
                        Ok(Some(RecoveryOutcome::SinkError(failure))) => break Err(failure),
                        Ok(Some(_)) => break Err(ServiceFailure::Transient),
                        Err(error) => break Err(classify(error)),
                    }
                };
                context.set_ready(false);
                let closed = bridge.close().await.map_err(classify);
                result.and(closed)
            }
        })
    }
}

async fn persist(
    store: &Store,
    binding: &PostgresRecoveryBinding,
    message: &HeldMessage,
) -> Result<(), ServiceFailure> {
    let envelope = message.decode().map_err(|_| ServiceFailure::Permanent)?;
    let native = message.dead_letter_metadata();
    let diagnostics = [
        ("dead-letter-reason", native.reason),
        ("dead-letter-description", native.description),
        ("exception-type", native.exception_type.or(native.reason)),
        (
            "exception-message",
            native.exception_message.or(native.description),
        ),
        ("exception-stack", native.exception_stack),
        ("failed-at", native.failed_at),
        ("original-destination", native.original_destination),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.map(|value| (key.into(), value.to_owned())))
    .collect();
    timeout(
        OPERATION,
        store.recover_dead_letter(
            &binding.source,
            &binding.tenant,
            &binding.destination,
            &envelope,
            &diagnostics,
        ),
    )
    .await
    .map_err(|_| ServiceFailure::Transient)?
    .map_err(|error| match error {
        raddle_postgres::Error::Invalid(_)
        | raddle_postgres::Error::Wire(_)
        | raddle_postgres::Error::IdentityConflict => ServiceFailure::Permanent,
        _ => ServiceFailure::Transient,
    })?;
    Ok(())
}

fn classify(error: Error) -> ServiceFailure {
    match error {
        Error::Invalid(_) => ServiceFailure::Permanent,
        _ => ServiceFailure::Transient,
    }
}
