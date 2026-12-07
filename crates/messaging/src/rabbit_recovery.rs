use std::sync::Arc;
use std::time::Duration;

use raddle_host::{Host, HostError, PanicPolicy, RestartPolicy, ServiceFailure};
use raddle_postgres::Store;
use raddle_rabbitmq::{
    Connection, Error, PostgresRecoveryBinding, PostgresRecoveryError, RecoveryOutcome,
};

const DEFAULT_QUEUE: &str = "wolverine-dead-letter-queue";
const OPERATION: Duration = Duration::from_secs(5);
const RECEIVE: Duration = Duration::from_secs(1);

/// Registers opt-in recovery of one existing RabbitMQ dead-letter queue into
/// the ordinary PostgreSQL Store. `None` selects `wolverine-dead-letter-queue`;
/// an explicit queue replaces the default for this registration. To drain
/// multiple queues, register each with its own name and trusted binding.
///
/// Only the recovery channel opens on Host startup. The connection, broker
/// topology, migrated Store and ungrouped local replay destination are supplied
/// by the application. A failed or uncertain transfer keeps the receipt eligible
/// for redelivery. Malformed originals and conflicting identities fail visibly.
/// Allow 16 seconds of Host shutdown grace for the bounded active step and close.
pub fn attach_rabbit_dead_letter_recovery(
    host: &mut Host,
    service_name: &str,
    connection: Connection,
    store: Store,
    binding: PostgresRecoveryBinding,
    queue: Option<&str>,
) -> Result<(), HostError> {
    let queue: Arc<str> = queue.unwrap_or(DEFAULT_QUEUE).into();
    let policy = RestartPolicy::new(
        5,
        Duration::from_millis(250),
        Duration::from_secs(4),
        PanicPolicy::FailFast,
    )?;
    let binding = Arc::new(binding);
    host.external_service(service_name, policy, move |context| {
        let (connection, store, binding, queue) = (
            connection.clone(),
            store.clone(),
            binding.clone(),
            queue.clone(),
        );
        async move {
            let mut recovery = connection
                .postgres_dead_letter_recovery(
                    &queue,
                    OPERATION,
                    store,
                    PostgresRecoveryBinding {
                        source: binding.source.clone(),
                        tenant: binding.tenant.clone(),
                        destination: binding.destination.clone(),
                    },
                )
                .await
                .map_err(classify)?;
            context.set_ready(true);
            let shutdown = context.shutdown();
            let result = loop {
                if *shutdown.borrow() {
                    break Ok(());
                }
                match recovery.recover_one(RECEIVE).await {
                    Ok(None | Some(RecoveryOutcome::AcknowledgementSent)) => {}
                    Ok(Some(RecoveryOutcome::SinkError(
                        PostgresRecoveryError::Wire(_)
                        | PostgresRecoveryError::Store(
                            raddle_postgres::Error::Invalid(_)
                            | raddle_postgres::Error::IdentityConflict
                            | raddle_postgres::Error::Wire(_),
                        ),
                    ))) => break Err(ServiceFailure::Permanent),
                    Ok(Some(_)) => break Err(ServiceFailure::Transient),
                    Err(error) => break Err(classify(error)),
                }
            };
            context.set_ready(false);
            let closed = recovery.close().await.map_err(classify);
            result.and(closed)
        }
    })
}

fn classify(error: Error) -> ServiceFailure {
    match error {
        Error::Invalid(_) => ServiceFailure::Permanent,
        _ => ServiceFailure::Transient,
    }
}
