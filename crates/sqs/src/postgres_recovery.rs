use std::time::Duration;

use aws_sdk_sqs::Client;
use raddle_host::{Host, HostError, RestartPolicy, ServiceFailure};
use raddle_postgres::Store;
use tokio::time::timeout;

use crate::{Delivery, Error, Queue, ReceiveSettings, Receiver, Timing};

const OPERATION: Duration = Duration::from_secs(5);

/// Trusted recovery and replay scope for one resolved SQS dead-letter queue.
#[derive(Clone)]
pub struct PostgresRecoveryBinding {
    /// Stable distinct alias for this account/queue failure stream.
    pub source: String,
    /// Trusted tenant. SQS attributes are never tenant authority.
    pub tenant: String,
    /// Existing ungrouped local worker destination for operator replay.
    pub destination: String,
}

/// Registers recovery of canonical originals from one existing SQS dead-letter
/// queue. Pass its resolved URL and originating client, not a global name
/// lookup; register each selected listener/redrive target in its own scope.
/// This works with preprovisioned redrive and managed error queues.
///
/// One receipt is held at a time and deleted only after confirmed PostgreSQL
/// custody. On uncertainty SQS visibility expires normally. This service does
/// not change redrive policy, publish retries, or inspect other accounts.
/// Allow 16 seconds of Host shutdown grace for a bounded active step.
pub fn attach_postgres_dead_letter_recovery(
    host: &mut Host,
    name: &str,
    policy: RestartPolicy,
    client: Client,
    queue: Queue,
    store: Store,
    binding: PostgresRecoveryBinding,
) -> Result<(), HostError> {
    let timing = Timing::new(OPERATION).map_err(|_| HostError::Invalid("invalid SQS deadline"))?;
    let settings = ReceiveSettings {
        timing,
        wait_seconds: 1,
        visibility_seconds: 20,
        batch_size: 1,
        max_in_flight: 1,
        delete_batch_size: 1,
        ..ReceiveSettings::default()
    };
    host.external_service(name, policy, move |context| {
        let (client, queue, store, binding, settings) = (
            client.clone(),
            queue.clone(),
            store.clone(),
            binding.clone(),
            settings.clone(),
        );
        async move {
            let mut receiver = Receiver::new(client, queue, settings).map_err(classify)?;
            context.set_ready(true);
            let shutdown = context.shutdown();
            while !*shutdown.borrow() {
                if let Some(mut delivery) = receiver.receive().await.map_err(classify)?.pop() {
                    persist(&store, &binding, &delivery).await?;
                    receiver.complete(&mut delivery).await.map_err(classify)?;
                }
            }
            context.set_ready(false);
            Ok(())
        }
    })
}

async fn persist(
    store: &Store,
    binding: &PostgresRecoveryBinding,
    delivery: &Delivery,
) -> Result<(), ServiceFailure> {
    let envelope = delivery.envelope().map_err(classify)?;
    let native = delivery.message().map_err(classify)?;
    let diagnostics = [
        "exception-type",
        "exception-message",
        "exception-stack",
        "failed-at",
        "original-destination",
        "attempts",
    ]
    .into_iter()
    .filter_map(|key| {
        native
            .attributes
            .get(key)
            .and_then(crate::Attribute::text)
            .or_else(|| envelope.headers().get(key).map(String::as_str))
            .map(|value| (key.into(), value.to_owned()))
    })
    .collect();
    timeout(
        OPERATION,
        store.recover_dead_letter(
            &binding.source,
            &binding.tenant,
            &binding.destination,
            envelope,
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
        Error::Configuration | Error::Mapping | Error::Rejected => ServiceFailure::Permanent,
        _ => ServiceFailure::Transient,
    }
}
