use std::collections::BTreeMap;
use std::time::Duration;

use lapin::types::{AMQPValue, FieldTable, ShortString};
use raddle::wire::WireError;
use raddle_postgres::Store;

use crate::{Connection, DeadLetterRecovery, Error, NativeProperties, RecoveryOutcome};

/// Configured custody and local replay scope for one native RabbitMQ DLQ.
pub struct PostgresRecoveryBinding {
    /// Stable, distinct ingress alias for this broker failure stream.
    pub source: String,
    /// Trusted tenant for originals in this queue.
    pub tenant: String,
    /// Configured ordinary local worker destination eligible for operator replay.
    pub destination: String,
}

/// A bounded step can refuse malformed native input or unconfirmed store custody.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresRecoveryError {
    /// Native body cannot be recovered as a canonical Raddle original.
    #[error("invalid canonical dead letter")]
    Wire(#[from] WireError),
    /// The ordinary durable failure store did not confirm custody.
    #[error("PostgreSQL dead-letter custody unconfirmed")]
    Store(#[from] raddle_postgres::Error),
}

/// Recovery from one already-provisioned native DLQ into the ordinary job store.
pub struct PostgresDeadLetterRecovery {
    recovery: DeadLetterRecovery,
    store: Store,
    binding: PostgresRecoveryBinding,
}

impl Connection {
    /// Binds an existing native DLQ to the migrated store and a configured
    /// tenant and ungrouped local destination. Use the same binding on reopen.
    /// Native properties are retained as diagnostics, not authorization data.
    pub async fn postgres_dead_letter_recovery(
        &self,
        queue: &str,
        operation_timeout: Duration,
        store: Store,
        binding: PostgresRecoveryBinding,
    ) -> Result<PostgresDeadLetterRecovery, Error> {
        Ok(PostgresDeadLetterRecovery {
            recovery: self.dead_letter_recovery(queue, operation_timeout).await?,
            store,
            binding,
        })
    }
}

impl PostgresDeadLetterRecovery {
    /// Moves at most one canonical original into the durable error store,
    /// then submits an individual DLQ receipt ACK. An uncertain database
    /// result is unsettled; a repeat converges on the same durable job.
    pub async fn recover_one(
        &mut self,
        max_wait: Duration,
    ) -> Result<Option<RecoveryOutcome<PostgresRecoveryError>>, Error> {
        let store = &self.store;
        let binding = &self.binding;
        self.recovery
            .recover_one(max_wait, async |message| {
                let (_, properties) = message.native()?;
                let envelope = message.decode()?;
                store
                    .recover_dead_letter(
                        &binding.source,
                        &binding.tenant,
                        &binding.destination,
                        &envelope,
                        &failure_diagnostics(properties),
                    )
                    .await?;
                #[cfg(test)]
                tests::pause_after_commit(message).await;
                Ok(())
            })
            .await
    }

    /// Moves at most one Wolverine `InteropFriendly` dead-letter copy into the
    /// durable error store using `codec`, preserving flat Wolverine diagnostic
    /// headers and `x-death[0]` metadata before submitting individual ACK.
    #[cfg(feature = "wolverine-interop")]
    pub async fn recover_one_wolverine(
        &mut self,
        max_wait: Duration,
        codec: &crate::wolverine::WolverineRabbitMqCodec,
    ) -> Result<Option<RecoveryOutcome<PostgresRecoveryError>>, Error> {
        let store = &self.store;
        let binding = &self.binding;
        self.recovery
            .recover_one(max_wait, async |message| {
                let (_, properties) = message.native_interop()?;
                let decoded = codec
                    .decode_held(message, None, None)
                    .map_err(|_| WireError::Invalid("invalid wolverine dead letter"))?;
                let raddle_serialization::wolverine::WolverineDecoded::Message(wolverine_env) =
                    decoded
                else {
                    return Err(PostgresRecoveryError::Wire(WireError::Invalid(
                        "non-message wolverine dead letter",
                    )));
                };
                let mut diagnostics = failure_diagnostics(properties);
                if let Some(dlq) = &wolverine_env.metadata.dlq {
                    if let Some(v) = &dlq.exception_type {
                        diagnostics.insert("exception-type".into(), v.clone());
                    }
                    if let Some(v) = &dlq.exception_message {
                        diagnostics.insert("exception-message".into(), v.clone());
                    }
                    if let Some(v) = &dlq.exception_stack {
                        diagnostics.insert("exception-stack".into(), v.clone());
                    }
                    if let Some(ms) = dlq.failed_at_unix_ms {
                        diagnostics.insert("failed-at".into(), ms.to_string());
                    }
                    if let Some(v) = &dlq.original_destination {
                        diagnostics.insert("original-destination".into(), v.clone());
                    }
                }
                if wolverine_env.metadata.attempts > 0 {
                    diagnostics.insert(
                        "attempts".into(),
                        wolverine_env.metadata.attempts.to_string(),
                    );
                }
                store
                    .recover_dead_letter(
                        &binding.source,
                        &binding.tenant,
                        &binding.destination,
                        &wolverine_env.envelope,
                        &diagnostics,
                    )
                    .await?;
                #[cfg(test)]
                tests::pause_after_commit(message).await;
                Ok(())
            })
            .await
    }

    /// Closes only this bridge's consumer and channel.
    pub async fn close(self) -> Result<(), Error> {
        self.recovery.close().await
    }
}

fn failure_diagnostics(properties: &NativeProperties) -> BTreeMap<String, String> {
    let mut diagnostics = BTreeMap::new();
    if let Some(headers) = properties.headers() {
        if let Some(AMQPValue::FieldTable(failure)) = field(headers, "raddle-failure") {
            for key in [
                "exception-type",
                "exception-message",
                "exception-stack",
                "source-queue",
                "failed-at",
                "attempts",
            ] {
                if let Some(value) = field(failure, key).and_then(diagnostic_value) {
                    diagnostics.insert(key.into(), value);
                }
            }
        }
        if let Some(AMQPValue::FieldArray(deaths)) = field(headers, "x-death")
            && let Some(AMQPValue::FieldTable(death)) = deaths.as_slice().first()
        {
            for (key, diagnostic) in [
                ("queue", "x-death-queue"),
                ("reason", "x-death-reason"),
                ("count", "x-death-count"),
            ] {
                if let Some(value) = field(death, key).and_then(diagnostic_value) {
                    diagnostics.insert(diagnostic.into(), value);
                }
            }
        }
    }
    diagnostics
}

fn field<'a>(table: &'a FieldTable, key: &str) -> Option<&'a AMQPValue> {
    table.inner().get(&ShortString::from(key))
}

fn diagnostic_value(value: &AMQPValue) -> Option<String> {
    match value {
        AMQPValue::ShortString(text) => Some(text.to_string()),
        AMQPValue::LongString(text) => Some(String::from_utf8_lossy(text.as_bytes()).into_owned()),
        AMQPValue::LongLongInt(number) => Some(number.to_string()),
        AMQPValue::LongInt(number) => Some(number.to_string()),
        AMQPValue::LongUInt(number) => Some(number.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
