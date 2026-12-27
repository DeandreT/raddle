use std::{future::Future, time::Duration};

use raddle::wire::Envelope;
use raddle_postgres::Store;
use tokio::time::timeout;

use crate::{
    AckBatch, AckDisposition, Connection, DeadLetterDiagnostics, Error, NativeAckOptions,
    NativeAckReceiver, PostgresRecoveryBinding, Publisher, Source, connection,
};

const DEFAULT_QUEUE: &str = "wolverine-dead-letter-queue";
const ROUTE: &str = "dead-letter";

/// Optional transport-wide default for normal, application-managed error queues.
#[derive(Default)]
pub struct DeadLetterDefaults {
    /// Explicit default queue, used as given when there is no endpoint override.
    pub queue: Option<String>,
    /// Prefix for the built-in default only. Explicit names are never prefixed.
    pub system_queue_prefix: Option<String>,
}

/// The terminal disposition configured for an ordinary queue or subscription.
pub enum FailedDeliveryMode {
    /// Inline handling: move the original to its source's native dead-letter subqueue.
    Inline,
    /// Publish to a configured normal error queue, then complete the original.
    Managed {
        /// Endpoint override. `None` uses the transport or built-in default.
        queue: Option<String>,
    },
    /// Disable broker dead-letter publication and retain failure in the ordinary Store.
    Disabled {
        /// Migrated local PostgreSQL Store.
        store: Store,
        /// Trusted identity and operator replay destination, configured at startup.
        binding: PostgresRecoveryBinding,
    },
}

/// Sanitized information about a terminal handler failure.
#[derive(Clone, Debug)]
pub struct FailedDelivery {
    /// Exception type (also used as native dead-letter reason).
    pub exception_type: String,
    /// Exception message (also used as native dead-letter description).
    pub exception_message: String,
    /// Optional redacted stack.
    pub exception_stack: Option<String>,
}

impl FailedDelivery {
    pub(crate) fn diagnostics<'a>(&'a self, source: &'a str) -> DeadLetterDiagnostics<'a> {
        DeadLetterDiagnostics {
            exception_type: &self.exception_type,
            exception_message: &self.exception_message,
            exception_stack: self.exception_stack.as_deref(),
            original_destination: source,
        }
    }
}

enum Terminal {
    Inline,
    Managed(Publisher),
    Store {
        store: Store,
        binding: PostgresRecoveryBinding,
    },
}

/// Ordinary native-ack processing with a configured terminal disposition.
pub struct FailedDeliveryReceiver {
    receiver: NativeAckReceiver,
    terminal: Terminal,
    source: String,
    operation_timeout: Duration,
}

impl Connection {
    /// Opens one ordinary receiver with opt-in terminal handling. Configured
    /// entities already exist; this never scans or provisions broker topology.
    pub async fn failed_delivery_receiver(
        &self,
        source: Source,
        options: NativeAckOptions,
        mode: FailedDeliveryMode,
        defaults: DeadLetterDefaults,
    ) -> Result<FailedDeliveryReceiver, Error> {
        let source_name = match &source {
            Source::Queue(queue) => queue.clone(),
            Source::Subscription {
                topic,
                subscription,
            } => {
                format!("{topic}/Subscriptions/{subscription}")
            }
            _ => {
                return Err(Error::Invalid(
                    "failed delivery policy requires a primary source",
                ));
            }
        };
        let operation_timeout = options.operation_timeout;
        let receiver = self.native_ack_receiver(source, options).await?;
        let terminal = match mode {
            FailedDeliveryMode::Inline => Ok(Terminal::Inline),
            FailedDeliveryMode::Managed { queue } => {
                let queue = queue.or(defaults.queue).unwrap_or_else(|| {
                    defaults.system_queue_prefix.map_or_else(
                        || DEFAULT_QUEUE.to_owned(),
                        |prefix| format!("{prefix}.{DEFAULT_QUEUE}"),
                    )
                });
                if connection::validate_entity(&queue).is_err()
                    || source_name.eq_ignore_ascii_case(&queue)
                {
                    Err(Error::Invalid("invalid managed dead-letter queue"))
                } else {
                    timeout(operation_timeout, self.publisher([(ROUTE.into(), queue)]))
                        .await
                        .map_err(|_| Error::Service)
                        .and_then(|result| result)
                        .map(Terminal::Managed)
                }
            }
            FailedDeliveryMode::Disabled { store, binding } => {
                Ok(Terminal::Store { store, binding })
            }
        };
        match terminal {
            Ok(terminal) => Ok(FailedDeliveryReceiver {
                receiver,
                terminal,
                source: source_name,
                operation_timeout,
            }),
            Err(error) => {
                let _ = receiver.close().await;
                Err(error)
            }
        }
    }
}

impl FailedDeliveryReceiver {
    /// Runs the ordinary bounded native-ack handler. A successful handler
    /// confirms completion; a terminal failure takes the configured route.
    /// An unconfirmed publication or Store write leaves the original unsettled.
    /// If a copied message was confirmed but original completion is uncertain,
    /// the broker may redeliver; this does not promise physical uniqueness.
    pub async fn process_batch<H, F, S>(&mut self, stop: S, handle: H) -> Result<AckBatch, Error>
    where
        H: Fn(Envelope) -> F + Send + Sync,
        F: Future<Output = Result<(), FailedDelivery>> + Send,
        S: Future<Output = ()> + Send,
    {
        let terminal = &self.terminal;
        let source = &self.source;
        let operation_timeout = self.operation_timeout;
        let handle = &handle;
        self.receiver
            .process_batch(stop, |original| async move {
                let Err(failure) = handle(original.clone()).await else {
                    return AckDisposition::Complete;
                };
                let diagnostics = failure.diagnostics(source);
                if diagnostics.validate().is_err() {
                    return AckDisposition::Leave;
                }
                let confirmed = match terminal {
                    Terminal::Inline => {
                        return AckDisposition::DeadLetterWithDiagnostics {
                            failure,
                            original_destination: source.clone(),
                        };
                    }
                    Terminal::Managed(publisher) => matches!(
                        timeout(
                            operation_timeout,
                            publisher.publish_failed_original(ROUTE, &original, &diagnostics)
                        )
                        .await,
                        Ok(Ok(())),
                    ),
                    Terminal::Store { store, binding } => {
                        // Store records its own admission time. A new wall clock
                        // stamp on redelivery would conflict after a lost Complete.
                        let properties = diagnostics.stable_properties().collect();
                        matches!(
                            timeout(
                                operation_timeout,
                                store.recover_dead_letter(
                                    &binding.source,
                                    &binding.tenant,
                                    &binding.destination,
                                    &original,
                                    &properties,
                                )
                            )
                            .await,
                            Ok(Ok(_)),
                        )
                    }
                };
                if confirmed {
                    AckDisposition::Complete
                } else {
                    AckDisposition::Leave
                }
            })
            .await
    }

    /// Closes the receiver and any configured publisher within the operation bound.
    pub async fn close(self) -> Result<(), Error> {
        let Self {
            receiver,
            terminal,
            operation_timeout,
            ..
        } = self;
        let (received, sent) = tokio::join!(receiver.close(), async move {
            match terminal {
                Terminal::Managed(publisher) => timeout(operation_timeout, publisher.close())
                    .await
                    .map_err(|_| Error::Service)?,
                _ => Ok(()),
            }
        });
        received.and(sent)
    }
}
