use std::borrow::Cow;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use azservicebus::receiver::DeadLetterOptions;
use azservicebus::{
    ServiceBusReceivedMessage, ServiceBusReceiver, ServiceBusReceiverOptions,
    ServiceBusRetryOptions, ServiceBusSessionReceiver, ServiceBusSessionReceiverOptions, SubQueue,
};
use azure_core::date::{self, OffsetDateTime};
use chrono::DateTime;
use fe2o3_amqp_types::{
    messaging::{MessageId, annotations::AnnotationKey},
    primitives::Value,
};
use raddle::wire::{Envelope, EnvelopeLimits, WireError, WireMessage};
#[cfg(feature = "wolverine-interop")]
use raddle_serialization::wolverine::{WolverineDecoded, WolverineEndpointBinding, WolverineError};
use tokio::time::{self, Instant};
use uuid::Uuid;

use crate::connection::{self, SharedClient};
use crate::{Connection, Error};

const EXCEPTION_TYPE: &str = "exception-type";
const EXCEPTION_MESSAGE: &str = "exception-message";
const EXCEPTION_STACK: &str = "exception-stack";
const FAILED_AT: &str = "failed-at";
const ORIGINAL_DESTINATION: &str = "original-destination";
const DEDUPLICATION_ID: &str = "deduplication-id";
const ENQUEUED_TIME: &str = "x-opt-enqueued-time";

/// A configured incoming entity; not obtained from untrusted message metadata.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Source {
    /// A primary queue.
    Queue(String),
    /// A named subscription under a topic.
    Subscription {
        /// Topic name.
        topic: String,
        /// Subscription name.
        subscription: String,
    },
    /// The dead-letter subqueue of an ordinary queue.
    DeadLetters(String),
    /// The dead-letter subqueue of a topic subscription.
    SubscriptionDeadLetters {
        /// Parent topic name.
        topic: String,
        /// Subscription name.
        subscription: String,
    },
}

enum Link {
    Ordinary(ServiceBusReceiver),
    Session(ServiceBusSessionReceiver),
}

pub(crate) enum SessionSelection<'a> {
    Named(&'a str),
    Next,
}

pub(crate) fn valid_session_id(id: &str) -> bool {
    !id.is_empty() && id.encode_utf16().count() <= 128
}

/// A live lock bound to one receiver. Decoding does not settle or discard it.
pub struct HeldMessage {
    #[cfg(feature = "wolverine-interop")]
    scope: crate::wolverine::Scope,
    owner: Uuid,
    message: ServiceBusReceivedMessage,
    settled: bool,
}

/// Sanitized diagnostics to preserve when transferring a failed delivery to the broker DLQ.
pub struct DeadLetterDiagnostics<'a> {
    /// Exception or failure class; also used as the broker's dead-letter reason.
    pub exception_type: &'a str,
    /// Explanation of the failure; also used as the broker's dead-letter description.
    pub exception_message: &'a str,
    /// Optional sanitized stack or call trace.
    pub exception_stack: Option<&'a str>,
    /// Application-configured source endpoint name.
    pub original_destination: &'a str,
}

impl DeadLetterDiagnostics<'_> {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.exception_type.is_empty()
            || self.exception_type.len() > 256
            || self.exception_message.len() > 4096
            || self.exception_stack.is_some_and(|stack| stack.len() > 8192)
            || self.original_destination.is_empty()
            || self.original_destination.len() > 260
        {
            return Err(Error::Invalid("invalid dead-letter diagnostics"));
        }
        Ok(())
    }

    pub(crate) fn stable_properties(&self) -> impl Iterator<Item = (String, String)> {
        [
            (EXCEPTION_TYPE, Some(self.exception_type)),
            (EXCEPTION_MESSAGE, Some(self.exception_message)),
            (EXCEPTION_STACK, self.exception_stack),
            (ORIGINAL_DESTINATION, Some(self.original_destination)),
        ]
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key.to_owned(), value.to_owned())))
    }

    pub(crate) fn properties(&self) -> impl Iterator<Item = (String, String)> {
        self.stable_properties().chain(std::iter::once((
            FAILED_AT.to_owned(),
            date::to_rfc3339(&OffsetDateTime::now_utc()),
        )))
    }
}

/// Borrowed broker-native failure metadata. Treat values as untrusted.
#[non_exhaustive]
pub struct DeadLetterMetadata<'a> {
    /// Reason set by either the application or the broker.
    pub reason: Option<&'a str>,
    /// Error description set by either the application or the broker.
    pub description: Option<&'a str>,
    /// Failure class recorded in application properties, when present.
    pub exception_type: Option<&'a str>,
    /// Failure message recorded in application properties, when present.
    pub exception_message: Option<&'a str>,
    /// Failure trace recorded in application properties, when present.
    pub exception_stack: Option<&'a str>,
    /// RFC 3339 timestamp recorded in application properties, when present.
    pub failed_at: Option<&'a str>,
    /// Source endpoint recorded in application properties, when present.
    pub original_destination: Option<&'a str>,
}

/// Automatic renewal window for one operation on an exclusively held session.
#[derive(Clone, Copy, Debug)]
pub struct SessionRenewal {
    /// Time between renewal attempts. Choose a value shorter than the broker lease.
    pub interval: Duration,
    /// Stop initiating renewal at this elapsed time. The current lease keeps running.
    pub maximum_duration: Duration,
}

impl HeldMessage {
    pub(crate) fn lock_deadline(&self) -> Option<Instant> {
        let remaining =
            Duration::try_from(self.message.locked_until()? - OffsetDateTime::now_utc()).ok()?;
        Instant::now().checked_add(remaining)
    }

    /// Validates the wire envelope without losing the lock on malformed input.
    pub fn decode(&self) -> Result<Envelope, WireError> {
        Envelope::from_slice(self.data_body()?, EnvelopeLimits::default())
    }

    /// Decodes ordinary Wolverine JSON under a caller-configured binding.
    ///
    /// The native `Subject`, `MessageId`, `ContentType` and `CorrelationId` are
    /// authoritative for wire projection. Correlation stays in the untrusted
    /// Wolverine metadata sidecar. On an ordinary primary queue a native group
    /// is sidecar data only. Session links cannot decode application JSON here.
    /// Decoding does not settle the broker lock.
    #[cfg(feature = "wolverine-interop")]
    pub fn decode_wolverine(
        &self,
        binding: &WolverineEndpointBinding,
    ) -> Result<WolverineDecoded, WolverineError> {
        let body = self.data_body().map_err(|_| WolverineError::Malformed)?;
        crate::wolverine::decode(&self.message, binding, self.scope, body)
    }

    /// Adapts a single native JSON data section to the caller-selected contract `M`.
    ///
    /// An AMQP UUID or a compact, hyphenated, braced, or parenthesized UUID
    /// string supplies the envelope ID. A nil UUID is rejected. Other IDs
    /// remain available through [`Self::native_message_id`] and are not stable
    /// envelope IDs: the adaptation generates a new UUID on every decode.
    ///
    /// Uses the broker enqueue annotation as `created_at` so redelivery does
    /// not change the timestamp. An absent annotation uses the Unix epoch;
    /// invalid annotations fail decoding. Sender creation time is ignored.
    ///
    /// Only the string application property `deduplication-id` is mapped to an
    /// envelope header. It supplies an application key, not trusted origin or
    /// routing. Use [`Self::decode`] for serialized Raddle envelopes.
    pub fn decode_native_json<M: WireMessage>(&self) -> Result<Envelope, WireError> {
        let body = self.data_body()?;
        if body.len() > EnvelopeLimits::default().max_bytes {
            return Err(WireError::Invalid("native JSON body exceeds byte limit"));
        }
        let message: M = serde_json::from_slice(body)?;
        let native = self.message.raw_amqp_message();
        let native_id = native
            .properties
            .as_ref()
            .and_then(|p| p.message_id.as_ref());
        let physical_id = match native_id {
            Some(MessageId::Uuid(id)) => Some(Uuid::from_bytes(*id.as_inner())),
            Some(MessageId::String(id)) => parse_native_uuid(id),
            _ => None,
        };
        let enqueued = native
            .message_annotations
            .as_ref()
            .and_then(|annotations| annotations.get(&ENQUEUED_TIME as &dyn AnnotationKey));
        let created_at = match enqueued {
            Some(Value::Timestamp(time)) => DateTime::from_timestamp_millis(time.milliseconds())
                .ok_or(WireError::Invalid("native enqueue time out of range"))?,
            Some(_) => return Err(WireError::Invalid("invalid native enqueue time")),
            None => DateTime::UNIX_EPOCH,
        };
        let envelope = Envelope::with_identity(
            physical_id.unwrap_or_else(Uuid::new_v4),
            created_at,
            &message,
        )?;
        match self.message.application_property_string(DEDUPLICATION_ID) {
            Some(id) => envelope.with_header(DEDUPLICATION_ID.into(), id.into()),
            None => Ok(envelope),
        }
    }

    /// The original bytes for a single AMQP data section, even when not a Raddle envelope.
    pub fn data_body(&self) -> Result<&[u8], WireError> {
        self.message
            .body()
            .map_err(|_| WireError::Invalid("unsupported AMQP body"))
    }

    /// Application-supplied native message identity, when present. Treat it as untrusted.
    pub fn native_message_id(&self) -> Option<Cow<'_, str>> {
        self.message.message_id()
    }

    /// The native broker delivery attempt, beginning at one when present.
    pub fn delivery_count(&self) -> Option<u32> {
        self.message.delivery_count()
    }

    /// Reads failure metadata independently of envelope decoding.
    pub fn dead_letter_metadata(&self) -> DeadLetterMetadata<'_> {
        DeadLetterMetadata {
            reason: self.message.dead_letter_reason(),
            description: self.message.dead_letter_error_description(),
            exception_type: self.message.application_property_string(EXCEPTION_TYPE),
            exception_message: self.message.application_property_string(EXCEPTION_MESSAGE),
            exception_stack: self.message.application_property_string(EXCEPTION_STACK),
            failed_at: self.message.application_property_string(FAILED_AT),
            original_destination: self
                .message
                .application_property_string(ORIGINAL_DESTINATION),
        }
    }

    /// Whether a broker-confirmed disposition already consumed this lock.
    pub fn is_settled(&self) -> bool {
        self.settled
    }
}

pub(super) fn parse_native_uuid(id: &str) -> Option<Uuid> {
    let id = id.trim();
    match id.as_bytes() {
        [b'(', inner @ .., b')'] if inner.len() == 36 => Uuid::try_parse_ascii(inner).ok(),
        id if matches!(id.len(), 32 | 36 | 38) => Uuid::try_parse_ascii(id).ok(),
        _ => None,
    }
}

/// Peek-lock receiver; callers commit custody before completing a held message.
pub struct Receiver {
    #[cfg(feature = "wolverine-interop")]
    primary_queue: bool,
    link: Link,
    owner: Uuid,
    _connection: SharedClient,
}

impl Receiver {
    pub(crate) fn use_single_attempts(&mut self, timeout: Duration) -> Result<(), Error> {
        let Link::Ordinary(receiver) = &mut self.link else {
            return Err(Error::Invalid(
                "operation requires an ordinary receiving link",
            ));
        };
        receiver.set_retry_options(ServiceBusRetryOptions {
            max_retries: 0,
            try_timeout: timeout,
            ..Default::default()
        });
        Ok(())
    }

    pub(crate) async fn open(
        connection: &Connection,
        source: Source,
        session: Option<SessionSelection<'_>>,
        prefetch: u32,
    ) -> Result<Self, Error> {
        if prefetch > 256 {
            return Err(Error::Invalid("prefetch exceeds 256"));
        }
        #[cfg(feature = "wolverine-interop")]
        let primary_queue =
            matches!(&source, Source::Queue(path) if crate::wolverine::ordinary_path(path));
        let (entity, subscription, dead) = match source {
            Source::Queue(entity) => (entity, None, false),
            Source::Subscription {
                topic,
                subscription,
            } => (topic, Some(subscription), false),
            Source::DeadLetters(entity) => (entity, None, true),
            Source::SubscriptionDeadLetters {
                topic,
                subscription,
            } => (topic, Some(subscription), true),
        };
        connection::validate_entity(&entity)?;
        if let Some(subscription) = &subscription {
            connection::validate_entity(subscription)?;
        }
        if matches!(session, Some(SessionSelection::Named(id)) if !valid_session_id(id))
            || (dead && session.is_some())
        {
            return Err(Error::Invalid("invalid session"));
        }
        let mut guard = connection.client.lock().await;
        let client = guard.as_mut().ok_or(Error::Closed)?;
        let link = if let Some(session) = session {
            let options = ServiceBusSessionReceiverOptions {
                prefetch_count: prefetch,
                ..Default::default()
            };
            let receiver = match (session, subscription) {
                (SessionSelection::Named(session), Some(subscription)) => {
                    Box::pin(client.accept_session_for_subscription(
                        &entity,
                        subscription,
                        session,
                        options,
                    ))
                    .await
                }
                (SessionSelection::Named(session), None) => {
                    Box::pin(client.accept_session_for_queue(entity, session, options)).await
                }
                (SessionSelection::Next, Some(subscription)) => {
                    Box::pin(client.accept_next_session_for_subscription(
                        &entity,
                        subscription,
                        options,
                    ))
                    .await
                }
                (SessionSelection::Next, None) => {
                    Box::pin(client.accept_next_session_for_queue(entity, options)).await
                }
            }
            .map_err(|error| {
                if error.get_ref().is_some_and(|cause| {
                    cause.is::<azservicebus::client::error::NoSessionAvailable>()
                }) {
                    Error::NoSessionAvailable
                } else {
                    Error::Service
                }
            })?;
            Link::Session(receiver)
        } else {
            let options = ServiceBusReceiverOptions {
                prefetch_count: prefetch,
                sub_queue: if dead {
                    SubQueue::DeadLetter
                } else {
                    SubQueue::None
                },
                ..Default::default()
            };
            let receiver = match subscription {
                Some(subscription) => {
                    Box::pin(client.create_receiver_for_subscription(
                        &entity,
                        subscription,
                        options,
                    ))
                    .await
                }
                None => Box::pin(client.create_receiver_for_queue(entity, options)).await,
            }
            .map_err(|_| Error::Service)?;
            Link::Ordinary(receiver)
        };
        Ok(Self {
            #[cfg(feature = "wolverine-interop")]
            primary_queue,
            link,
            owner: Uuid::new_v4(),
            _connection: Arc::clone(&connection.client),
        })
    }

    /// The broker-granted session identifier, if this receiver owns a session.
    pub fn session_id(&self) -> Option<&str> {
        match &self.link {
            Link::Session(receiver) => Some(receiver.session_id()),
            Link::Ordinary(_) => None,
        }
    }

    #[cfg(feature = "host")]
    pub(crate) fn session_locked_until(&self) -> Option<OffsetDateTime> {
        match &self.link {
            Link::Session(receiver) => Some(receiver.session_locked_until()),
            Link::Ordinary(_) => None,
        }
    }

    /// Waits for at most `max_wait`, including retries, and returns at most `count` messages.
    /// Partial batches retain custody even if a later transfer fails or the deadline elapses.
    /// No message is settled merely by receiving it.
    pub async fn receive(
        &mut self,
        count: u32,
        max_wait: Duration,
    ) -> Result<Vec<HeldMessage>, Error> {
        if !(1..=256).contains(&count) || max_wait.is_zero() || max_wait > Duration::from_secs(60) {
            return Err(Error::Invalid("invalid receive bounds"));
        }
        let messages = match &mut self.link {
            Link::Ordinary(receiver) => {
                Box::pin(receiver.receive_messages_with_max_wait_time(count, max_wait)).await
            }
            Link::Session(receiver) => {
                Box::pin(receiver.receive_messages_with_max_wait_time(count, max_wait)).await
            }
        }
        .map_err(|_| Error::Service)?;
        Ok(messages
            .into_iter()
            .map(|message| HeldMessage {
                #[cfg(feature = "wolverine-interop")]
                scope: match &self.link {
                    Link::Session(_) => crate::wolverine::Scope::Session,
                    Link::Ordinary(_) if self.primary_queue => crate::wolverine::Scope::Queue,
                    Link::Ordinary(_) => crate::wolverine::Scope::Other,
                },
                owner: self.owner,
                message,
                settled: false,
            })
            .collect())
    }

    fn check(&self, message: &HeldMessage) -> Result<(), Error> {
        if message.owner != self.owner || message.settled {
            return Err(Error::Invalid(
                "message is settled or belongs to another receiver",
            ));
        }
        Ok(())
    }

    /// Completes a message only after the caller has persisted custody or its effects.
    /// Success requires broker confirmation; expired locks fail without marking it settled.
    pub async fn complete(&mut self, message: &mut HeldMessage) -> Result<(), Error> {
        self.check(message)?;
        match &mut self.link {
            Link::Ordinary(receiver) => Box::pin(receiver.complete_message(&message.message)).await,
            Link::Session(receiver) => Box::pin(receiver.complete_message(&message.message)).await,
        }
        .map_err(|_| Error::Service)?;
        message.settled = true;
        Ok(())
    }

    /// Releases the lock for redelivery. A failed disposition retains local ownership.
    pub async fn abandon(&mut self, message: &mut HeldMessage) -> Result<(), Error> {
        self.check(message)?;
        match &mut self.link {
            Link::Ordinary(receiver) => {
                Box::pin(receiver.abandon_message(&message.message, None)).await
            }
            Link::Session(receiver) => {
                Box::pin(receiver.abandon_message(&message.message, None)).await
            }
        }
        .map_err(|_| Error::Service)?;
        message.settled = true;
        Ok(())
    }

    /// Sends malformed or permanently rejected input to the broker dead-letter queue.
    pub async fn dead_letter(
        &mut self,
        message: &mut HeldMessage,
        reason: &str,
    ) -> Result<(), Error> {
        if reason.is_empty() || reason.len() > 256 {
            return Err(Error::Invalid("invalid dead-letter reason"));
        }
        let options = DeadLetterOptions {
            dead_letter_reason: Some(reason.to_owned()),
            ..Default::default()
        };
        self.dead_letter_with_options(message, options).await
    }

    /// Settles a failed delivery to its native DLQ with redacted diagnostics
    /// in addition to the broker's reason and description.
    pub async fn dead_letter_with_diagnostics(
        &mut self,
        message: &mut HeldMessage,
        diagnostics: DeadLetterDiagnostics<'_>,
    ) -> Result<(), Error> {
        diagnostics.validate()?;
        let properties = diagnostics
            .properties()
            .map(|(key, value)| (key, value.into()))
            .collect();
        self.dead_letter_with_options(
            message,
            DeadLetterOptions {
                dead_letter_reason: Some(diagnostics.exception_type.to_owned()),
                dead_letter_error_description: Some(diagnostics.exception_message.to_owned()),
                properties_to_modify: Some(properties),
            },
        )
        .await
    }

    async fn dead_letter_with_options(
        &mut self,
        message: &mut HeldMessage,
        options: DeadLetterOptions,
    ) -> Result<(), Error> {
        self.check(message)?;
        match &mut self.link {
            Link::Ordinary(receiver) => {
                Box::pin(receiver.dead_letter_message(&message.message, options)).await
            }
            Link::Session(receiver) => {
                Box::pin(receiver.dead_letter_message(&message.message, options)).await
            }
        }
        .map_err(|_| Error::Service)?;
        message.settled = true;
        Ok(())
    }

    /// Renews a live message lock. A lost/expired lock is an error, not a successful renewal.
    pub async fn renew(&mut self, message: &mut HeldMessage) -> Result<(), Error> {
        self.check(message)?;
        match &mut self.link {
            Link::Ordinary(receiver) => {
                Box::pin(receiver.renew_message_lock(&mut message.message)).await
            }
            Link::Session(receiver) => {
                Box::pin(receiver.renew_message_lock(&mut message.message)).await
            }
        }
        .map_err(|_| Error::Service)
    }

    /// Renews exclusive session ownership; ordinary receivers reject this operation.
    pub async fn renew_session(&mut self) -> Result<(), Error> {
        match &mut self.link {
            Link::Session(receiver) => Box::pin(receiver.renew_session_lock())
                .await
                .map_err(|_| Error::Service),
            Link::Ordinary(_) => Err(Error::Invalid("receiver has no session")),
        }
    }

    /// Runs an operation while periodically renewing the receiver's exclusive session.
    ///
    /// Use one receiver per concurrent session and await each operation before
    /// receiving the next message in that session. The operation is polled
    /// while the renewal request is in flight. A failed renewal returns an
    /// error and drops an unfinished operation. At the renewal limit the
    /// operation can finish, but still needs broker-confirmed settlement.
    /// This method spawns no task and never settles a delivery. A renewal
    /// already sent to the broker may still succeed if the future is dropped.
    pub async fn with_session_renewal<F: Future>(
        &mut self,
        renewal: SessionRenewal,
        operation: F,
    ) -> Result<F::Output, Error> {
        if self.session_id().is_none() {
            return Err(Error::Invalid("receiver has no session"));
        }
        if renewal.interval.is_zero() || renewal.interval > renewal.maximum_duration {
            return Err(Error::Invalid("invalid session renewal window"));
        }
        let end = Instant::now()
            .checked_add(renewal.maximum_duration)
            .ok_or(Error::Invalid("invalid session renewal window"))?;
        let mut cutoff = pin!(time::sleep_until(end));
        let mut operation = pin!(operation);

        while let Some(next) = Instant::now()
            .checked_add(renewal.interval)
            .filter(|next| *next < end)
        {
            tokio::select! {
                biased;
                output = &mut operation => return Ok(output),
                () = &mut cutoff => break,
                () = time::sleep_until(next) => {}
            }
            tokio::select! {
                biased;
                output = &mut operation => return Ok(output),
                () = &mut cutoff => break,
                result = self.renew_session() => result?,
            }
        }
        Ok(operation.await)
    }

    /// Closes this link; unsettled messages remain recoverable by the broker.
    pub async fn close(self) -> Result<(), Error> {
        match self.link {
            Link::Ordinary(receiver) => Box::pin(receiver.dispose()).await,
            Link::Session(receiver) => Box::pin(receiver.dispose()).await,
        }
        .map_err(|_| Error::Service)
    }
}
