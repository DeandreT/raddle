use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::time::Duration;

pub(crate) mod shards;

use chrono::{DateTime, Utc};
use futures_util::future::ready;
use futures_util::stream::{self, StreamExt};
use raddle::SubscriptionName;
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata, WireMessage};
use raddle_postgres::grouping::Grouping;
use raddle_postgres::{Delivery, DeliveryKind, Error as StoreError, Store};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use tokio::time::timeout;
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request, Streaming};
use uuid::Uuid;

use crate::config::{NATIVE_CONTENT_TYPE, bounded_id, routing_metadata, valid_resource};
use crate::protocol::subscriber_client::SubscriberClient;
use crate::protocol::{
    AcknowledgeRequest, ModifyAckDeadlineRequest, PubsubMessage, PullRequest, ReceivedMessage,
    StreamingPullRequest, StreamingPullResponse,
};
use crate::{InlineDisposition, InlineOutcome, InlineReport, NativeDeadLetter};

#[cfg(feature = "wolverine-interop")]
use crate::wolverine::{BATCHED_ATTRIBUTE, WolverinePubSubCodec};
#[cfg(feature = "wolverine-interop")]
use raddle_serialization::wolverine::WolverineDecoded;

const MAX_PULL: i32 = 8;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const PULL_TIMEOUT: Duration = Duration::from_secs(15);
const STORE_TIMEOUT: Duration = Duration::from_secs(5);
const SETTLE_TIMEOUT: Duration = Duration::from_secs(3);
const STREAM_ACK_DEADLINE_SECONDS: i32 = 30;
const STREAM_MAX_OUTSTANDING_BYTES: i64 = 8 * 1024 * 1024;

/// Subscriber configuration or receive-level failure, before a batch is processed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A configured resource name, tenant, destination or wire contract is invalid.
    #[error("invalid Pub/Sub subscription binding")]
    Configuration,
    /// Pull failed or the broker did not return before the poll budget expired.
    #[error("Pub/Sub Pull failed: {0}")]
    Pull(Code),
    /// Opening or reading a StreamingPull session failed.
    #[error("Pub/Sub StreamingPull failed: {0}")]
    Stream(Code),
    /// A unary pull exceeded its requested count, or the response contained invalid handles.
    #[error("invalid Pub/Sub Pull response")]
    InvalidResponse,
}

/// The local custody decision, independent of the broker's settlement response.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Custody {
    /// A new job or matching existing job is committed.
    Committed,
    /// The message cannot be mapped to the configured wire type.
    Invalid,
    /// This provider message ID or grouped envelope ID already has different content in custody.
    Conflict,
    /// Custody was not established, including a possibly uncertain commit.
    Unavailable,
    /// No write was attempted because a preceding delivery of this key did not settle.
    Deferred,
}

/// One delivery's custody and broker settlement attempt. Contains no ack token.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliveryReport {
    /// Broker message ID, if the message carried a valid one.
    pub message_id: Option<String>,
    /// Whether durable local custody was established.
    pub custody: Custody,
    /// Result of `Acknowledge` if committed, or `ModifyAckDeadline(0)` otherwise.
    /// A failed RPC leaves broker settlement unconfirmed; committed custody remains.
    pub settlement: Result<(), Code>,
}

enum CustodyBinding {
    Json,
    Grouped(Grouping),
    #[cfg(feature = "wolverine-interop")]
    Wolverine(WolverinePubSubCodec),
    #[cfg(feature = "wolverine-interop")]
    WolverineBatch(WolverinePubSubCodec),
}

/// Pulls typed JSON, opt-in grouped canonical envelopes, or opt-in Wolverine
/// single-message or binary batch envelopes for one subscription.
///
/// The constructor pins the exact subscription, trusted local tenant, durable
/// destination and store. No values in the broker message change that binding.
pub struct Subscriber<M> {
    client: SubscriberClient<Channel>,
    subscription: String,
    routing: AsciiMetadataValue,
    tenant: String,
    destination: String,
    source: String,
    client_id: String,
    ordered_custody: bool,
    store: Store,
    binding: CustodyBinding,
    contract: PhantomData<fn() -> M>,
}

impl<M: WireMessage> Subscriber<M> {
    /// Binds a client to an existing `projects/{project}/subscriptions/{name}`.
    /// The operator is responsible for selecting an authenticated provider channel
    /// and the tenant authorized to consume that exact subscription.
    pub fn new(
        channel: Channel,
        subscription: &str,
        tenant: &str,
        destination: &str,
        store: Store,
    ) -> Result<Self, Error> {
        if !valid_resource(subscription, "subscriptions")
            || !bounded_id(tenant)
            || SubscriptionName::try_new(destination).is_err()
            || SubscriptionName::try_new(M::NAME).is_err()
            || M::VERSION == 0
        {
            return Err(Error::Configuration);
        }
        let routing = routing_metadata("subscription", subscription).ok_or(Error::Configuration)?;
        Ok(Self {
            client: SubscriberClient::new(channel).max_decoding_message_size(MAX_RESPONSE_BYTES),
            subscription: subscription.into(),
            routing,
            tenant: tenant.into(),
            destination: destination.into(),
            source: format!("pubsub.pull.{:x}", Sha256::digest(subscription.as_bytes())),
            client_id: Uuid::new_v4().to_string(),
            ordered_custody: false,
            store,
            binding: CustodyBinding::Json,
            contract: PhantomData,
        })
    }

    /// Admits canonical Raddle envelopes into the configured PostgreSQL group.
    ///
    /// Use a fresh subscription and worker destination with trusted producers
    /// that send resolved canonical envelopes. Grouped custody uses a different
    /// receipt format from raw JSON. Pub/Sub ordering keys do not select local
    /// execution groups. This selects grouped custody in place of other modes.
    pub fn with_grouped_custody(mut self, grouping: Grouping) -> Self {
        self.binding = CustodyBinding::Grouped(grouping);
        self
    }

    /// Admits Wolverine Shape 1 single-message deliveries into the ordinary
    /// PostgreSQL inbox, preserving the original wire UUID and typed payload.
    ///
    /// Use a fresh subscription and destination with trusted producers. The
    /// configured tenant and destination still govern custody. Control frames,
    /// batches, and deliveries without an original UUID are returned for
    /// redelivery. This selects Wolverine custody in place of other modes.
    #[cfg(feature = "wolverine-interop")]
    pub fn with_wolverine_custody(mut self, codec: WolverinePubSubCodec) -> Self {
        self.binding = CustodyBinding::Wolverine(codec);
        self
    }

    /// Selects Wolverine Shape 2 binary batches on a dedicated trusted
    /// subscription. Each broker message is one PostgreSQL transaction and
    /// one settlement; every member must be a distinct original of type `M`.
    /// This explicitly enables batch decoding and replaces other custody modes.
    #[cfg(feature = "wolverine-interop")]
    pub fn with_wolverine_batch_custody(mut self, codec: WolverinePubSubCodec) -> Self {
        self.binding = CustodyBinding::WolverineBatch(codec.with_allow_batched_decode(true));
        self
    }

    /// Processes deliveries of each nonempty native ordering key serially within
    /// a broker response. When one fails custody or ACK, later deliveries in
    /// that key request redelivery without staging jobs. Other keys can proceed.
    ///
    /// Enable ordering on the subscription so the provider sequences a key across
    /// responses and consumers. This orders durable intake, not handler execution.
    /// Grouped custody keeps its own admission discipline and does not use
    /// native ordering keys.
    pub fn with_ordered_custody(mut self) -> Self {
        self.ordered_custody = true;
        self
    }

    /// Pulls up to eight deliveries and independently commits and settles each one.
    ///
    /// Pass the current application-supplied `Bearer …` authorization value for
    /// all RPCs in this poll. `None` is intended for a trusted local endpoint.
    /// An empty report is valid. The application owns polling, error backoff,
    /// credential refresh and the local worker that executes the committed jobs.
    pub async fn receive_once(
        &mut self,
        authorization: Option<&AsciiMetadataValue>,
    ) -> Result<Vec<DeliveryReport>, Error> {
        let received = self.pull(MAX_PULL, authorization).await?;
        self.process_batch(received, authorization).await
    }

    /// Holds one unary Pull delivery during application processing. This
    /// explicit inline mode does not stage an inbox job. An application
    /// terminal failure publishes to the configured topic first and only a
    /// complete publication receipt permits the original ACK.
    ///
    /// This is a separate binding from grouped or ordered inbox custody.
    /// For a canonical message, the configured subscription must trust the
    /// producer's envelope identity; raw JSON retains provider-scoped identity.
    /// Keep processing within the broker lease. A failed or unconfirmed copy
    /// requests redelivery. An uncertain send or ACK may result in a duplicate.
    pub async fn receive_inline_once(
        &mut self,
        authorization: Option<&AsciiMetadataValue>,
        dead_letter: &NativeDeadLetter,
        handler: impl AsyncFnOnce(&Envelope) -> InlineDisposition,
    ) -> Result<Option<InlineReport>, Error> {
        if !matches!(self.binding, CustodyBinding::Json) || self.ordered_custody {
            return Err(Error::Configuration);
        }
        let Some(item) = self.pull(1, authorization).await?.pop() else {
            return Ok(None);
        };
        if item.ack_id.is_empty() {
            return Err(Error::InvalidResponse);
        }
        let outcome = match item
            .message
            .and_then(|message| self.envelope(message, true))
        {
            Some(envelope) => match handler(&envelope).await {
                InlineDisposition::Complete => InlineOutcome::Complete,
                InlineDisposition::Retry => InlineOutcome::Retry,
                InlineDisposition::DeadLetter(failure) => InlineOutcome::DeadLetter(
                    dead_letter
                        .forward(&self.tenant, &self.subscription, &envelope, failure)
                        .await,
                ),
            },
            None => InlineOutcome::Invalid,
        };
        let complete = matches!(
            outcome,
            InlineOutcome::Complete | InlineOutcome::DeadLetter(Ok(_))
        );
        let settlement = self
            .settle_handle(item.ack_id, complete, authorization)
            .await;
        Ok(Some(InlineReport {
            outcome,
            settlement,
        }))
    }

    async fn pull(
        &mut self,
        max_messages: i32,
        authorization: Option<&AsciiMetadataValue>,
    ) -> Result<Vec<ReceivedMessage>, Error> {
        let pull = self.request(
            PullRequest {
                subscription: self.subscription.clone(),
                max_messages,
            },
            authorization,
            Some(PULL_TIMEOUT),
        );
        let response = timeout(PULL_TIMEOUT, self.client.pull(pull))
            .await
            .map_err(|_| Error::Pull(Code::DeadlineExceeded))?
            .map_err(|status| Error::Pull(status.code()))?
            .into_inner();
        if response.received_messages.len() > max_messages as usize {
            return Err(Error::InvalidResponse);
        }
        Ok(response.received_messages)
    }

    /// Opens one bounded, at-least-once StreamingPull session on this binding.
    ///
    /// The application supplies the current authorization used for opening and
    /// unary settlement. Drop the session to stop, and reopen it on disconnect
    /// with application backoff and a fresh credential if needed. Reopening with
    /// the same subscriber preserves the broker client ID and durable identity.
    pub async fn open_stream(
        &mut self,
        authorization: Option<&AsciiMetadataValue>,
    ) -> Result<StreamingPull<'_, M>, Error> {
        let opening = StreamingPullRequest {
            subscription: self.subscription.clone(),
            stream_ack_deadline_seconds: STREAM_ACK_DEADLINE_SECONDS,
            client_id: self.client_id.clone(),
            max_outstanding_messages: i64::from(MAX_PULL),
            max_outstanding_bytes: STREAM_MAX_OUTSTANDING_BYTES,
        };
        let (stop, stopped) = oneshot::channel();
        // Keep the request side open for the entire session, even though
        // acknowledgments travel on separate unary calls.
        let input = stream::once(ready(opening)).chain(stream::pending().take_until(stopped));
        let request = self.request(input, authorization, None);
        let responses = timeout(PULL_TIMEOUT, self.client.streaming_pull(request))
            .await
            .map_err(|_| Error::Stream(Code::DeadlineExceeded))?
            .map_err(|status| Error::Stream(status.code()))?
            .into_inner();
        Ok(StreamingPull {
            subscriber: self,
            authorization: authorization.cloned(),
            responses,
            _stop: stop,
        })
    }

    async fn process_batch(
        &self,
        received: Vec<ReceivedMessage>,
        authorization: Option<&AsciiMetadataValue>,
    ) -> Result<Vec<DeliveryReport>, Error> {
        let mut ids = BTreeSet::new();
        if received
            .iter()
            .any(|item| item.ack_id.is_empty() || !ids.insert(item.ack_id.as_str()))
        {
            return Err(Error::InvalidResponse);
        }
        if matches!(self.binding, CustodyBinding::Grouped(_)) {
            // Preserve local admission order within a pull without making
            // later commits wait on earlier settlement RPCs.
            return Ok(stream::iter(received)
                .then(|item| self.admit(item))
                .map(|(ack_id, message_id, custody)| {
                    self.settle(ack_id, message_id, custody, authorization)
                })
                .buffered(MAX_PULL as usize)
                .collect()
                .await);
        }
        if self.ordered_custody {
            return Ok(self.process_ordered(received, authorization).await);
        }
        // A response can cross the requested flow-control window.
        Ok(stream::iter(received)
            .map(|item| self.process(item, authorization))
            .buffered(MAX_PULL as usize)
            .collect()
            .await)
    }

    async fn process_ordered(
        &self,
        received: Vec<ReceivedMessage>,
        authorization: Option<&AsciiMetadataValue>,
    ) -> Vec<DeliveryReport> {
        #[derive(Eq, Ord, PartialEq, PartialOrd)]
        enum Lane {
            Key(String),
            Independent(usize),
        }
        let mut lanes = BTreeMap::<Lane, Vec<_>>::new();
        for (index, item) in received.into_iter().enumerate() {
            let lane = match item.message.as_ref() {
                Some(message) if !message.ordering_key.is_empty() => {
                    Lane::Key(message.ordering_key.clone())
                }
                _ => Lane::Independent(index),
            };
            lanes.entry(lane).or_default().push((index, item));
        }
        let mut outcomes = stream::iter(lanes.into_values())
            .map(|items| async move {
                let mut blocked = false;
                let mut outcomes = Vec::with_capacity(items.len());
                for (index, item) in items {
                    let report = if blocked {
                        let message_id = delivery_message_id(&item);
                        self.settle(item.ack_id, message_id, Custody::Deferred, authorization)
                            .await
                    } else {
                        self.process(item, authorization).await
                    };
                    blocked = report.custody != Custody::Committed || report.settlement.is_err();
                    outcomes.push((index, report));
                }
                outcomes
            })
            .buffer_unordered(MAX_PULL as usize)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        outcomes.sort_unstable_by_key(|(index, _)| *index);
        outcomes.into_iter().map(|(_, report)| report).collect()
    }

    async fn process(
        &self,
        item: ReceivedMessage,
        authorization: Option<&AsciiMetadataValue>,
    ) -> DeliveryReport {
        let (ack_id, message_id, custody) = self.admit(item).await;
        self.settle(ack_id, message_id, custody, authorization)
            .await
    }

    async fn admit(&self, item: ReceivedMessage) -> (String, Option<String>, Custody) {
        let message_id = delivery_message_id(&item);
        #[cfg(feature = "wolverine-interop")]
        if let CustodyBinding::WolverineBatch(codec) = &self.binding {
            let custody = match item
                .message
                .and_then(|message| wolverine_batch::<M>(codec, &self.subscription, &message))
            {
                Some(batch) => match timeout(STORE_TIMEOUT, self.commit_batch(&batch)).await {
                    Ok(Ok(())) => Custody::Committed,
                    Ok(Err(StoreError::IdentityConflict)) => Custody::Conflict,
                    _ => Custody::Unavailable,
                },
                None => Custody::Invalid,
            };
            return (item.ack_id, message_id, custody);
        }
        let custody = match item
            .message
            .and_then(|message| self.envelope(message, false))
        {
            Some(envelope) => match timeout(STORE_TIMEOUT, self.commit(&envelope)).await {
                Ok(Ok(())) => Custody::Committed,
                Ok(Err(StoreError::IdentityConflict)) => Custody::Conflict,
                _ => Custody::Unavailable,
            },
            None => Custody::Invalid,
        };
        (item.ack_id, message_id, custody)
    }

    async fn settle(
        &self,
        ack_id: String,
        message_id: Option<String>,
        custody: Custody,
        authorization: Option<&AsciiMetadataValue>,
    ) -> DeliveryReport {
        let settlement = self
            .settle_handle(ack_id, custody == Custody::Committed, authorization)
            .await;
        DeliveryReport {
            message_id,
            custody,
            settlement,
        }
    }

    async fn settle_handle(
        &self,
        ack_id: String,
        complete: bool,
        authorization: Option<&AsciiMetadataValue>,
    ) -> Result<(), Code> {
        let mut client = self.client.clone();
        timeout(SETTLE_TIMEOUT, async {
            if complete {
                client
                    .acknowledge(self.request(
                        AcknowledgeRequest {
                            subscription: self.subscription.clone(),
                            ack_ids: vec![ack_id],
                        },
                        authorization,
                        Some(SETTLE_TIMEOUT),
                    ))
                    .await
            } else {
                client
                    .modify_ack_deadline(self.request(
                        ModifyAckDeadlineRequest {
                            subscription: self.subscription.clone(),
                            ack_ids: vec![ack_id],
                            ack_deadline_seconds: 0,
                        },
                        authorization,
                        Some(SETTLE_TIMEOUT),
                    ))
                    .await
            }
        })
        .await
        .map_err(|_| Code::DeadlineExceeded)
        .and_then(|response| response.map(|_| ()).map_err(|status| status.code()))
    }

    fn envelope(&self, message: PubsubMessage, inline: bool) -> Option<Envelope> {
        if !bounded_id(&message.message_id)
            || message.data.len() > EnvelopeLimits::default().max_bytes
        {
            return None;
        }
        let timestamp = message.publish_time?;
        let nanos = u32::try_from(timestamp.nanos).ok()?;
        if nanos >= 1_000_000_000 {
            return None;
        }
        let created_at = DateTime::from_timestamp(timestamp.seconds, nanos)?;
        let native = message
            .attributes
            .get("content-type")
            .is_some_and(|value| value == NATIVE_CONTENT_TYPE);
        let grouped = matches!(self.binding, CustodyBinding::Grouped(_));
        if grouped || (inline && native) {
            if message.attributes.get("content-type")?.as_str() != NATIVE_CONTENT_TYPE {
                return None;
            }
            let envelope = Envelope::from_slice(&message.data, EnvelopeLimits::default()).ok()?;
            if message.attributes.get("id")? != &envelope.id().to_string()
                || message.attributes.get("message-type")?.as_str() != envelope.contract()
                || (grouped
                    && !envelope
                        .dispatch()
                        .is_some_and(|dispatch| dispatch.is_resolved()))
            {
                return None;
            }
            envelope.decode::<M>().ok()?;
            return Some(envelope);
        }
        #[cfg(feature = "wolverine-interop")]
        if let CustodyBinding::Wolverine(codec) = &self.binding {
            if message.attributes.contains_key(BATCHED_ATTRIBUTE)
                || !message.attributes.contains_key("id")
            {
                return None;
            }
            let decoded = codec
                .decode(
                    &self.subscription,
                    &message.message_id,
                    &message.data,
                    &message.attributes,
                    Some(created_at),
                )
                .ok()?;
            let [WolverineDecoded::Message(decoded)]: [_; 1] = decoded.try_into().ok()? else {
                return None;
            };
            decoded.envelope.decode::<M>().ok()?;
            decoded.envelope.require_legacy_dispatch().ok()?;
            let fingerprint = content_fingerprint(&message, created_at)?;
            return decoded
                .envelope
                .with_header("pubsub-message-id".into(), message.message_id)
                .ok()?
                .with_header("pubsub-content-sha256".into(), fingerprint)
                .ok();
        }
        let decoded: M = serde_json::from_slice(&message.data).ok()?;
        let mut identity = Sha256::new();
        identity.update(b"raddle.pubsub.pull.v1\0");
        identity.update(self.source.as_bytes());
        identity.update(message.message_id.as_bytes());
        let mut id = [0; 16];
        id.copy_from_slice(&identity.finalize()[..16]);
        id[6] = (id[6] & 0x0f) | 0x80;
        id[8] = (id[8] & 0x3f) | 0x80;

        let fingerprint = content_fingerprint(&message, created_at)?;
        Envelope::from_parts(
            EnvelopeMetadata {
                id: Uuid::from_bytes(id),
                contract: M::NAME.into(),
                version: M::VERSION,
                created_at,
                correlation_id: None,
                causation_id: None,
                headers: BTreeMap::from([
                    ("pubsub-message-id".into(), message.message_id),
                    ("pubsub-content-sha256".into(), fingerprint),
                ]),
            },
            serde_json::to_value(decoded).ok()?,
            EnvelopeLimits::default(),
        )
        .ok()
    }

    #[cfg(feature = "wolverine-interop")]
    async fn commit_batch(&self, batch: &[(String, Envelope)]) -> Result<(), StoreError> {
        let now = Utc::now();
        let mut scope = self.store.begin().await?;
        let deliveries = [Delivery::new(DeliveryKind::Local, &self.destination, now)];
        for (key, envelope) in batch {
            let original = scope
                .stage_idempotent(&self.source, &self.tenant, key, envelope, &deliveries)
                .await?;
            if original != envelope.id() {
                return Err(StoreError::IdentityConflict);
            }
        }
        scope.commit(now).await
    }

    async fn commit(&self, envelope: &Envelope) -> Result<(), StoreError> {
        let now = Utc::now();
        let mut scope = self.store.begin().await?;
        let delivery = Delivery::new(DeliveryKind::Local, &self.destination, now);
        if let CustodyBinding::Grouped(grouping) = &self.binding {
            let prepared = grouping.prepare(&self.tenant, envelope, &delivery, false)?;
            scope
                .stage_grouped(&self.source, envelope, &[], prepared)
                .await?;
        } else {
            let provider_id = envelope
                .headers()
                .get("pubsub-message-id")
                .ok_or(StoreError::Invalid("missing Pub/Sub message ID"))?;
            scope
                .stage_idempotent(
                    &self.source,
                    &self.tenant,
                    provider_id,
                    envelope,
                    &[delivery],
                )
                .await?;
        }
        scope.commit(now).await
    }

    fn request<T>(
        &self,
        payload: T,
        authorization: Option<&AsciiMetadataValue>,
        budget: Option<Duration>,
    ) -> Request<T> {
        let mut request = Request::new(payload);
        if let Some(budget) = budget {
            request.set_timeout(budget);
        }
        let metadata = request.metadata_mut();
        metadata.insert("x-goog-request-params", self.routing.clone());
        if let Some(value) = authorization {
            let mut value = value.clone();
            value.set_sensitive(true);
            metadata.insert("authorization", value);
        }
        request
    }
}

#[cfg(feature = "wolverine-interop")]
fn wolverine_batch<M: WireMessage>(
    codec: &WolverinePubSubCodec,
    subscription: &str,
    message: &PubsubMessage,
) -> Option<Vec<(String, Envelope)>> {
    if !bounded_id(&message.message_id)
        || message.data.len() > EnvelopeLimits::default().max_bytes
        || !message.attributes.contains_key(BATCHED_ATTRIBUTE)
    {
        return None;
    }
    let timestamp = message.publish_time?;
    let nanos = u32::try_from(timestamp.nanos).ok()?;
    if nanos >= 1_000_000_000 {
        return None;
    }
    let published = DateTime::from_timestamp(timestamp.seconds, nanos)?;
    let decoded = codec
        .decode(
            subscription,
            &message.message_id,
            &message.data,
            &message.attributes,
            Some(published),
        )
        .ok()?;
    if decoded.is_empty() {
        return None;
    }
    // Key by provider ID and ordinal, never by the changing ACK handle or by
    // content. A changed frame (including reorder/truncation) conflicts at slot 0.
    let provider = Sha256::digest(message.message_id.as_bytes());
    let fingerprint = content_fingerprint(message, published)?;
    let mut ids = BTreeSet::new();
    let mut batch = Vec::with_capacity(decoded.len());
    for (index, item) in decoded.into_iter().enumerate() {
        let WolverineDecoded::Message(item) = item else {
            return None;
        };
        let envelope = item.envelope;
        if item.metadata.id != Some(envelope.id()) || !ids.insert(envelope.id()) {
            return None;
        }
        envelope.require_legacy_dispatch().ok()?;
        envelope.decode::<M>().ok()?;
        let envelope = envelope
            .with_header("pubsub-message-id".into(), message.message_id.clone())
            .ok()?
            .with_header("pubsub-content-sha256".into(), fingerprint.clone())
            .ok()?;
        batch.push((format!("batch:{provider:x}:{index}"), envelope));
    }
    Some(batch)
}

fn content_fingerprint(message: &PubsubMessage, created_at: DateTime<Utc>) -> Option<String> {
    // Include fields ignored by typed decoding, but not the mutable
    // acknowledgment handle or delivery attempt.
    let mut content = Sha256::new();
    content.update(Sha256::digest(&message.data));
    content.update(
        serde_json::to_vec(&(created_at, &message.attributes, &message.ordering_key)).ok()?,
    );
    Some(format!("{:x}", content.finalize()))
}

/// A single StreamingPull session with no detached processing tasks.
///
/// Process responses on demand. Dropping the session closes the RPC without
/// acknowledging unread work; the broker may redeliver unsettled messages.
pub struct StreamingPull<'a, M> {
    subscriber: &'a Subscriber<M>,
    authorization: Option<AsciiMetadataValue>,
    responses: Streaming<StreamingPullResponse>,
    _stop: oneshot::Sender<()>,
}

impl<M: WireMessage> StreamingPull<'_, M> {
    /// Processes the next nonempty response, then returns custody and settlement
    /// reports. `None` denotes clean broker EOF. Drop and reopen after EOF or
    /// error. If cancelling this future, also drop the session so unread or
    /// interrupted deliveries can expire and be redelivered.
    pub async fn receive_next(&mut self) -> Result<Option<Vec<DeliveryReport>>, Error> {
        while let Some(response) = self
            .responses
            .message()
            .await
            .map_err(|status| Error::Stream(status.code()))?
        {
            if !response.received_messages.is_empty() {
                return self
                    .subscriber
                    .process_batch(response.received_messages, self.authorization.as_ref())
                    .await
                    .map(Some);
            }
        }
        Ok(None)
    }
}

fn delivery_message_id(item: &ReceivedMessage) -> Option<String> {
    item.message
        .as_ref()
        .map(|message| message.message_id.as_str())
        .filter(|id| bounded_id(id))
        .map(str::to_owned)
}
