//! Opt-in Wolverine V6.62.0 Google Cloud Pub/Sub wire interoperability adapter.
//!
//! Supports both Wolverine V6.62.0 Pub/Sub wire shapes without altering native
//! Raddle `Publisher` or `Subscriber` semantics:
//! - **Shape 1 (single-message):** raw payload bytes in `PubsubMessage.data`,
//!   Wolverine `EnvelopeMapper` attributes (`wolverine-protocol-version = "1.0"`,
//!   legacy `sent-at`, `group-id`, `deduplication-id`, `partition-key`, plus all
//!   base envelope attributes), and outgoing `ordering_key` populated from
//!   `group-id` or an explicit override (never read back from `ordering_key` on
//!   receive, matching `PubsubEnvelopeMapper.cs` / GH-4087).
//! - **Shape 2 (opt-in batched binary):** `attributes = { "destination": "pubsub://{project}/{topic}", "batched": "1" }`,
//!   empty `ordering_key`, and binary `EnvelopeSerializer.WriteMany` payload bytes.
//!   Refused cleanly with `WolverineError::Unsupported` unless explicitly enabled
//!   via [`WolverinePubSubCodec::with_allow_batched_decode`].
//!
//! Foreign attributes (`source`, `tenant-id`, `destination`, `reply-uri`) remain
//! untrusted claims. Listen-only 3-segment subscription URIs
//! (`pubsub://{project}/{topic}/{subscription}`) are refused as reply targets.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::future::ready;
use futures_util::stream::{self, StreamExt};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::binary::{self, RawBinaryEnvelope};
use raddle_serialization::wolverine::identity::pubsub_message_identity;
use raddle_serialization::wolverine::metadata::{
    DuplicateHeaderPolicy, WireTimestampMode, WolverineDlqHeaders, WolverineMetadata,
    truncate_exception_stack,
};
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineEndpointUri, WolverineError,
};
use tokio::sync::oneshot;
use tokio::time::timeout;
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request, Streaming};
use uuid::Uuid;

use crate::config::{NATIVE_CONTENT_TYPE, routing_metadata, valid_project, valid_resource};
use crate::protocol::subscriber_client::SubscriberClient;
use crate::protocol::{
    AcknowledgeRequest, ModifyAckDeadlineRequest, PubsubMessage, PullRequest, ReceivedMessage,
    StreamingPullRequest, StreamingPullResponse,
};
use crate::{Error, Failure, PublishError, Publisher};

#[cfg(feature = "wolverine-invocation")]
mod invocation;
#[cfg(feature = "wolverine-invocation")]
pub use invocation::{
    InvocationError, WolverinePubSubInvoker, WolverinePubSubReplyListener, WolverinePubSubResponder,
};

/// Default Wolverine Pub/Sub application dead-letter topic name
/// (`PubsubTransport.DeadLetterName`).
pub const DEFAULT_DEAD_LETTER_TOPIC: &str = "wlvrn.dead-letter";

/// Pub/Sub attribute key identifying a Shape 2 binary batch frame.
pub const BATCHED_ATTRIBUTE: &str = "batched";

/// Pub/Sub attribute value emitted by `PubsubSenderProtocol` for Shape 2 batches.
pub const BATCHED_VALUE: &str = "1";

const MAX_PULL: i32 = 8;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const PULL_TIMEOUT: Duration = Duration::from_secs(15);
const SETTLE_TIMEOUT: Duration = Duration::from_secs(3);
const STREAM_ACK_DEADLINE_SECONDS: i32 = 30;
const STREAM_MAX_OUTSTANDING_BYTES: i64 = 8 * 1024 * 1024;

/// Encoded Google Pub/Sub message ready for [`Publisher::publish_wolverine_raw`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverinePubSubMessage {
    /// Raw payload bytes (UTF-8 JSON for Shape 1, binary `WriteMany` for Shape 2).
    pub data: Vec<u8>,
    /// Pub/Sub string attribute map.
    pub attributes: BTreeMap<String, String>,
    /// Native Pub/Sub `ordering_key` (always empty for Shape 2 batches).
    pub ordering_key: String,
}

/// Decoded Pub/Sub delivery returned by [`WolverinePubSubPeer`], retaining the
/// broker `ack_id` so the caller controls settlement strictly after handling or
/// durable custody.
#[derive(Clone, Debug)]
pub struct WolverinePubSubReceived {
    /// Broker acknowledgment handle for [`WolverinePubSubPeer::acknowledge`] or
    /// [`WolverinePubSubPeer::nack_immediate`].
    pub ack_id: String,
    /// Broker-assigned Pub/Sub `message_id`.
    pub message_id: String,
    /// Native broker `ordering_key` (informational; never mapped to `group_id`).
    pub ordering_key: String,
    /// Broker delivery attempt count reported by Pub/Sub (`0` if unavailable).
    pub delivery_attempt: i32,
    /// Broker publish timestamp converted to UTC, when valid.
    pub publish_time: Option<DateTime<Utc>>,
    /// Decoded Wolverine dispositions (one for Shape 1; one or more for Shape 2).
    pub decoded: Vec<WolverineDecoded>,
}

/// Combined error returned by [`WolverinePubSubPeer`] publish, reply, and decode helpers.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PeerError {
    /// Wolverine wire encoding, decoding, or reply-URI allowlist error.
    #[error(transparent)]
    Wire(#[from] WolverineError),
    /// Underlying Pub/Sub publisher RPC error.
    #[error(transparent)]
    Publish(#[from] PublishError),
    /// Underlying Pub/Sub subscriber RPC error.
    #[error(transparent)]
    Subscribe(#[from] Error),
}

/// Stateless codec matching Wolverine V6.62.0's `PubsubEnvelopeMapper`,
/// `InlinePubsubSender`, and `PubsubSenderProtocol`.
#[derive(Clone)]
pub struct WolverinePubSubCodec {
    binding: Arc<WolverineEndpointBinding>,
    allow_batched_decode: bool,
}

impl WolverinePubSubCodec {
    /// Creates a new Pub/Sub Wolverine codec with Shape 2 `batched="1"` decoding
    /// disabled by default (strict Shape 1 single-message mode).
    pub fn new(binding: Arc<WolverineEndpointBinding>) -> Self {
        Self {
            binding,
            allow_batched_decode: false,
        }
    }

    /// Opts in to decoding Wolverine Shape 2 (`batched="1"`) binary
    /// `EnvelopeSerializer.WriteMany` frames produced by `PubsubSenderProtocol`.
    pub fn with_allow_batched_decode(mut self, allow: bool) -> Self {
        self.allow_batched_decode = allow;
        self
    }

    /// Returns whether Shape 2 `batched="1"` decoding is enabled.
    pub fn allows_batched_decode(&self) -> bool {
        self.allow_batched_decode
    }

    /// Borrows the underlying [`WolverineEndpointBinding`].
    pub fn binding(&self) -> &WolverineEndpointBinding {
        &self.binding
    }

    /// Encodes one canonical [`Envelope`] and [`WolverineMetadata`] sidecar into
    /// Wolverine Pub/Sub Shape 1 (raw payload bytes + `EnvelopeMapper` attributes
    /// including `group-id` + GH-4087 `ordering_key`).
    pub fn encode_single(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        ordering_key_override: Option<&str>,
        media_override: Option<&str>,
    ) -> Result<WolverinePubSubMessage, WolverineError> {
        let (wire_type, content_type, data) =
            self.binding
                .encode_wire_parts(envelope, meta, media_override)?;
        let mut out_meta = meta.clone();
        out_meta.id = Some(envelope.id());
        out_meta.sent_at = Some(envelope.created_at());
        out_meta.message_type = Some(wire_type);
        out_meta.content_type = Some(content_type);
        if let Some(dispatch) = envelope.dispatch() {
            if out_meta.group_id.is_none()
                && let Some(group) = dispatch.group()
            {
                out_meta.group_id = Some(group.as_str().to_owned());
            }
            if out_meta.partition_key.is_none()
                && let Some(partition_key) = dispatch.partition_key()
            {
                out_meta.partition_key = Some(partition_key.to_owned());
            }
        }
        let ordering_key = out_meta
            .group_id
            .clone()
            .or_else(|| ordering_key_override.map(str::to_owned))
            .unwrap_or_default();
        if ordering_key.len() > 1024 {
            return Err(WolverineError::Limits);
        }
        let header_pairs = out_meta.to_broker_headers(true)?;
        let mut attributes = BTreeMap::new();
        for (key, value) in header_pairs {
            if attributes.insert(key, value).is_some() {
                return Err(WolverineError::Reserved);
            }
        }
        Ok(WolverinePubSubMessage {
            data,
            attributes,
            ordering_key,
        })
    }

    /// Encodes one or more canonical envelopes into a Wolverine Pub/Sub Shape 2
    /// (`PubsubSenderProtocol`) binary batch frame (`batched = "1"`, empty
    /// `ordering_key`, `destination = "pubsub://{project}/{topic}"`).
    pub fn encode_batch(
        &self,
        project: &str,
        topic: &str,
        items: &[(&Envelope, &WolverineMetadata)],
    ) -> Result<WolverinePubSubMessage, WolverineError> {
        if items.is_empty() || !valid_project(project) || !valid_topic_name(project, topic) {
            return Err(WolverineError::Configuration);
        }
        let mut raws: Vec<RawBinaryEnvelope> = Vec::with_capacity(items.len());
        for (envelope, meta) in items {
            let (wire_type, content_type, body) =
                self.binding.encode_wire_parts(envelope, meta, None)?;
            let mut out_meta = (*meta).clone();
            out_meta.id = Some(envelope.id());
            out_meta.sent_at = Some(envelope.created_at());
            out_meta.message_type = Some(wire_type);
            out_meta.content_type = Some(content_type);
            if let Some(dispatch) = envelope.dispatch() {
                if out_meta.group_id.is_none()
                    && let Some(group) = dispatch.group()
                {
                    out_meta.group_id = Some(group.as_str().to_owned());
                }
                if out_meta.partition_key.is_none()
                    && let Some(partition_key) = dispatch.partition_key()
                {
                    out_meta.partition_key = Some(partition_key.to_owned());
                }
            }
            raws.push(out_meta.to_raw_binary_envelope(envelope.created_at(), body)?);
        }
        let data = binary::encode_batch(&raws, self.binding.limits().binary)?;
        let attributes = BTreeMap::from([
            (
                "destination".to_owned(),
                format!("pubsub://{project}/{topic}"),
            ),
            (BATCHED_ATTRIBUTE.to_owned(), BATCHED_VALUE.to_owned()),
        ]);
        Ok(WolverinePubSubMessage {
            data,
            attributes,
            ordering_key: String::new(),
        })
    }

    /// Encodes a Shape 1 single-message dead-letter copy targeting Wolverine's
    /// application DLQ topic (default [`DEFAULT_DEAD_LETTER_TOPIC`]), stamping
    /// `DeadLetterQueueConstants` failure headers and `pubsub://` `original-destination`.
    pub fn encode_dead_letter(
        &self,
        source_project: &str,
        source_topic: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        failure: &Failure,
    ) -> Result<WolverinePubSubMessage, WolverineError> {
        if failure.attempts == 0
            || failure.exception_type.is_empty()
            || !valid_project(source_project)
            || !valid_topic_name(source_project, source_topic)
        {
            return Err(WolverineError::Configuration);
        }
        let mut dlq_meta = meta.clone();
        dlq_meta.attempts = failure.attempts;
        dlq_meta.dlq = Some(WolverineDlqHeaders {
            exception_type: Some(failure.exception_type.clone()),
            exception_message: Some(failure.message.clone()),
            exception_stack: Some(truncate_exception_stack(&failure.stack)),
            failed_at_unix_ms: Some(failure.failed_at.timestamp_millis()),
            original_destination: Some(format!("pubsub://{source_project}/{source_topic}")),
            ..WolverineDlqHeaders::default()
        });
        // DLQ copies use single-message framing with an empty ordering key so
        // unordered dead-letter topics never reject ordered-source originals.
        let mut msg = self.encode_single(envelope, &dlq_meta, None, None)?;
        msg.ordering_key.clear();
        Ok(msg)
    }

    /// Decodes a raw Google Pub/Sub delivery into one (Shape 1) or more (opt-in
    /// Shape 2 `batched="1"`) [`WolverineDecoded`] outcomes.
    ///
    /// Rejects Raddle's native `application/vnd.raddle.envelope+json` content
    /// type, refuses `batched="1"` unless [`Self::with_allow_batched_decode`]
    /// was enabled, never reads `ordering_key` into `group_id`, and derives
    /// fallback IDs with [`pubsub_message_identity`] when the `"id"` attribute
    /// is absent.
    pub fn decode(
        &self,
        subscription_resource: &str,
        message_id: &str,
        data: &[u8],
        attributes: &BTreeMap<String, String>,
        publish_time: Option<DateTime<Utc>>,
    ) -> Result<Vec<WolverineDecoded>, WolverineError> {
        if attributes
            .get("content-type")
            .is_some_and(|v| v.eq_ignore_ascii_case(NATIVE_CONTENT_TYPE))
        {
            return Err(WolverineError::Unsupported);
        }
        if let Some(batched_val) = attributes.get(BATCHED_ATTRIBUTE) {
            if !self.allow_batched_decode {
                return Err(WolverineError::Unsupported);
            }
            if batched_val != BATCHED_VALUE {
                return Err(WolverineError::Malformed);
            }
            return self.binding.decode_binary_batch(data);
        }
        let meta = WolverineMetadata::from_wire_headers(
            attributes.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            WireTimestampMode::Broker,
            DuplicateHeaderPolicy::RejectReserved,
            self.binding.limits(),
        )?;
        let fallback_id = if meta.id.is_none() && !message_id.is_empty() {
            Some(pubsub_message_identity(subscription_resource, message_id))
        } else {
            None
        };
        let content_type = meta.content_type.clone();
        let decoded = self.binding.decode_wire_parts(
            meta,
            content_type.as_deref(),
            data,
            fallback_id,
            publish_time,
        )?;
        Ok(vec![decoded])
    }

    /// Validates an incoming `reply-uri` against the endpoint allowlist and
    /// returns `(project, topic)` for publishable two-segment `pubsub://{project}/{topic}`
    /// URIs.
    ///
    /// Listen-only three-segment `pubsub://{project}/{topic}/{subscription}` URIs
    /// and all non-Pub/Sub schemes are refused with
    /// [`WolverineError::UnallowlistedReplyUri`].
    pub fn validate_reply_topic(
        &self,
        meta: &WolverineMetadata,
    ) -> Result<(String, String), WolverineError> {
        let raw = meta
            .reply_uri
            .as_deref()
            .ok_or(WolverineError::UnallowlistedReplyUri)?;
        match self.binding.validate_reply_uri(raw)? {
            WolverineEndpointUri::PubSubTopic { project, topic } => {
                if !valid_topic_name(&project, &topic) {
                    return Err(WolverineError::UnallowlistedReplyUri);
                }
                Ok((project, topic))
            }
            _ => Err(WolverineError::UnallowlistedReplyUri),
        }
    }

    /// Formats a validated `(project, topic)` pair into a full Pub/Sub resource
    /// path `projects/{project}/topics/{topic}`.
    pub fn topic_resource(project: &str, topic: &str) -> Result<String, WolverineError> {
        let resource = format!("projects/{project}/topics/{topic}");
        if !valid_resource(&resource, "topics") {
            return Err(WolverineError::Configuration);
        }
        Ok(resource)
    }
}

/// Active bidirectional `StreamingPull` session opened by [`WolverinePubSubPeer`].
pub struct WolverineStreamingPull<'a> {
    peer: &'a WolverinePubSubPeer,
    responses: Streaming<StreamingPullResponse>,
    _stop: oneshot::Sender<()>,
}

impl WolverineStreamingPull<'_> {
    /// Reads and decodes the next `StreamingPullResponse` batch. Returns `Ok(None)`
    /// when the server closes the stream cleanly.
    pub async fn next_batch(&mut self) -> Result<Option<Vec<WolverinePubSubReceived>>, PeerError> {
        let Some(response) = self.responses.next().await else {
            return Ok(None);
        };
        let response = response.map_err(|status| Error::Stream(status.code()))?;
        let decoded = self.peer.decode_received(response.received_messages)?;
        Ok(Some(decoded))
    }
}

/// Bidirectional Google Pub/Sub v1 gRPC peer helper matching
/// `Phase2.Brokers.Core --profile pubsub`.
///
/// Speaks the real `google.pubsub.v1.{Publisher,Subscriber}` protobuf protocol
/// over a caller-owned `Channel` (supporting unauthenticated numeric loopback
/// v1 gRPC peers, local emulators, or bearer-authenticated endpoints) with
/// explicit caller-controlled `Acknowledge` and `ModifyAckDeadline(0)`.
pub struct WolverinePubSubPeer {
    client: SubscriberClient<Channel>,
    subscription: String,
    routing: AsciiMetadataValue,
    authorization: Option<AsciiMetadataValue>,
    client_id: String,
    codec: WolverinePubSubCodec,
}

impl WolverinePubSubPeer {
    /// Binds a Wolverine interop peer to an existing
    /// `projects/{project}/subscriptions/{name}`.
    pub fn new(
        channel: Channel,
        subscription: &str,
        authorization: Option<AsciiMetadataValue>,
        codec: WolverinePubSubCodec,
    ) -> Result<Self, Error> {
        if !valid_resource(subscription, "subscriptions") {
            return Err(Error::Configuration);
        }
        let routing = routing_metadata("subscription", subscription).ok_or(Error::Configuration)?;
        Ok(Self {
            client: SubscriberClient::new(channel).max_decoding_message_size(MAX_RESPONSE_BYTES),
            subscription: subscription.into(),
            routing,
            authorization,
            client_id: Uuid::new_v4().to_string(),
            codec,
        })
    }

    /// Returns the full bound subscription resource name.
    pub fn subscription(&self) -> &str {
        &self.subscription
    }

    /// Borrows the configured [`WolverinePubSubCodec`].
    pub fn codec(&self) -> &WolverinePubSubCodec {
        &self.codec
    }

    /// Performs one unary `Pull` (1..=8 messages) and decodes each delivery
    /// without acknowledging it.
    pub async fn pull_once(
        &mut self,
        max_messages: i32,
    ) -> Result<Vec<WolverinePubSubReceived>, PeerError> {
        let received = self.pull(max_messages).await?;
        self.decode_received(received)
    }

    async fn pull(&mut self, max_messages: i32) -> Result<Vec<ReceivedMessage>, Error> {
        if !(1..=MAX_PULL).contains(&max_messages) {
            return Err(Error::Configuration);
        }
        let request = self.request(
            PullRequest {
                subscription: self.subscription.clone(),
                max_messages,
            },
            Some(PULL_TIMEOUT),
        );
        let response = timeout(PULL_TIMEOUT, self.client.pull(request))
            .await
            .map_err(|_| Error::Pull(Code::DeadlineExceeded))?
            .map_err(|status| Error::Pull(status.code()))?
            .into_inner();
        if response.received_messages.len() > max_messages as usize {
            return Err(Error::InvalidResponse);
        }
        Ok(response.received_messages)
    }

    /// Opens a bounded `StreamingPull` session with explicit unary settlement.
    pub async fn open_streaming_pull(&mut self) -> Result<WolverineStreamingPull<'_>, Error> {
        let opening = StreamingPullRequest {
            subscription: self.subscription.clone(),
            stream_ack_deadline_seconds: STREAM_ACK_DEADLINE_SECONDS,
            client_id: self.client_id.clone(),
            max_outstanding_messages: i64::from(MAX_PULL),
            max_outstanding_bytes: STREAM_MAX_OUTSTANDING_BYTES,
        };
        let (stop, stopped) = oneshot::channel();
        let input = stream::once(ready(opening)).chain(stream::pending().take_until(stopped));
        let request = self.request(input, None);
        let responses = timeout(PULL_TIMEOUT, self.client.streaming_pull(request))
            .await
            .map_err(|_| Error::Stream(Code::DeadlineExceeded))?
            .map_err(|status| Error::Stream(status.code()))?
            .into_inner();
        Ok(WolverineStreamingPull {
            peer: self,
            responses,
            _stop: stop,
        })
    }

    /// Sends unary `Acknowledge` for processed `ack_id`s.
    pub async fn acknowledge(&self, ack_ids: Vec<String>) -> Result<(), Code> {
        if ack_ids.is_empty() || ack_ids.iter().any(String::is_empty) {
            return Err(Code::InvalidArgument);
        }
        let mut client = self.client.clone();
        let request = self.request(
            AcknowledgeRequest {
                subscription: self.subscription.clone(),
                ack_ids,
            },
            Some(SETTLE_TIMEOUT),
        );
        timeout(SETTLE_TIMEOUT, client.acknowledge(request))
            .await
            .map_err(|_| Code::DeadlineExceeded)?
            .map(|_| ())
            .map_err(|status| status.code())
    }

    /// Sends unary `ModifyAckDeadline(0)` to request immediate redelivery.
    pub async fn nack_immediate(&self, ack_ids: Vec<String>) -> Result<(), Code> {
        if ack_ids.is_empty() || ack_ids.iter().any(String::is_empty) {
            return Err(Code::InvalidArgument);
        }
        let mut client = self.client.clone();
        let request = self.request(
            ModifyAckDeadlineRequest {
                subscription: self.subscription.clone(),
                ack_deadline_seconds: 0,
                ack_ids,
            },
            Some(SETTLE_TIMEOUT),
        );
        timeout(SETTLE_TIMEOUT, client.modify_ack_deadline(request))
            .await
            .map_err(|_| Code::DeadlineExceeded)?
            .map(|_| ())
            .map_err(|status| status.code())
    }

    /// Encodes and publishes one Shape 1 single message via a confirmed [`Publisher`].
    pub async fn publish_single(
        &self,
        publisher: &Publisher,
        tenant: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        ordering_key_override: Option<&str>,
    ) -> Result<String, PeerError> {
        let msg = self
            .codec
            .encode_single(envelope, meta, ordering_key_override, None)?;
        let id = publisher
            .publish_wolverine_raw(tenant, msg.data, msg.attributes, msg.ordering_key)
            .await?;
        Ok(id)
    }

    /// Encodes and publishes one Shape 2 `batched="1"` binary batch via a confirmed [`Publisher`].
    pub async fn publish_batch(
        &self,
        publisher: &Publisher,
        tenant: &str,
        project: &str,
        topic: &str,
        items: &[(&Envelope, &WolverineMetadata)],
    ) -> Result<String, PeerError> {
        let msg = self.codec.encode_batch(project, topic, items)?;
        let id = publisher
            .publish_wolverine_raw(tenant, msg.data, msg.attributes, msg.ordering_key)
            .await?;
        Ok(id)
    }

    /// Encodes and publishes a Shape 1 terminal dead-letter copy to a dedicated
    /// DLQ [`Publisher`] (confirming publication before the caller acknowledges
    /// the original `ack_id`).
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_dead_letter(
        &self,
        dlq_publisher: &Publisher,
        tenant: &str,
        source_project: &str,
        source_topic: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        failure: &Failure,
    ) -> Result<String, PeerError> {
        let msg =
            self.codec
                .encode_dead_letter(source_project, source_topic, envelope, meta, failure)?;
        let id = dlq_publisher
            .publish_wolverine_raw(tenant, msg.data, msg.attributes, msg.ordering_key)
            .await?;
        Ok(id)
    }

    fn decode_received(
        &self,
        received: Vec<ReceivedMessage>,
    ) -> Result<Vec<WolverinePubSubReceived>, PeerError> {
        let mut seen_ack_ids = BTreeSet::new();
        let mut out = Vec::with_capacity(received.len());
        for item in received {
            if item.ack_id.is_empty() || !seen_ack_ids.insert(item.ack_id.clone()) {
                return Err(Error::InvalidResponse.into());
            }
            let message = item.message.ok_or(Error::InvalidResponse)?;
            let publish_time = publish_time(&message);
            let decoded = self.codec.decode(
                &self.subscription,
                &message.message_id,
                &message.data,
                &message.attributes,
                publish_time,
            )?;
            out.push(WolverinePubSubReceived {
                ack_id: item.ack_id,
                message_id: message.message_id,
                ordering_key: message.ordering_key,
                delivery_attempt: item.delivery_attempt,
                publish_time,
                decoded,
            });
        }
        Ok(out)
    }

    fn request<T>(&self, body: T, deadline: Option<Duration>) -> Request<T> {
        let mut request = Request::new(body);
        if let Some(deadline) = deadline {
            request.set_timeout(deadline);
        }
        request
            .metadata_mut()
            .insert("x-goog-request-params", self.routing.clone());
        if let Some(authorization) = &self.authorization {
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
        }
        request
    }
}

fn publish_time(message: &PubsubMessage) -> Option<DateTime<Utc>> {
    let ts = message.publish_time.as_ref()?;
    let nanos = u32::try_from(ts.nanos).ok()?;
    if nanos >= 1_000_000_000 {
        return None;
    }
    DateTime::from_timestamp(ts.seconds, nanos)
}

fn valid_topic_name(project: &str, topic: &str) -> bool {
    valid_resource(&format!("projects/{project}/topics/{topic}"), "topics")
}
