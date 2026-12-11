use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use raddle::transport::TransportError;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, Runtime};
use raddle_messaging::{BoxFuture, BusError, Cancellation, MessageContext, RemoteInvoker};
use raddle_serialization::wolverine::binary::{self, FailureAcknowledgement};
use raddle_serialization::wolverine::{FAILURE_ACKNOWLEDGEMENT_TYPE, WOLVERINE_INTRINSIC_MEDIA};
use tokio::sync::{oneshot, watch};
use uuid::Uuid;

use super::{
    BATCHED_ATTRIBUTE, BATCHED_VALUE, MAX_PULL, PeerError, WolverineDecoded, WolverineEndpointUri,
    WolverineError, WolverineMetadata, WolverinePubSubCodec, WolverinePubSubPeer, publish_time,
};
use crate::config::{NATIVE_CONTENT_TYPE, bounded_id};
use crate::protocol::{PubsubMessage, ReceivedMessage};
use crate::transport::publish_transport_error;
use crate::{
    Code, Error, Provision, Publisher, PubsubTransport, PullDefinition, Topology, TopologyError,
};

/// Configuration, receive, or response publication failure for typed invocation.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum InvocationError {
    /// Invalid invocation binding or duplicate/missing typed registration.
    #[error("invalid Pub/Sub typed invocation configuration")]
    Configuration,
    /// The delivery is not a supported request for this responder.
    #[error("unsupported Pub/Sub typed request")]
    UnsupportedRequest,
    /// The configured reply resource could not be verified.
    #[error(transparent)]
    Topology(#[from] TopologyError),
    /// A pull or Wolverine wire operation failed.
    #[error(transparent)]
    Peer(#[from] PeerError),
    /// The reply settlement was not confirmed.
    #[error("Pub/Sub reply acknowledgment failed: {0}")]
    Settlement(Code),
}

/// Brokered Wolverine typed request/reply for `BusBuilder::remote_invoker`.
///
/// One instance belongs to one tenant and one reply listener. Use a dedicated
/// return topic/subscription with broker permissions that restrict publishers
/// to the trusted peers. Pub/Sub does not attest the `source` or `tenant-id`
/// Wolverine headers; neither header is used to authorize a reply.
pub struct WolverinePubSubInvoker {
    state: Arc<Replies>,
    routes: PubsubTransport,
    codec: WolverinePubSubCodec,
    tenant: String,
    reply_uri: String,
    pairs: BTreeMap<(String, u32), ReplyType>,
}

/// Application-owned listener for a configured Pub/Sub reply subscription.
///
/// This adapter never creates, updates, or deletes the reply resources. Give
/// each live listener its own subscription so listeners cannot steal replies.
/// Dropping it closes the invoker even if the bus still holds an `Arc` to it.
pub struct WolverinePubSubReplyListener {
    state: Arc<Replies>,
    peer: WolverinePubSubPeer,
}

impl WolverinePubSubInvoker {
    /// Verifies the exact existing pull binding and derives the advertised
    /// `pubsub://PROJECT/TOPIC` from its configured topic, never from message
    /// headers. The subscription must be an ordinary, unfiltered pull binding.
    /// Provision it separately, then run and join the returned listener.
    pub async fn bind(
        topology: &Topology,
        replies: PullDefinition<'_>,
        codec: WolverinePubSubCodec,
        routes: PubsubTransport,
        tenant: &str,
        capacity: usize,
    ) -> Result<(Self, WolverinePubSubReplyListener), InvocationError> {
        if !(1..=100_000).contains(&capacity)
            || !bounded_id(tenant)
            || replies.ordering
            || replies.filter.is_some()
            || replies.dead_letters.is_some()
        {
            return Err(InvocationError::Configuration);
        }
        let reply_uri = topic_uri(replies.topic).ok_or(InvocationError::Configuration)?;
        let subscription = topology
            .pull_subscription(replies, Provision::External)
            .await?;
        let peer = topology.reply_peer(&subscription, codec.clone())?;
        let state = Arc::new(Replies {
            entries: Mutex::new(Some(HashMap::new())),
            capacity,
            stopped: Cancellation::new(),
        });
        Ok((
            Self {
                state: Arc::clone(&state),
                routes,
                codec,
                tenant: tenant.to_owned(),
                reply_uri,
                pairs: BTreeMap::new(),
            },
            WolverinePubSubReplyListener { state, peer },
        ))
    }

    /// Registers the exact wire aliases and reply version expected for a typed request.
    pub fn register<M>(&mut self) -> Result<(), InvocationError>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        let key = request_key::<M>();
        let reply = ReplyType::for_request::<M>(&self.codec)?;
        if self.pairs.contains_key(&key) {
            return Err(InvocationError::Configuration);
        }
        self.pairs.insert(key, reply);
        Ok(())
    }

    /// Returns the configured, verified topic URI advertised on outbound requests.
    pub fn reply_uri(&self) -> &str {
        &self.reply_uri
    }

    /// Returns the number of currently registered reply waiters (zero after stop).
    pub fn pending(&self) -> Result<usize, BusError> {
        Ok(self.state.entries()?.as_ref().map_or(0, HashMap::len))
    }
}

impl RemoteInvoker for WolverinePubSubInvoker {
    fn request<'a>(
        &'a self,
        destination: &'a str,
        context: &'a MessageContext,
        reply_contract: &'a str,
    ) -> BoxFuture<'a, Result<Envelope, BusError>> {
        Box::pin(async move {
            let original = context.envelope();
            original.require_legacy_dispatch()?;
            if context.origin().tenant() != self.tenant {
                return Err(TransportError::Rejected.into());
            }
            let publisher = self.routes.binding(destination, Some(&self.tenant))?;
            let reply = self
                .pairs
                .get(&(original.contract().to_owned(), original.version()))
                .filter(|reply| reply.contract == reply_contract)
                .ok_or(BusError::RemoteDisabled)?;
            // An application can invoke again with the same MessageContext.
            // Each wire invocation gets a new ID so a late reply to the old
            // attempt can never consume the new attempt's waiter.
            let request_id = Uuid::new_v4();
            let (_registration, receiver) = self.state.register(request_id, reply)?;
            let mut identity = original.metadata();
            identity.id = request_id;
            let request = Envelope::from_parts(
                identity,
                original.plaintext_payload()?.clone(),
                Default::default(),
            )?;
            let metadata = WolverineMetadata {
                correlation_id: Some(context.correlation_id().to_string()),
                conversation_id: Some(request_id),
                destination: topic_uri(publisher.topic()),
                reply_uri: Some(self.reply_uri.clone()),
                reply_requested: Some(reply.alias.clone()),
                accepted_content_types: vec![
                    self.codec.binding().codecs().default_media().to_owned(),
                ],
                ..WolverineMetadata::default()
            };
            let message = self
                .codec
                .encode_single(&request, &metadata, None, None)
                .map_err(|_| BusError::Invalid("invalid Wolverine Pub/Sub request"))?;
            tokio::select! {
                biased;
                () = self.state.stopped.cancelled() => Err(BusError::RemoteDisabled),
                result = async {
                    publisher
                        .publish_wolverine_raw(&self.tenant, message.data, message.attributes, message.ordering_key)
                        .await
                        .map_err(publish_transport_error)?;
                    receiver.await.map_err(|_| BusError::RemoteDisabled)?
                } => result,
            }
        })
    }
}

impl WolverinePubSubReplyListener {
    /// Pulls replies until the application signals shutdown or closes the
    /// signal. A reply is handed to its waiter before its broker ACK; late,
    /// duplicate, and invalid frames are also ACKed on this reply-only
    /// subscription. An unconfirmed ACK stops the listener with an error.
    /// Shutdown interrupts an outstanding pull and joins any ongoing ACK.
    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) -> Result<(), InvocationError> {
        let stopped = async {
            while !*shutdown.borrow_and_update() {
                if shutdown.changed().await.is_err() {
                    break;
                }
            }
        };
        tokio::pin!(stopped);
        loop {
            let deliveries = tokio::select! {
                biased;
                () = &mut stopped => return Ok(()),
                result = self.peer.pull(MAX_PULL) => match result {
                    Ok(deliveries) => deliveries,
                    Err(Error::Pull(Code::DeadlineExceeded)) => Vec::new(),
                    Err(error) => return Err(PeerError::from(error).into()),
                }
            };
            if deliveries.is_empty() {
                tokio::select! {
                    biased;
                    () = &mut stopped => return Ok(()),
                    () = tokio::time::sleep(Duration::from_millis(25)) => {}
                }
            } else {
                self.settle(deliveries).await?;
            }
        }
    }

    async fn settle(&self, deliveries: Vec<ReceivedMessage>) -> Result<(), InvocationError> {
        let handles: BTreeSet<_> = deliveries.iter().map(|item| item.ack_id.as_str()).collect();
        if handles.len() != deliveries.len() || handles.contains("") {
            return Err(PeerError::from(Error::InvalidResponse).into());
        }
        let mut ack_ids = Vec::with_capacity(deliveries.len());
        for delivery in deliveries {
            ack_ids.push(delivery.ack_id);
            // Decode independently so a malformed message can't starve other
            // replies delivered in the same pull or Wolverine batch.
            if let Some(message) = delivery.message
                && let Ok(replies) = self.decode_replies(&message)
            {
                for reply in replies {
                    self.state.complete(reply);
                }
            }
        }
        self.peer
            .acknowledge(ack_ids)
            .await
            .map_err(InvocationError::Settlement)
    }

    fn decode_replies(
        &self,
        message: &PubsubMessage,
    ) -> Result<Vec<WolverineDecoded>, WolverineError> {
        let codec = self.peer.codec();
        let Some(batch) = message.attributes.get(BATCHED_ATTRIBUTE) else {
            // A broker ID never substitutes for a missing Wolverine reply ID.
            return codec.decode(
                self.peer.subscription(),
                "",
                &message.data,
                &message.attributes,
                publish_time(message),
            );
        };
        // The stock buffered sender uses batches even when the request was
        // inline. A bad member doesn't prevent processing its valid siblings.
        if batch != BATCHED_VALUE
            || message
                .attributes
                .get("content-type")
                .is_some_and(|media| media.eq_ignore_ascii_case(NATIVE_CONTENT_TYPE))
        {
            return Err(WolverineError::Unsupported);
        }
        let binding = codec.binding();
        let limits = binding.limits();
        let raw = binary::decode_batch(&message.data, limits.binary)?;
        Ok(raw
            .into_iter()
            .filter_map(|member| {
                let metadata = WolverineMetadata::from_binary_envelope(&member, limits).ok()?;
                binding
                    .decode_wire_parts(metadata, None, &member.body, None, Some(member.sent_at))
                    .ok()
            })
            .collect())
    }
}

impl Drop for WolverinePubSubReplyListener {
    fn drop(&mut self) {
        if let Ok(mut entries) = self.state.entries() {
            entries.take();
        }
        self.state.stopped.cancel();
    }
}

struct ReplyType {
    contract: &'static str,
    version: u32,
    alias: String,
}

impl ReplyType {
    fn for_request<M>(codec: &WolverinePubSubCodec) -> Result<Self, InvocationError>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        let aliases = codec.binding().aliases();
        aliases
            .resolve_outgoing(M::NAME, M::VERSION)
            .map_err(PeerError::from)?;
        let alias = aliases
            .resolve_outgoing(M::Reply::NAME, M::Reply::VERSION)
            .map_err(PeerError::from)?;
        Ok(Self {
            contract: M::Reply::NAME,
            version: M::Reply::VERSION,
            alias: alias.to_owned(),
        })
    }
}

type Pending = HashMap<Uuid, PendingReply>;
type Completion = Result<Envelope, BusError>;

struct PendingReply {
    contract: &'static str,
    version: u32,
    sender: oneshot::Sender<Completion>,
}

struct Replies {
    entries: Mutex<Option<Pending>>,
    capacity: usize,
    stopped: Cancellation,
}

impl Replies {
    fn entries(&self) -> Result<std::sync::MutexGuard<'_, Option<Pending>>, BusError> {
        self.entries.lock().map_err(|_| BusError::RemoteDisabled)
    }

    fn register(
        &self,
        id: Uuid,
        reply: &ReplyType,
    ) -> Result<(Registration<'_>, oneshot::Receiver<Completion>), BusError> {
        let mut entries = self.entries()?;
        let pending = entries.as_mut().ok_or(BusError::RemoteDisabled)?;
        if pending.len() >= self.capacity || pending.contains_key(&id) {
            return Err(BusError::Invalid("Pub/Sub reply capacity exhausted"));
        }
        let (sender, receiver) = oneshot::channel();
        pending.insert(
            id,
            PendingReply {
                contract: reply.contract,
                version: reply.version,
                sender,
            },
        );
        Ok((Registration { state: self, id }, receiver))
    }

    fn complete(&self, reply: WolverineDecoded) {
        let (conversation, result) = match reply {
            WolverineDecoded::Message(message)
                if message.metadata.is_response
                    && message.metadata.id == Some(message.envelope.id())
                    && message.envelope.require_legacy_dispatch().is_ok() =>
            {
                (message.metadata.conversation_id, Ok(message.envelope))
            }
            WolverineDecoded::FailureAck { metadata, ack }
                if metadata.conversation_id == Some(ack.request_id) =>
            {
                (metadata.conversation_id, Err(BusError::RemoteFailure))
            }
            _ => return,
        };
        let (Some(id), Ok(mut entries)) = (conversation, self.entries()) else {
            return;
        };
        let Some(pending) = entries.as_mut() else {
            return;
        };
        if let Some(current) = pending.get(&id)
            && result.as_ref().is_ok_and(|response| {
                response.id() == id
                    || response.contract() != current.contract
                    || response.version() != current.version
            })
        {
            return;
        }
        if let Some(waiter) = pending.remove(&id) {
            let _ = waiter.sender.send(result);
        }
    }
}

struct Registration<'a> {
    state: &'a Replies,
    id: Uuid,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        if let Ok(mut entries) = self.state.entries()
            && let Some(pending) = entries.as_mut()
        {
            pending.remove(&self.id);
        }
    }
}

type Handler =
    Box<dyn Fn(&Envelope) -> BoxFuture<'static, Result<Envelope, BusError>> + Send + Sync>;

/// Runs registered typed local handlers and confirms normal Wolverine replies.
///
/// The application owns the request subscription and its settlement policy.
/// Acknowledge an original only after all of its request dispositions have
/// confirmed publication. A redelivery can execute the handler again.
pub struct WolverinePubSubResponder {
    runtime: Runtime,
    topology: Topology,
    codec: WolverinePubSubCodec,
    tenant: String,
    handlers: BTreeMap<(String, u32), (ReplyType, Handler)>,
}

impl WolverinePubSubResponder {
    /// Pins the configured tenant, project, channel and reply URI allowlist
    /// in the codec. A sender cannot choose the broker connection or credentials.
    pub fn new(
        runtime: Runtime,
        topology: Topology,
        codec: WolverinePubSubCodec,
        tenant: &str,
    ) -> Result<Self, InvocationError> {
        if !bounded_id(tenant) {
            return Err(InvocationError::Configuration);
        }
        Ok(Self {
            runtime,
            topology,
            codec,
            tenant: tenant.to_owned(),
            handlers: BTreeMap::new(),
        })
    }

    /// Enables a wire request/reply pair already handled by the local `Runtime`.
    pub fn register<M>(&mut self) -> Result<(), InvocationError>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        let key = request_key::<M>();
        if !self.runtime.has_request::<M>() || self.handlers.contains_key(&key) {
            return Err(InvocationError::Configuration);
        }
        let reply = ReplyType::for_request::<M>(&self.codec)?;
        let runtime = self.runtime.clone();
        let handler: Handler = Box::new(move |envelope| {
            let runtime = runtime.clone();
            let decoded = envelope.decode::<M>();
            Box::pin(async move {
                let result = runtime
                    .invoke(decoded?)
                    .await
                    .map_err(|_| BusError::RemoteFailure)?;
                Ok(Envelope::encode(&result)?)
            })
        });
        self.handlers.insert(key, (reply, handler));
        Ok(())
    }

    /// Handles a decoded request from the application's trusted ingress,
    /// returning the broker ID of the confirmed typed reply or failure ACK.
    /// Non-requests are refused without executing a handler or settling.
    pub async fn respond(&self, delivery: &WolverineDecoded) -> Result<String, InvocationError> {
        let WolverineDecoded::Message(message) = delivery else {
            return Err(InvocationError::UnsupportedRequest);
        };
        let request = &message.envelope;
        let request_id = request.id();
        let metadata = &message.metadata;
        if metadata.is_response
            || metadata.id != Some(request_id)
            || metadata.conversation_id != Some(request_id)
            || request.require_legacy_dispatch().is_err()
        {
            return Err(InvocationError::UnsupportedRequest);
        }
        let (_, handler) = self
            .handlers
            .get(&(request.contract().to_owned(), request.version()))
            .filter(|(reply, _)| metadata.reply_requested.as_deref() == Some(reply.alias.as_str()))
            .ok_or(InvocationError::UnsupportedRequest)?;
        let (project, topic) = self
            .codec
            .validate_reply_topic(metadata)
            .map_err(PeerError::from)?;
        let resource =
            WolverinePubSubCodec::topic_resource(&project, &topic).map_err(PeerError::from)?;
        let publisher = self
            .topology
            .reply_publisher(&resource, &self.tenant)
            .map_err(PeerError::from)?;
        let mut response =
            WolverineMetadata::for_response(metadata, request_id, Uuid::new_v4(), Utc::now());
        response.destination = topic_uri(&resource);
        let result = match handler(request).await {
            Ok(envelope) => {
                let message = self
                    .codec
                    .encode_single(&envelope, &response, None, None)
                    .map_err(PeerError::from)?;
                publisher
                    .publish_wolverine_raw(
                        &self.tenant,
                        message.data,
                        message.attributes,
                        message.ordering_key,
                    )
                    .await
                    .map_err(PeerError::from)
            }
            Err(BusError::RemoteFailure) => {
                self.publish_failure(&publisher, request_id, response).await
            }
            Err(_) => return Err(InvocationError::UnsupportedRequest),
        };
        Ok(result?)
    }

    async fn publish_failure(
        &self,
        publisher: &Publisher,
        request_id: Uuid,
        mut metadata: WolverineMetadata,
    ) -> Result<String, PeerError> {
        metadata.message_type = Some(FAILURE_ACKNOWLEDGEMENT_TYPE.to_owned());
        metadata.content_type = Some(WOLVERINE_INTRINSIC_MEDIA.to_owned());
        let data = binary::encode_failure_ack(
            &FailureAcknowledgement {
                request_id,
                message: "remote handler failed".to_owned(),
            },
            self.codec.binding().limits().max_failure_ack_bytes,
        )?;
        let attributes = metadata.to_broker_headers(true)?.into_iter().collect();
        Ok(publisher
            .publish_wolverine_raw(&self.tenant, data, attributes, String::new())
            .await?)
    }
}

fn request_key<M: WireMessage>() -> (String, u32) {
    (M::NAME.to_owned(), M::VERSION)
}

fn topic_uri(resource: &str) -> Option<String> {
    let (project, topic) = resource.strip_prefix("projects/")?.split_once("/topics/")?;
    let uri = WolverineEndpointUri::PubSubTopic {
        project: project.to_owned(),
        topic: topic.to_owned(),
    };
    let raw = uri.to_string();
    (WolverineEndpointUri::parse(&raw).ok()? == uri).then_some(raw)
}
