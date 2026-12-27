//! Opt-in Wolverine 6.62.0 TCP batches on explicitly paired loopback endpoints.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use raddle::SubscriptionName;
use raddle::conversation::{ReplyHub, ReplyWaiter};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_serialization::wolverine::binary::{WolverineBinaryLimits, decode_batch, encode_batch};
use raddle_serialization::wolverine::{
    WolverineControlKind, WolverineDecoded, WolverineEndpointBinding, WolverineEnvelope,
    WolverineMetadata,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::{Error, Limits};

pub mod commands;

// The released protocol preserves the original Rhino Queues spelling.
const RECEIVED: &[u8; 16] = b"R\0e\0c\0i\0e\0v\0e\0d\0";
const ACKNOWLEDGED: &[u8; 24] = b"A\0c\0k\0n\0o\0w\0l\0e\0d\0g\0e\0d\0";
const DESERIALIZATION_FAILURE: &[u8; 16] = b"F\0a\0i\0l\0D\0e\0s\0r\0";
const PROCESSING_FAILURE: &[u8; 16] = b"F\0a\0i\0l\0P\0r\0c\0s\0";
const NO_QUEUE: &[u8; 16] = b"Q\0u\0-\0E\0x\0i\0s\0t\0";

/// Application admission for a decoded Wolverine envelope. The listener owns
/// the batch handshake. The application owns the actual custody boundary.
pub trait Consumer: Send + Sync + 'static {
    /// Accept one message through the registered application endpoint.
    fn accept(&self, message: &WolverineEnvelope)
    -> impl Future<Output = Result<(), Error>> + Send;

    /// Observe the sender's final `Acknowledged` for an accepted application
    /// envelope. This is transport evidence, not a durable or business result.
    fn acknowledged(&self, _message: &WolverineEnvelope) {}
}

struct Route {
    alias: String,
    peer: SocketAddr,
    peer_uri: String,
    reply_uri: String,
    binding: Arc<WolverineEndpointBinding>,
    limits: Limits,
    binary: WolverineBinaryLimits,
    sending: Semaphore,
    replies: ReplyHub,
}

/// A send and request/reply handle for one fixed peer. Wire values never select
/// a connection. Loopback supplies no peer authentication.
#[derive(Clone)]
pub struct WolverineTcp(Arc<Route>);

/// The caller-owned receiver paired with a [`WolverineTcp`] handle.
pub struct Receiver {
    listener: TcpListener,
    route: WolverineTcp,
}

/// A request whose transport handshake succeeded. Application reply arrival is
/// separate. Dropping this handle releases the bounded reply registration.
pub struct PendingReply {
    waiter: ReplyWaiter,
    deadline: Instant,
    version: u32,
}

impl PendingReply {
    /// Awaits the correlated response. A timeout does not authorize replay.
    pub async fn wait(self) -> Result<Envelope, Error> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        let reply = self
            .waiter
            .wait(remaining)
            .await
            .map_err(|_| Error::Reply)?;
        if reply.version() != self.version {
            return Err(Error::Reply);
        }
        Ok(reply)
    }
}

impl WolverineTcp {
    /// Binds a numeric loopback listener and one numeric loopback peer. Port
    /// zero is allowed for the listener; the actual address is advertised.
    pub async fn bind(
        alias: &str,
        listen: SocketAddr,
        peer: SocketAddr,
        binding: Arc<WolverineEndpointBinding>,
        limits: Limits,
    ) -> Result<(Self, Receiver), Error> {
        limits.validate()?;
        SubscriptionName::try_new(alias).map_err(|_| Error::Configuration)?;
        if !listen.ip().is_loopback()
            || !peer.ip().is_loopback()
            || peer.port() == 0
            || listen == peer
        {
            return Err(Error::Configuration);
        }
        let listener = TcpListener::bind(listen)
            .await
            .map_err(|_| Error::Configuration)?;
        let local = listener.local_addr().map_err(|_| Error::Configuration)?;
        if local == peer {
            return Err(Error::Configuration);
        }
        let mut binary = binding.limits().binary;
        binary.max_batch_envelopes = binary.max_batch_envelopes.min(limits.batch_messages);
        binary.max_body_bytes = binary.max_body_bytes.min(limits.envelope.max_bytes);
        binary.max_total_frame_bytes = binary.max_total_frame_bytes.min(limits.batch_bytes);
        let route = Self(Arc::new(Route {
            alias: alias.to_owned(),
            peer,
            peer_uri: format!("tcp://{peer}/"),
            reply_uri: format!("tcp://{local}/"),
            binding,
            limits,
            binary,
            sending: Semaphore::new(limits.connections),
            replies: ReplyHub::try_new(limits.connections).map_err(|_| Error::Configuration)?,
        }));
        Ok((route.clone(), Receiver { listener, route }))
    }

    /// Publishes one typed request as a Wolverine batch. A successful return
    /// means the receipt completed, not that the remote handler has replied.
    pub async fn send_request<R: WireMessage>(
        &self,
        original: &Envelope,
        correlation: Option<&str>,
    ) -> Result<PendingReply, Error> {
        let deadline = Instant::now() + self.0.limits.deadline;
        let reply_alias = self
            .0
            .binding
            .aliases()
            .resolve_outgoing(R::NAME, R::VERSION)
            .map_err(|_| Error::Configuration)?;
        let waiter = self
            .0
            .replies
            .register(original.id(), &self.0.alias, R::NAME)
            .map_err(|_| Error::Configuration)?;
        self.send(
            original,
            WolverineMetadata {
                conversation_id: Some(original.id()),
                correlation_id: correlation.map(str::to_owned),
                reply_requested: Some(reply_alias.to_owned()),
                reply_uri: Some(self.0.reply_uri.clone()),
                ..WolverineMetadata::default()
            },
            deadline,
        )
        .await?;
        Ok(PendingReply {
            waiter,
            deadline,
            version: R::VERSION,
        })
    }

    /// Sends a typed handler result to the fixed opposite endpoint. The input
    /// must request its registered alias and name exactly the configured URI.
    /// A reply has its own identity and names the original as its conversation.
    pub async fn reply(
        &self,
        request: &WolverineMetadata,
        response: &Envelope,
    ) -> Result<(), Error> {
        self.check_request(request)?;
        let requested = request.reply_requested.as_deref().ok_or(Error::Rejected)?;
        let original = request
            .id
            .filter(|id| !id.is_nil())
            .ok_or(Error::Rejected)?;
        let alias = self
            .0
            .binding
            .aliases()
            .resolve_outgoing(response.contract(), response.version())
            .map_err(|_| Error::Rejected)?;
        if request.is_response || requested != alias || response.id() == original {
            return Err(Error::Rejected);
        }
        self.send(
            response,
            WolverineMetadata {
                conversation_id: Some(original),
                correlation_id: request.correlation_id.clone(),
                is_response: true,
                ..WolverineMetadata::default()
            },
            Instant::now() + self.0.limits.deadline,
        )
        .await
    }

    fn check_request(&self, metadata: &WolverineMetadata) -> Result<(), Error> {
        if metadata
            .reply_uri
            .as_ref()
            .is_some_and(|uri| uri != &self.0.peer_uri)
        {
            return Err(Error::Rejected);
        }
        if let Some(alias) = metadata.reply_requested.as_deref()
            && (metadata.is_response
                || metadata.reply_uri.is_none()
                || self
                    .0
                    .binding
                    .aliases()
                    .resolve_incoming(Some(alias))
                    .is_err())
        {
            return Err(Error::Rejected);
        }
        Ok(())
    }

    async fn send(
        &self,
        envelope: &Envelope,
        mut metadata: WolverineMetadata,
        deadline: Instant,
    ) -> Result<(), Error> {
        let _permit = self.0.sending.try_acquire().map_err(|_| Error::Uncertain)?;
        envelope
            .validate(self.0.limits.envelope)
            .map_err(|_| Error::Rejected)?;
        let (alias, media, body) = self
            .0
            .binding
            .encode_wire_parts(envelope, &metadata, None)
            .map_err(|_| Error::Rejected)?;
        metadata.id = Some(envelope.id());
        metadata.sent_at = Some(envelope.created_at());
        metadata.message_type = Some(alias);
        metadata.content_type = Some(media);
        let frame = metadata
            .to_raw_binary_envelope(envelope.created_at(), body)
            .map_err(|_| Error::Rejected)?;
        let batch = encode_batch(&[frame], self.0.binary).map_err(|_| Error::Rejected)?;
        timeout_at(deadline, send_batch(self.0.peer, &batch))
            .await
            .map_err(|_| Error::Uncertain)?
    }
}

impl Transport for WolverineTcp {
    fn preflight_publish(
        &self,
        destination: &str,
        _tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        if destination == self.0.alias {
            Ok(())
        } else {
            Err(TransportError::Rejected)
        }
    }

    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.preflight_publish(destination, None)?;
        self.send(
            envelope,
            WolverineMetadata::default(),
            Instant::now() + self.0.limits.deadline,
        )
        .await
        .map_err(|error| match error {
            Error::Rejected | Error::Configuration => TransportError::Rejected,
            _ => TransportError::Transient,
        })
    }
}

impl Receiver {
    /// The bound socket address, including any port chosen by the OS.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Runs one bounded listener. Cancelling stops admission and joins all
    /// owned connection tasks; already accepted application work isn't undone.
    pub async fn run<C: Consumer>(
        self,
        consumer: Arc<C>,
        cancellation: CancellationToken,
    ) -> Result<(), Error> {
        self.run_with(cancellation, move |stream, route| {
            let consumer = Arc::clone(&consumer);
            async move { serve(stream, &route, &*consumer).await }
        })
        .await
    }

    async fn run_with<F, Fut>(
        self,
        cancellation: CancellationToken,
        serve_connection: F,
    ) -> Result<(), Error>
    where
        F: Fn(TcpStream, WolverineTcp) -> Fut + Send + Sync,
        Fut: Future<Output = Result<(), Error>> + Send + 'static,
    {
        let mut connections = JoinSet::new();
        let result = loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => break Ok(()),
                _ = connections.join_next(), if !connections.is_empty() => {},
                accepted = self.listener.accept(), if connections.len() < self.route.0.limits.connections => {
                    let Ok((stream, address)) = accepted else { break Err(Error::Uncertain) };
                    if address.ip() != self.route.0.peer.ip() {
                        continue;
                    }
                    let route = self.route.clone();
                    let deadline = Instant::now() + route.0.limits.deadline;
                    let job = serve_connection(stream, route);
                    connections.spawn(async move {
                        let _ = timeout_at(deadline, job).await;
                    });
                }
            }
        };
        connections.shutdown().await;
        result
    }
}

async fn send_batch(peer: SocketAddr, batch: &[u8]) -> Result<(), Error> {
    let mut stream = TcpStream::connect(peer)
        .await
        .map_err(|_| Error::Uncertain)?;
    let length = i32::try_from(batch.len()).map_err(|_| Error::Configuration)?;
    stream
        .write_i32_le(length)
        .await
        .map_err(|_| Error::Uncertain)?;
    stream
        .write_all(batch)
        .await
        .map_err(|_| Error::Uncertain)?;
    let mut received = [0; RECEIVED.len()];
    stream
        .read_exact(&mut received)
        .await
        .map_err(|_| Error::Uncertain)?;
    match &received {
        RECEIVED => stream
            .write_all(ACKNOWLEDGED)
            .await
            .map_err(|_| Error::Uncertain),
        DESERIALIZATION_FAILURE | NO_QUEUE => Err(Error::Rejected),
        _ => Err(Error::Uncertain),
    }
}

async fn read_frames(
    stream: &mut TcpStream,
    route: &WolverineTcp,
) -> Result<Option<Vec<raddle_serialization::wolverine::binary::RawBinaryEnvelope>>, Error> {
    let length = stream.read_i32_le().await.map_err(|_| Error::Uncertain)?;
    if length == 0 {
        return Ok(None);
    }
    let length = usize::try_from(length).map_err(|_| Error::Rejected)?;
    if !(4..=route.0.binary.max_total_frame_bytes).contains(&length) {
        return Err(Error::Rejected);
    }
    let mut batch = vec![0; length];
    stream
        .read_exact(&mut batch)
        .await
        .map_err(|_| Error::Uncertain)?;
    let frames = decode_batch(&batch, route.0.binary).map_err(|_| Error::Rejected)?;
    if frames.is_empty() {
        return Err(Error::Rejected);
    }
    Ok(Some(frames))
}

async fn receive_batch(
    stream: &mut TcpStream,
    route: &WolverineTcp,
) -> Result<Option<Vec<WolverineDecoded>>, Error> {
    let Some(frames) = read_frames(stream, route).await? else {
        return Ok(None);
    };
    let binding = &route.0.binding;
    let messages = frames
        .iter()
        .map(|raw| {
            let metadata = WolverineMetadata::from_binary_envelope(raw, binding.limits())?;
            binding.decode_wire_parts(metadata, None, &raw.body, None, Some(raw.sent_at))
        })
        .collect::<Result<_, _>>()
        .map_err(|_| Error::Rejected)?;
    Ok(Some(messages))
}

async fn serve<C: Consumer>(
    mut stream: TcpStream,
    route: &WolverineTcp,
    consumer: &C,
) -> Result<(), Error> {
    let messages = match receive_batch(&mut stream, route).await {
        Ok(Some(messages)) => messages,
        Ok(None) => return Ok(()),
        Err(Error::Rejected) => return refuse(&mut stream, DESERIALIZATION_FAILURE).await,
        Err(error) => return Err(error),
    };
    if matches!(
        &messages[..],
        [WolverineDecoded::Control {
            kind: WolverineControlKind::Ping,
            ..
        }]
    ) {
        return acknowledge(&mut stream).await;
    }
    let Ok(batch) = messages
        .iter()
        .map(|entry| match entry {
            WolverineDecoded::Message(message) => {
                message
                    .envelope
                    .validate(route.0.limits.envelope)
                    .map_err(|_| Error::Rejected)?;
                route.check_request(&message.metadata)?;
                Ok(message)
            }
            _ => Err(Error::Rejected),
        })
        .collect::<Result<Vec<_>, _>>()
    else {
        return refuse(&mut stream, PROCESSING_FAILURE).await;
    };
    for message in &batch {
        if admit(route, consumer, message).await.is_err() {
            return refuse(&mut stream, PROCESSING_FAILURE).await;
        }
    }
    acknowledge(&mut stream).await?;
    for message in batch {
        consumer.acknowledged(message);
    }
    Ok(())
}

async fn admit<C: Consumer>(
    route: &WolverineTcp,
    consumer: &C,
    message: &WolverineEnvelope,
) -> Result<(), Error> {
    if !message.metadata.is_response {
        return consumer.accept(message).await;
    }
    let conversation = message
        .metadata
        .conversation_id
        .filter(|id| !id.is_nil())
        .ok_or(Error::Rejected)?;
    if message.envelope.id() == conversation {
        return Err(Error::Rejected);
    }
    let reply = message
        .envelope
        .clone()
        .correlated(conversation, conversation)
        .map_err(|_| Error::Rejected)?;
    // An independently authenticated peer requires external protection. This
    // opt-in loopback profile only identifies the configured application lane.
    if !route
        .0
        .replies
        .deliver(&route.0.alias, reply)
        .map_err(|_| Error::Uncertain)?
    {
        return Err(Error::Rejected);
    }
    Ok(())
}

async fn refuse(stream: &mut TcpStream, status: &[u8; 16]) -> Result<(), Error> {
    stream.write_all(status).await.map_err(|_| Error::Uncertain)
}

async fn acknowledge(stream: &mut TcpStream) -> Result<(), Error> {
    stream
        .write_all(RECEIVED)
        .await
        .map_err(|_| Error::Uncertain)?;
    let mut acknowledgement = [0; ACKNOWLEDGED.len()];
    stream
        .read_exact(&mut acknowledgement)
        .await
        .map_err(|_| Error::Uncertain)?;
    if &acknowledgement != ACKNOWLEDGED {
        return Err(Error::Uncertain);
    }
    Ok(())
}
