//! Dedicated, single-command Wolverine TCP endpoints. The listener and its
//! peer must be isolated independently: a loopback IP is not authentication.

use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use raddle_serialization::wolverine::binary::{
    FAILURE_ACKNOWLEDGEMENT_TYPE, FailureAcknowledgement, PING_MESSAGE_TYPE,
    WOLVERINE_INTRINSIC_MEDIA, decode_failure_ack, encode_failure_ack,
};
use tokio::sync::oneshot;
use uuid::Uuid;

use super::{
    Arc, DESERIALIZATION_FAILURE, Envelope, Error, Future, Instant, Limits, PROCESSING_FAILURE,
    Receiver, SocketAddr, TcpStream, WireMessage, WolverineDecoded, WolverineEndpointBinding,
    WolverineMetadata, WolverineTcp, acknowledge, encode_batch, read_frames, refuse, send_batch,
    timeout_at,
};
use tokio_util::sync::CancellationToken;

const SUCCESS: &str = "Wolverine.Runtime.RemoteInvocation.Acknowledgement";
const FAILURE_TEXT: &str = "Command failed";
// Never evict an identity and then redispatch a delayed copy within this session.
const SESSION_IDS: usize = 65_536;

/// Terminal handler verdict. An indeterminate outcome must instead return
/// `Err(Error::Uncertain)`; it must never produce a failure acknowledgement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    /// The handler completed its work.
    Completed,
    /// A definite terminal error. No exception details cross this API.
    Failed,
}

/// A correlated, independently addressed intrinsic acknowledgement.
#[derive(Debug)]
pub struct Completion {
    /// Identity of the acknowledgement, distinct from its cause.
    pub id: Uuid,
    /// The command's envelope ID, also the conversation and body RequestId.
    pub request_id: Uuid,
    /// Terminal outcome, independent of the transport handshake.
    pub outcome: Outcome,
}

struct Slot {
    deadline: Instant,
    sender: oneshot::Sender<Completion>,
}

#[derive(Default)]
struct Session {
    used: HashSet<Uuid>,
    waiting: HashMap<Uuid, Slot>,
}

impl Session {
    fn reserve(&mut self, id: Uuid, outbound: bool) -> Result<(), Error> {
        // Each outstanding request already owns room for its eventual ACK.
        let occupied = self.used.len() + self.waiting.len() + usize::from(outbound);
        if id.is_nil() || occupied >= SESSION_IDS || !self.used.insert(id) {
            return Err(Error::Rejected);
        }
        Ok(())
    }

    fn take(&mut self, completion: &Completion) -> Result<Slot, Error> {
        let id = completion.request_id;
        let slot = self.waiting.get(&id).ok_or(Error::Rejected)?;
        if slot.deadline <= Instant::now() || slot.sender.is_closed() {
            return Err(Error::Rejected);
        }
        if completion.id.is_nil() || !self.used.insert(completion.id) {
            return Err(Error::Rejected);
        }
        self.waiting.remove(&id).ok_or(Error::Rejected)
    }
}

/// A command has a TCP receipt, but its outcome may still be unknown.
/// Dropping this handle cancels only the wait, never the remote work.
pub struct PendingCommand {
    session: Arc<Mutex<Session>>,
    id: Uuid,
    deadline: Instant,
    receiver: oneshot::Receiver<Completion>,
}

impl Drop for PendingCommand {
    fn drop(&mut self) {
        if let Ok(mut session) = self.session.lock() {
            session.waiting.remove(&self.id);
        }
    }
}

impl PendingCommand {
    /// Uses the original send deadline. Timeout is not permission to retry.
    pub async fn wait(mut self) -> Result<Completion, Error> {
        timeout_at(self.deadline, &mut self.receiver)
            .await
            .map_err(|_| Error::Uncertain)?
            .map_err(|_| Error::Uncertain)
    }
}

/// One fixed command contract on a dedicated, externally secured peer pair.
pub struct Commands<M> {
    route: WolverineTcp,
    session: Arc<Mutex<Session>>,
    marker: PhantomData<M>,
}

/// Caller-owned listener for the paired command route.
pub struct CommandReceiver<M> {
    listener: Receiver,
    commands: Arc<Commands<M>>,
}

impl<M: WireMessage> Commands<M> {
    /// Bind one trusted peer. The supplied binding must explicitly map `M`.
    pub async fn bind(
        alias: &str,
        listen: SocketAddr,
        peer: SocketAddr,
        binding: Arc<WolverineEndpointBinding>,
        limits: Limits,
    ) -> Result<(Arc<Self>, CommandReceiver<M>), Error> {
        let name = binding
            .aliases()
            .resolve_outgoing(M::NAME, M::VERSION)
            .map_err(|_| Error::Configuration)?;
        if name == SUCCESS || name == FAILURE_ACKNOWLEDGEMENT_TYPE {
            return Err(Error::Configuration);
        }
        let (route, listener) = WolverineTcp::bind(alias, listen, peer, binding, limits).await?;
        let commands = Arc::new(Self {
            route,
            session: Arc::default(),
            marker: PhantomData,
        });
        Ok((commands.clone(), CommandReceiver { listener, commands }))
    }

    /// Register before sending exactly once. Keep the input identity even
    /// when the transport fails: no resend or fallback is attempted.
    pub async fn send_command(&self, command: &Envelope) -> Result<PendingCommand, Error> {
        if command.contract() != M::NAME || command.version() != M::VERSION {
            return Err(Error::Rejected);
        }
        let route = &self.route.0;
        let deadline = Instant::now() + route.limits.deadline;
        let id = command.id();
        let (sender, receiver) = oneshot::channel();
        {
            let mut session = self.session.lock().map_err(|_| Error::Uncertain)?;
            if session.waiting.len() >= route.limits.connections {
                return Err(Error::Configuration);
            }
            session.reserve(id, true)?;
            session.waiting.insert(id, Slot { deadline, sender });
        }
        let pending = PendingCommand {
            session: self.session.clone(),
            id,
            deadline,
            receiver,
        };
        self.route
            .send(
                command,
                WolverineMetadata {
                    conversation_id: Some(id),
                    correlation_id: Some(id.to_string()),
                    destination: Some(route.peer_uri.clone()),
                    deliver_by: Some(
                        Utc::now()
                            + chrono::Duration::from_std(route.limits.deadline)
                                .map_err(|_| Error::Configuration)?,
                    ),
                    reply_uri: Some(route.reply_uri.clone()),
                    ack_requested: true,
                    ..Default::default()
                },
                deadline,
            )
            .await?;
        Ok(pending)
    }

    async fn respond(
        &self,
        request: WolverineMetadata,
        id: Uuid,
        outcome: Outcome,
    ) -> Result<(), Error> {
        let route = &self.route.0;
        let _permit = route.sending.try_acquire().map_err(|_| Error::Uncertain)?;
        let now = Utc::now();
        let (kind, body) = match outcome {
            Outcome::Completed => {
                let mut bytes = id.to_bytes_le().to_vec();
                // DateTimeOffset.ToString("O"): exactly seven fractional digits.
                let stamp = format!(
                    "{}.{:07}+00:00",
                    now.format("%Y-%m-%dT%H:%M:%S"),
                    now.timestamp_subsec_nanos() / 100
                );
                bytes.extend_from_slice(stamp.as_bytes());
                (SUCCESS, bytes)
            }
            Outcome::Failed => (
                FAILURE_ACKNOWLEDGEMENT_TYPE,
                encode_failure_ack(
                    &FailureAcknowledgement {
                        request_id: id,
                        message: FAILURE_TEXT.into(),
                    },
                    route.binding.limits().max_failure_ack_bytes,
                )
                .map_err(|_| Error::Configuration)?,
            ),
        };
        let meta = WolverineMetadata {
            id: Some(Uuid::new_v4()),
            sent_at: Some(now),
            conversation_id: Some(id),
            correlation_id: request.correlation_id,
            causation_id: Some(id.to_string()),
            destination: Some(route.peer_uri.clone()),
            message_type: Some(kind.into()),
            content_type: Some(WOLVERINE_INTRINSIC_MEDIA.into()),
            ..Default::default()
        };
        let frame = meta
            .to_raw_binary_envelope(now, body)
            .map_err(|_| Error::Rejected)?;
        let batch = encode_batch(&[frame], route.binary).map_err(|_| Error::Rejected)?;
        send_batch(route.peer, &batch).await
    }
}

fn completion(meta: &WolverineMetadata, body: &[u8], limit: usize) -> Result<Completion, Error> {
    let id = meta.id.filter(|id| !id.is_nil()).ok_or(Error::Rejected)?;
    let request_id = meta
        .conversation_id
        .filter(|v| !v.is_nil() && *v != id)
        .ok_or(Error::Rejected)?;
    let cause = request_id.to_string();
    if meta.ack_requested
        || meta.reply_requested.is_some()
        || meta.is_response
        || meta.correlation_id.as_ref() != Some(&cause)
        || meta.causation_id.as_ref().is_some_and(|s| s != &cause)
        || meta.content_type.as_deref() != Some(WOLVERINE_INTRINSIC_MEDIA)
        || !body.starts_with(&request_id.to_bytes_le())
    {
        return Err(Error::Rejected);
    }
    let outcome = match meta.message_type.as_deref() {
        Some(SUCCESS) => {
            let stamp = std::str::from_utf8(&body[16..]).map_err(|_| Error::Rejected)?;
            if stamp.len() != 33 || DateTime::parse_from_rfc3339(stamp).is_err() {
                return Err(Error::Rejected);
            }
            Outcome::Completed
        }
        Some(FAILURE_ACKNOWLEDGEMENT_TYPE) => {
            decode_failure_ack(body, limit).map_err(|_| Error::Rejected)?;
            Outcome::Failed
        }
        _ => return Err(Error::Rejected),
    };
    Ok(Completion {
        id,
        request_id,
        outcome,
    })
}

impl<M: WireMessage> CommandReceiver<M> {
    /// The actual listener address when binding port zero.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Run a single-command endpoint. Invoke the registered handler only
    /// after the request handshake. Cancellation joins connection tasks;
    /// interrupted work has no implied outcome.
    pub async fn run<F, Fut>(self, handler: F, cancellation: CancellationToken) -> Result<(), Error>
    where
        F: Fn(Uuid, M) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Outcome, Error>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.listener
            .run_with(cancellation, move |mut stream, route| {
                let commands = self.commands.clone();
                let handler = handler.clone();
                async move {
                    let frames = match read_frames(&mut stream, &route).await {
                        Ok(None) => return Ok(()),
                        Ok(Some(frames)) if frames.len() == 1 => frames,
                        _ => return refuse(&mut stream, DESERIALIZATION_FAILURE).await,
                    };
                    let raw = &frames[0];
                    let binding = &route.0.binding;
                    let limits = binding.limits();
                    let Ok(meta) = WolverineMetadata::from_binary_envelope(raw, limits) else {
                        return refuse(&mut stream, DESERIALIZATION_FAILURE).await;
                    };
                    if matches!(
                        meta.message_type.as_deref(),
                        Some(PING_MESSAGE_TYPE | "ping")
                    ) {
                        return acknowledge(&mut stream).await;
                    }
                    if route.check_request(&meta).is_err()
                        || meta.destination.as_deref() != Some(route.0.reply_uri.as_str())
                    {
                        return refuse(&mut stream, PROCESSING_FAILURE).await;
                    }
                    if matches!(
                        meta.message_type.as_deref(),
                        Some(SUCCESS | FAILURE_ACKNOWLEDGEMENT_TYPE)
                    ) {
                        let result = completion(&meta, &raw.body, limits.max_failure_ack_bytes)
                            .and_then(|value| {
                                let slot = commands
                                    .session
                                    .lock()
                                    .map_err(|_| Error::Uncertain)?
                                    .take(&value)?;
                                Ok((value, slot))
                            });
                        let Ok((value, slot)) = result else {
                            return refuse(&mut stream, PROCESSING_FAILURE).await;
                        };
                        timeout_at(slot.deadline, acknowledge(&mut stream))
                            .await
                            .map_err(|_| Error::Uncertain)??;
                        if Instant::now() >= slot.deadline {
                            return Err(Error::Uncertain);
                        }
                        return slot.sender.send(value).map_err(|_| Error::Uncertain);
                    }
                    let alias = binding
                        .aliases()
                        .resolve_outgoing(M::NAME, M::VERSION)
                        .map_err(|_| Error::Configuration)?;
                    if meta.message_type.as_deref() != Some(alias)
                        || meta.deliver_by.is_some_and(|at| at <= Utc::now())
                    {
                        return refuse(&mut stream, PROCESSING_FAILURE).await;
                    }
                    let decoded = binding.decode_wire_parts(
                        meta.clone(),
                        None,
                        &raw.body,
                        None,
                        Some(raw.sent_at),
                    );
                    let Ok(WolverineDecoded::Message(message)) = decoded else {
                        return refuse(&mut stream, DESERIALIZATION_FAILURE).await;
                    };
                    let id = message.envelope.id();
                    if meta.id != Some(id)
                        || meta.conversation_id != Some(id)
                        || !meta.ack_requested
                        || meta.reply_uri.is_none()
                        || meta.reply_requested.is_some()
                        || meta.is_response
                        || message.envelope.validate(route.0.limits.envelope).is_err()
                    {
                        return refuse(&mut stream, PROCESSING_FAILURE).await;
                    }
                    let Ok(command) = message.envelope.decode::<M>() else {
                        return refuse(&mut stream, DESERIALIZATION_FAILURE).await;
                    };
                    let reserved = commands
                        .session
                        .lock()
                        .map_err(|_| Error::Uncertain)?
                        .reserve(id, false);
                    if reserved.is_err() {
                        return refuse(&mut stream, PROCESSING_FAILURE).await;
                    }
                    acknowledge(&mut stream).await?;
                    if meta.deliver_by.is_some_and(|at| at <= Utc::now()) {
                        return Err(Error::Uncertain);
                    }
                    let verdict = handler(id, command).await?;
                    commands.respond(meta, id, verdict).await
                }
            })
            .await
    }
}

#[cfg(test)]
mod tests;
