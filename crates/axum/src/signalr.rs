//! Server and client messaging over the SignalR JSON Hub Protocol.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::extract::{OriginalUri, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::Utc;
use futures_util::SinkExt;
use raddle::wire::Envelope;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Semaphore, broadcast, mpsc};
use tokio::time::{self, timeout};

#[cfg(feature = "signalr-client")]
pub mod client;
#[cfg(feature = "transport-messaging")]
mod ingress;
mod negotiation;
#[cfg(feature = "transport-messaging")]
use axum::Extension;
#[cfg(feature = "transport-messaging")]
use raddle::wire::WireMessage;
#[cfg(feature = "transport-messaging")]
use raddle_messaging::MessageBus;

#[cfg(feature = "transport-messaging")]
mod caller;
#[cfg(feature = "transport-messaging")]
pub use caller::{ReplyError, respond_to_caller};
mod coalescing;
pub use coalescing::{CoalescingError, CoalescingOptions, CoalescingPublisher, CoalescingWorker};
#[cfg(feature = "transport-messaging")]
mod connection;
#[cfg(feature = "transport-messaging")]
pub use connection::{
    ConnectionPublishError, ConnectionSelector, ConnectionTarget, calling_connection,
    calling_connection_selector,
};
#[cfg(feature = "transport-messaging")]
mod group;
#[cfg(feature = "transport-messaging")]
pub use group::{GroupError, GroupPublication, add_caller_to_group, remove_caller_from_group};
#[cfg(feature = "transport-messaging")]
mod returns;
#[cfg(feature = "transport-messaging")]
pub use returns::ReturnAudience;

const SEPARATOR: char = '\u{1e}';
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const KEEP_ALIVE: Duration = Duration::from_secs(15);
const MAX_FRAME_BYTES: usize = 1024 * 1024;
const DEFAULT_PUBLICATION_OPERATION: &str = "ReceiveMessage";
const RECEIVE_COALESCED_MESSAGES: &str = "ReceiveCoalescedMessages";

/// Maximum WebSocket text message size accepted from a client. The native
/// client checks the same limit for an invocation, including its record separator.
pub const MAX_CLIENT_INVOCATION_BYTES: usize = 4 * 1024;

/// Configuration or outbound message refusal.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The configured CloudEvents source is empty, too long or contains controls.
    #[error("invalid SignalR event source")]
    InvalidSource,
    /// A publication target is invalid or reserved for the batch protocol.
    #[error("invalid SignalR publication operation")]
    InvalidPublicationOperation,
    /// This JSON profile does not represent the supplied envelope.
    #[error("unsupported SignalR envelope")]
    Unsupported,
    /// The serialized hub invocation exceeds the frame budget.
    #[error("SignalR invocation frame exceeds its byte limit")]
    FrameTooLarge,
}

/// One application-selected broadcast audience. Mount it only for clients
/// authorized to receive the same messages. Clones share the same audience.
#[derive(Clone)]
pub struct Hub {
    source: Arc<str>,
    publication_operation: Arc<str>,
    frames: broadcast::Sender<Utf8Bytes>,
    slots: Arc<Semaphore>,
    #[cfg(feature = "transport-messaging")]
    groups: group::Groups,
}

#[derive(Clone)]
struct HubRouter {
    hub: Hub,
    pending: Arc<negotiation::PendingConnections>,
}

impl Hub {
    /// Creates an independent audience with a stable application event source.
    pub fn new(source: impl Into<Arc<str>>) -> Result<Self, Error> {
        let source = source.into();
        validate_source(&source)?;
        Ok(Self {
            source,
            publication_operation: DEFAULT_PUBLICATION_OPERATION.into(),
            frames: broadcast::channel(16).0,
            slots: Arc::new(Semaphore::new(64)),
            #[cfg(feature = "transport-messaging")]
            groups: group::Groups::default(),
        })
    }

    /// Sets the ordinary server-to-client invocation target on this publisher.
    /// Use a separate clone for each configured application route; clones
    /// still share the connected audience. The setting does not rename
    /// client-to-hub ingress or select which sockets can see a publication.
    ///
    /// Names are 1–128 ASCII letters, digits, dots, hyphens or underscores.
    /// `ReceiveMessage` is the default, and `ReceiveCoalescedMessages` is reserved.
    pub fn with_publication_operation(mut self, operation: &str) -> Result<Self, Error> {
        self.publication_operation = publication_operation(operation)?;
        Ok(self)
    }

    /// Returns a hub router for the application to nest and protect.
    /// Supports SignalR negotiation v1 or direct WebSockets, with JSON Hub
    /// Protocol v1 over WebSocket text frames.
    pub fn router(&self) -> Router {
        Router::new()
            .route("/", get(upgrade))
            .route("/negotiate", post(negotiation::negotiate))
            .with_state(HubRouter {
                hub: self.clone(),
                pending: Arc::default(),
            })
    }

    /// Also accepts `ReceiveMessage` for one explicitly selected contract.
    ///
    /// Supply a bus with the handler and route already registered. The host
    /// must insert a verified [`raddle_messaging::TrustedOrigin`] as an Axum
    /// request extension on negotiation and upgrade. The client cannot supply
    /// or override that origin.
    /// SignalR completion acknowledges method return, not delivery or handling.
    #[cfg(feature = "transport-messaging")]
    pub fn router_with_ingress<M: WireMessage>(&self, bus: MessageBus) -> Router {
        self.ingress_router::<M>(bus, false)
    }

    /// Mounts trusted SignalR ingress and lets ordinary local handler returns
    /// inherit the originating connection for a registered return publication.
    /// Supply the same verified origin as for [`Self::router_with_ingress`].
    /// The binding stays in this process and applies only to the original live hub.
    #[cfg(feature = "transport-messaging")]
    pub fn router_with_returning_ingress<M: WireMessage>(&self, bus: MessageBus) -> Router {
        self.ingress_router::<M>(bus, true)
    }

    #[cfg(feature = "transport-messaging")]
    fn ingress_router<M: WireMessage>(&self, bus: MessageBus, inherit_connection: bool) -> Router {
        self.router().route_layer(Extension(ingress::Registration {
            bus,
            contract: M::NAME,
            version: M::VERSION,
            inherit_connection,
        }))
    }

    /// Offers one v1 JSON envelope to the connected audience, returning the
    /// number of subscribing sockets. Zero is a no-op. This is neither a peer
    /// acknowledgment nor durable custody: lagging subscribers are disconnected.
    /// The native contract name is used as the CloudEvents type alias.
    pub fn publish(&self, envelope: &Envelope) -> Result<usize, Error> {
        Ok(self
            .frames
            .send(publication(
                &self.source,
                &self.publication_operation,
                envelope,
            )?)
            .unwrap_or(0))
    }
}

fn publication(source: &str, operation: &str, envelope: &Envelope) -> Result<Utf8Bytes, Error> {
    invocation(operation, &event_json(source, envelope)?)
}

fn invocation(operation: &str, argument: &str) -> Result<Utf8Bytes, Error> {
    let mut frame = json!({
        "type": 1,
        "target": operation,
        "arguments": [argument],
    })
    .to_string();
    frame.push(SEPARATOR);
    if frame.len() > MAX_FRAME_BYTES {
        return Err(Error::FrameTooLarge);
    }
    Ok(frame.into())
}

fn publication_operation(name: &str) -> Result<Arc<str>, Error> {
    if name.is_empty()
        || name.len() > 128
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        || name.eq_ignore_ascii_case(RECEIVE_COALESCED_MESSAGES)
    {
        return Err(Error::InvalidPublicationOperation);
    }
    if name.eq_ignore_ascii_case(DEFAULT_PUBLICATION_OPERATION) {
        return Ok(DEFAULT_PUBLICATION_OPERATION.into());
    }
    Ok(name.into())
}

fn validate_source(source: &str) -> Result<(), Error> {
    if source.is_empty() || source.len() > 128 || source.chars().any(char::is_control) {
        return Err(Error::InvalidSource);
    }
    Ok(())
}

fn event_json(source: &str, envelope: &Envelope) -> Result<String, Error> {
    if envelope.version() != 1 {
        return Err(Error::Unsupported);
    }
    let body = envelope
        .plaintext_payload()
        .map_err(|_| Error::Unsupported)?;
    let mut event = json!({
        "specversion": "1.0",
        "id": envelope.id(),
        "source": source,
        "type": envelope.contract(),
        "time": Utc::now(),
        "datacontenttype": "application/json; charset=utf-8",
        "data": body,
    });
    if let Some(correlation) = envelope.correlation_id() {
        event["traceid"] = json!(correlation);
    }
    Ok(event.to_string())
}

async fn upgrade(
    State(HubRouter { hub, pending }): State<HubRouter>,
    OriginalUri(uri): OriginalUri,
    Query(query): Query<negotiation::UpgradeQuery>,
    #[cfg(feature = "transport-messaging")] ingress::Authorized(receiver): ingress::Authorized,
    socket: WebSocketUpgrade,
) -> Response {
    let Ok(slot) = Arc::clone(&hub.slots).try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if let Some(token) = query.id {
        let scope = negotiation::Scope {
            path: uri.path().to_owned(),
            #[cfg(feature = "transport-messaging")]
            origin: receiver.as_ref().map(|receiver| receiver.origin.clone()),
        };
        if let Err(status) = pending.claim(token, &scope) {
            return status.into_response();
        }
    }
    socket
        .max_message_size(MAX_CLIENT_INVOCATION_BYTES)
        .max_frame_size(MAX_CLIENT_INVOCATION_BYTES)
        .max_write_buffer_size(MAX_FRAME_BYTES * 2)
        .on_upgrade(move |socket| async move {
            let _slot = slot;
            serve(
                socket,
                hub.frames,
                #[cfg(feature = "transport-messaging")]
                receiver
                    .map(|receiver| (receiver, hub.source, hub.publication_operation, hub.groups)),
            )
            .await;
        })
}

#[derive(Deserialize)]
struct Handshake<'a> {
    protocol: &'a str,
    version: u32,
}

async fn serve(
    mut socket: WebSocket,
    frames: broadcast::Sender<Utf8Bytes>,
    #[cfg(feature = "transport-messaging")] ingress: Option<(
        ingress::Receiver,
        Arc<str>,
        Arc<str>,
        group::Groups,
    )>,
) {
    let Ok(Some(Ok(Message::Text(first)))) = timeout(IO_TIMEOUT, socket.recv()).await else {
        return;
    };
    let handshake = first
        .strip_suffix(SEPARATOR)
        .and_then(|text| serde_json::from_str::<Handshake<'_>>(text).ok());
    if !matches!(
        handshake,
        Some(Handshake {
            protocol: "json",
            version: 1
        })
    ) {
        let _ = send(
            &mut socket,
            Message::Text("{\"error\":\"expected JSON Hub Protocol version 1\"}\x1e".into()),
        )
        .await;
        return;
    }
    // Register before acknowledging the handshake so an immediate publication
    // after the client's readiness observation cannot miss this receiver.
    let mut published = frames.subscribe();
    drop(frames);
    if !send(&mut socket, Message::Text("{}\x1e".into())).await {
        return;
    }

    #[cfg(feature = "transport-messaging")]
    let (receiver, mut replies, _membership) = match ingress {
        Some((receiver, source, operation, groups)) => {
            let (caller, replies, membership) = caller::Caller::channel(source, operation, &groups);
            (Some((receiver, caller)), Some(replies), Some(membership))
        }
        None => (None, None, None),
    };
    #[cfg(not(feature = "transport-messaging"))]
    let mut replies = None;
    let mut ping = time::interval_at(time::Instant::now() + KEEP_ALIVE, KEEP_ALIVE);
    ping.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    loop {
        let frame = tokio::select! {
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Text(text))) => {
                    if !client_text(
                        &text,
                        #[cfg(feature = "transport-messaging")]
                        &mut socket,
                        #[cfg(feature = "transport-messaging")]
                        receiver.as_ref(),
                    ).await {
                        break;
                    }
                    continue;
                }
                Some(Ok(Message::Pong(_))) => continue,
                Some(Ok(Message::Ping(_))) if matches!(timeout(IO_TIMEOUT, socket.flush()).await, Ok(Ok(()))) => continue,
                Some(Ok(Message::Close(_))) => {
                    let _ = timeout(IO_TIMEOUT, socket.flush()).await;
                    break;
                }
                _ => break,
            },
            published = published.recv() => match published {
                Ok(frame) => frame,
                Err(_) => break,
            },
            reply = next_reply(&mut replies), if replies.is_some() => match reply {
                Some(frame) => frame,
                None => break,
            },
            _ = ping.tick() => "{\"type\":6}\x1e".into(),
        };
        if !send(&mut socket, Message::Text(frame)).await {
            break;
        }
        ping.reset();
    }
}

async fn next_reply(replies: &mut Option<mpsc::Receiver<Utf8Bytes>>) -> Option<Utf8Bytes> {
    replies.as_mut()?.recv().await
}

async fn client_text(
    text: &str,
    #[cfg(feature = "transport-messaging")] socket: &mut WebSocket,
    #[cfg(feature = "transport-messaging")] receiver: Option<&(ingress::Receiver, caller::Caller)>,
) -> bool {
    let Some(records) = text.strip_suffix(SEPARATOR) else {
        return false;
    };
    for record in records.split(SEPARATOR) {
        let Ok(message) = serde_json::from_str::<Value>(record) else {
            return false;
        };
        match message["type"].as_u64() {
            Some(6) => {}
            #[cfg(feature = "transport-messaging")]
            Some(1) => {
                let Some((receiver, caller)) = receiver else {
                    return false;
                };
                let Ok(completion) = receiver.receive(&message, caller).await else {
                    return false;
                };
                if let Some(completion) = completion
                    && !send(socket, Message::Text(completion)).await
                {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}

async fn send(socket: &mut WebSocket, frame: Message) -> bool {
    matches!(timeout(IO_TIMEOUT, socket.send(frame)).await, Ok(Ok(())))
}
