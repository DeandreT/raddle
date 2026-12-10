//! Opt-in `S1` (SignalR ingress) and `S2` (SignalR publication & coalesced batch) adapters
//! over the SignalR JSON Hub Protocol v1 (`0x1e` record separator) and Wolverine CloudEvents 1.0.
//!
//! Native `crate::signalr` v1 name-only behavior stays untouched. This opt-in profile enforces:
//! - Authenticated tenant binding on negotiation and WebSocket upgrade (`X-Interop-Tenant` or
//!   `?tenant=`) plus single-use negotiated connection tokens.
//! - Single JSON **string** argument on `ReceiveMessage`, configured named operations
//!   (`ReceiveInterop`), and `ReceiveCoalescedMessages` (`{"wolverineBatch":true,"items":[...]}`).
//! - Caller-only addressed replies bound strictly to the originating live WebSocket connection
//!   (never broadcast to observer connections, never recovered from message metadata).
//! - Explicit group enrollment (`JoinInteropGroup` / `LeaveInteropGroup`) and clean disconnect
//!   teardown so stale sockets cannot receive subsequent targeted publications.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::extract::{OriginalUri, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::Utc;
use futures_util::future::BoxFuture;
use futures_util::{SinkExt, StreamExt};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::{
    CoalescedSignalRBatch, WolverineCloudEventsMapper, WolverineCloudEventsOptions,
    WolverineDecoded, WolverineEndpointBinding, WolverineEnvelope, WolverineLimits,
    WolverineMetadata,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant, timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue as WsHeaderValue;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, HeaderName as WsHeaderName};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Message as WsMessage, Utf8Bytes as WsUtf8Bytes};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};
use url::Url;
use uuid::Uuid;

use super::contracts::{
    PutReading, ReadingReceipt, SIGNALR_COALESCED_OP, SIGNALR_DEFAULT_OP, SIGNALR_NAMED_OP,
    TENANT_HEADER,
};
use super::{EffectRecord, InteropBarrier, InteropError, InteropWitnessLedger};

const SEPARATOR: char = '\u{1e}';
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const KEEP_ALIVE: Duration = Duration::from_secs(15);
const TOKEN_LIFETIME: Duration = Duration::from_secs(30);
const MAX_FRAME_BYTES: usize = 1024 * 1024;
const MAX_NEGOTIATE_BYTES: usize = 8192;
const MAX_PENDING_TOKENS: usize = 64;
const OUTBOUND_QUEUE_CAP: usize = 64;

/// Hub method name matching `.NET` `InteropSignalRHub.JoinInteropGroup`.
pub const JOIN_GROUP_METHOD: &str = "JoinInteropGroup";
/// Hub method name matching `.NET` `InteropSignalRHub.LeaveInteropGroup`.
pub const LEAVE_GROUP_METHOD: &str = "LeaveInteropGroup";

/// Audience selector for S2 SignalR hub-to-client publications.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SignalRAudience {
    /// Every currently connected socket on this hub.
    All,
    /// Only sockets currently enrolled in the named group.
    Group(String),
    /// Only one specific live connection ID (caller-only reply).
    Connection(Uuid),
}

/// Reply returned by an S1 SignalR ingress handler.
#[derive(Clone, Debug)]
pub enum SignalRIngressReply {
    /// No hub-to-client reply.
    None,
    /// Reply addressed strictly to the originating live WebSocket connection.
    CallerOnly {
        /// Canonical reply envelope.
        envelope: Box<Envelope>,
        /// Wolverine sidecar metadata for the CloudEvents reply.
        metadata: Box<WolverineMetadata>,
        /// Target hub client method name (defaults to `ReceiveMessage`).
        operation: String,
    },
}

/// Application handler seam for S1 SignalR `ReceiveMessage(string)` ingress.
pub trait WolverineSignalRHandler: Send + Sync + 'static {
    /// Dispatches one decoded, tenant-verified Wolverine CloudEvent received from `connection_id`.
    fn handle<'a>(
        &'a self,
        request: WolverineEnvelope,
        tenant: &'a str,
        connection_id: Uuid,
    ) -> BoxFuture<'a, Result<SignalRIngressReply, String>>;
}

/// Standard Phase 2 S1 handler recording `PutReading` effects and replying caller-only with
/// [`ReadingReceipt`].
#[derive(Clone)]
pub struct DefaultInteropSignalRHandler {
    ledger: InteropWitnessLedger,
    barrier: InteropBarrier,
}

impl DefaultInteropSignalRHandler {
    /// Builds the standard S1 handler wired to `ledger` and `barrier`.
    #[must_use]
    pub fn new(ledger: InteropWitnessLedger, barrier: InteropBarrier) -> Self {
        Self { ledger, barrier }
    }
}

impl WolverineSignalRHandler for DefaultInteropSignalRHandler {
    fn handle<'a>(
        &'a self,
        request: WolverineEnvelope,
        tenant: &'a str,
        _connection_id: Uuid,
    ) -> BoxFuture<'a, Result<SignalRIngressReply, String>> {
        Box::pin(async move {
            if request.envelope.contract() != "interop.put-reading" {
                return Err("unsupported SignalR ingress contract".to_owned());
            }
            let reading = request
                .envelope
                .decode::<PutReading>()
                .map_err(|_| "malformed PutReading payload".to_owned())?;
            self.barrier.wait_if_armed(&reading.sensor).await;
            self.ledger.try_record(EffectRecord {
                profile: "s1".to_owned(),
                tenant: tenant.to_owned(),
                request_id: request.envelope.id().to_string(),
                message_type: request
                    .metadata
                    .message_type
                    .clone()
                    .unwrap_or_else(|| "interop.put-reading.V1".to_owned()),
                sensor: reading.sensor.clone(),
                sequence: reading.sequence,
                note: reading.note.clone(),
                correlation_id: request.metadata.correlation_id.clone(),
                recorded_at: Utc::now(),
            });
            let receipt = ReadingReceipt {
                sensor: reading.sensor,
                sequence: reading.sequence,
                accepted: true,
            };
            let now = Utc::now();
            let reply_env = Envelope::with_identity(Uuid::new_v4(), now, &receipt)
                .map_err(|_| "reply envelope build failed".to_owned())?;
            let mut reply_meta = WolverineMetadata::for_response(
                &request.metadata,
                request.envelope.id(),
                reply_env.id(),
                now,
            );
            reply_meta.tenant_id = Some(tenant.to_owned());
            Ok(SignalRIngressReply::CallerOnly {
                envelope: Box::new(reply_env),
                metadata: Box::new(reply_meta),
                operation: SIGNALR_DEFAULT_OP.to_owned(),
            })
        })
    }
}

/// Optional explicit flush signal separating caller-targeted message release from send completion.
#[derive(Clone, Default)]
pub struct SignalRFlushGate {
    inner: Arc<FlushGateInner>,
}

#[derive(Default)]
struct FlushGateInner {
    held: Mutex<bool>,
    released: Notify,
}

impl SignalRFlushGate {
    /// Creates an open (non-blocking) flush gate.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Holds outbound caller-targeted flushes until [`Self::flush`] is called.
    pub fn hold(&self) {
        let mut held = self
            .inner
            .held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *held = true;
    }

    /// Releases all held outbound frames onto the wire.
    pub fn flush(&self) {
        let mut held = self
            .inner
            .held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *held = false;
        self.inner.released.notify_waiters();
    }

    async fn wait_until_flushed(&self) {
        loop {
            let notified = self.inner.released.notified();
            let is_held = *self
                .inner
                .held
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !is_held {
                return;
            }
            notified.await;
        }
    }
}

/// Opt-in Wolverine CloudEvents 1.0 SignalR hub (`S1` / `S2`).
#[derive(Clone)]
pub struct WolverineSignalRHub {
    inner: Arc<HubInner>,
}

struct HubInner {
    tenant: String,
    mapper: WolverineCloudEventsMapper,
    limits: WolverineLimits,
    handler: Arc<dyn WolverineSignalRHandler>,
    pending: Mutex<HashMap<Uuid, PendingToken>>,
    connections: Mutex<ConnectionRegistry>,
    flush_gate: SignalRFlushGate,
}

struct PendingToken {
    path: String,
    expires: Instant,
}

#[derive(Default)]
struct ConnectionRegistry {
    senders: BTreeMap<Uuid, mpsc::Sender<Utf8Bytes>>,
    groups: BTreeMap<String, BTreeSet<Uuid>>,
}

impl WolverineSignalRHub {
    /// Builds a Wolverine SignalR hub bound to `tenant`, `binding`, `default_source`, and `handler`.
    pub fn new(
        tenant: impl Into<String>,
        binding: Arc<WolverineEndpointBinding>,
        default_source: impl Into<String>,
        handler: Arc<dyn WolverineSignalRHandler>,
    ) -> Result<Self, InteropError> {
        let limits = binding.limits();
        let options = WolverineCloudEventsOptions {
            default_source: default_source.into(),
            allow_non_guid_id: false,
        };
        let mapper = WolverineCloudEventsMapper::new(binding, options)?;
        Ok(Self {
            inner: Arc::new(HubInner {
                tenant: tenant.into(),
                mapper,
                limits,
                handler,
                pending: Mutex::new(HashMap::new()),
                connections: Mutex::new(ConnectionRegistry::default()),
                flush_gate: SignalRFlushGate::new(),
            }),
        })
    }

    /// Borrows the explicit wire flush gate for caller-targeted replies.
    #[must_use]
    pub fn flush_gate(&self) -> SignalRFlushGate {
        self.inner.flush_gate.clone()
    }

    /// Returns the number of live connected WebSocket clients.
    #[must_use]
    pub fn connected_count(&self) -> usize {
        let guard = self
            .inner
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.senders.len()
    }

    /// Returns an Axum router serving SignalR negotiation (`POST /negotiate`) and WebSocket upgrade
    /// (`GET /`). Nest under `/messages` to expose `/messages/negotiate` and `/messages`.
    pub fn router(&self) -> Router {
        Router::new()
            .route("/", get(hub_upgrade))
            .route("/negotiate", post(hub_negotiate))
            .with_state(self.clone())
    }

    /// Enrolls a live connection in `group` on the server side.
    pub fn add_to_group(&self, connection_id: Uuid, group: &str) -> bool {
        let mut guard = self
            .inner
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !guard.senders.contains_key(&connection_id) {
            return false;
        }
        guard
            .groups
            .entry(group.to_owned())
            .or_default()
            .insert(connection_id);
        true
    }

    /// Removes a connection from `group`.
    pub fn remove_from_group(&self, connection_id: Uuid, group: &str) {
        let mut guard = self
            .inner
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(members) = guard.groups.get_mut(group) {
            members.remove(&connection_id);
            if members.is_empty() {
                guard.groups.remove(group);
            }
        }
    }

    /// Publishes one Wolverine CloudEvent as a single-string invocation on `operation`
    /// (`ReceiveMessage` for `single-default`, or `ReceiveInterop` for `single-named`).
    pub fn publish_single(
        &self,
        audience: &SignalRAudience,
        operation: &str,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
    ) -> Result<usize, InteropError> {
        validate_operation_name(operation, false)?;
        let ce_bytes = self.inner.mapper.encode_structured(envelope, metadata)?;
        let ce_json = String::from_utf8(ce_bytes).map_err(|_| InteropError::Envelope)?;
        let frame = encode_hub_invocation(operation, &ce_json)?;
        Ok(self.deliver_frame(audience, frame))
    }

    /// Publishes one or more Wolverine CloudEvents using S2 coalescing semantics:
    /// - 0 items: no-op (`Ok(0)`).
    /// - 1 item (`coalescing-enabled-singleton`): ordinary single invocation on `default_operation`.
    /// - `>= 2` items (`coalesced-two`): ONE `ReceiveCoalescedMessages` invocation carrying ONE
    ///   JSON string `{"wolverineBatch":true,"items":["...","..."]}`.
    pub fn publish_coalesced(
        &self,
        audience: &SignalRAudience,
        default_operation: &str,
        items: &[(&Envelope, &WolverineMetadata)],
    ) -> Result<usize, InteropError> {
        match items {
            [] => Ok(0),
            [(envelope, meta)] => self.publish_single(audience, default_operation, envelope, meta),
            many => {
                let mut encoded_items = Vec::with_capacity(many.len());
                for &(envelope, meta) in many {
                    let bytes = self.inner.mapper.encode_structured(envelope, meta)?;
                    let json_str = String::from_utf8(bytes).map_err(|_| InteropError::Envelope)?;
                    encoded_items.push(json_str);
                }
                let batch = CoalescedSignalRBatch {
                    items: encoded_items,
                };
                let wrapper_json = batch.encode(self.inner.limits)?;
                let frame = encode_hub_invocation(SIGNALR_COALESCED_OP, &wrapper_json)?;
                Ok(self.deliver_frame(audience, frame))
            }
        }
    }

    fn deliver_frame(&self, audience: &SignalRAudience, frame: Utf8Bytes) -> usize {
        let targets: Vec<mpsc::Sender<Utf8Bytes>> = {
            let guard = self
                .inner
                .connections
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match audience {
                SignalRAudience::All => guard.senders.values().cloned().collect(),
                SignalRAudience::Group(group) => guard
                    .groups
                    .get(group)
                    .into_iter()
                    .flatten()
                    .filter_map(|id| guard.senders.get(id).cloned())
                    .collect(),
                SignalRAudience::Connection(id) => {
                    guard.senders.get(id).cloned().into_iter().collect()
                }
            }
        };
        let mut delivered = 0usize;
        for tx in targets {
            if tx.try_send(frame.clone()).is_ok() {
                delivered += 1;
            }
        }
        delivered
    }

    fn register_connection(&self) -> (Uuid, mpsc::Receiver<Utf8Bytes>) {
        let id = Uuid::new_v4();
        let (tx, rx) = mpsc::channel(OUTBOUND_QUEUE_CAP);
        let mut guard = self
            .inner
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.senders.insert(id, tx);
        (id, rx)
    }

    fn unregister_connection(&self, id: Uuid) {
        let mut guard = self
            .inner
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.senders.remove(&id);
        guard.groups.retain(|_, members| {
            members.remove(&id);
            !members.is_empty()
        });
    }
}

#[derive(Deserialize)]
struct NegotiateQuery {
    #[serde(rename = "negotiateVersion")]
    version: Option<u32>,
    tenant: Option<String>,
}

#[derive(Deserialize)]
struct UpgradeQuery {
    id: Option<Uuid>,
    tenant: Option<String>,
}

fn check_hub_tenant(headers: &HeaderMap, query_tenant: Option<&str>, expected: &str) -> bool {
    let header_tenant = headers
        .get(TENANT_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let supplied = header_tenant.or_else(|| query_tenant.map(str::trim).filter(|s| !s.is_empty()));
    supplied == Some(expected)
}

async fn hub_negotiate(
    State(hub): State<WolverineSignalRHub>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Query(query): Query<NegotiateQuery>,
) -> Result<Response, StatusCode> {
    if !check_hub_tenant(&headers, query.tenant.as_deref(), &hub.inner.tenant) {
        return Err(StatusCode::FORBIDDEN);
    }
    if query.version != Some(1) {
        return Ok((
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            json!({ "error": "Only SignalR negotiation version 1 is supported" }).to_string(),
        )
            .into_response());
    }
    let Some(base_path) = uri.path().strip_suffix("/negotiate") else {
        return Err(StatusCode::NOT_FOUND);
    };
    let path = if base_path.is_empty() { "/" } else { base_path }.to_owned();
    let token = {
        let mut pending = hub
            .inner
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        pending.retain(|_, entry| entry.expires > now);
        if pending.len() >= MAX_PENDING_TOKENS {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        let token = Uuid::new_v4();
        pending.insert(
            token,
            PendingToken {
                path,
                expires: now + TOKEN_LIFETIME,
            },
        );
        token
    };
    Ok((
        StatusCode::OK,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::CONTENT_TYPE, "application/json"),
        ],
        json!({
            "negotiateVersion": 1,
            "connectionId": Uuid::new_v4(),
            "connectionToken": token,
            "availableTransports": [{"transport": "WebSockets", "transferFormats": ["Text"]}],
        })
        .to_string(),
    )
        .into_response())
}

async fn hub_upgrade(
    State(hub): State<WolverineSignalRHub>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Query(query): Query<UpgradeQuery>,
    ws: WebSocketUpgrade,
) -> Result<Response, StatusCode> {
    if !check_hub_tenant(&headers, query.tenant.as_deref(), &hub.inner.tenant) {
        return Err(StatusCode::FORBIDDEN);
    }
    if let Some(token) = query.id {
        let mut pending = hub
            .inner
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        let valid = pending
            .get(&token)
            .is_some_and(|entry| entry.expires > now && entry.path == uri.path());
        if !valid {
            return Err(StatusCode::NOT_FOUND);
        }
        pending.remove(&token);
    }
    Ok(ws
        .max_message_size(MAX_FRAME_BYTES)
        .max_frame_size(MAX_FRAME_BYTES)
        .on_upgrade(move |socket| serve_hub_socket(hub, socket)))
}

async fn serve_hub_socket(hub: WolverineSignalRHub, mut socket: WebSocket) {
    let handshake_ok = match timeout(IO_TIMEOUT, socket.recv()).await {
        Ok(Some(Ok(Message::Text(text)))) => is_valid_json_v1_handshake(text.as_str()),
        _ => false,
    };
    if !handshake_ok {
        let _ = send_ws_frame(
            &mut socket,
            "{\"error\":\"expected JSON Hub Protocol version 1\"}\x1e".into(),
        )
        .await;
        return;
    }

    let (connection_id, mut outbound) = hub.register_connection();
    if !send_ws_frame(&mut socket, "{}\x1e".into()).await {
        hub.unregister_connection(connection_id);
        return;
    }

    let mut ping = tokio::time::interval_at(Instant::now() + KEEP_ALIVE, KEEP_ALIVE);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let next_frame = tokio::select! {
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Text(text))) => {
                    if !handle_client_text(&hub, connection_id, text.as_str(), &mut socket).await {
                        break;
                    }
                    continue;
                }
                Some(Ok(Message::Ping(_))) => {
                    let _ = timeout(IO_TIMEOUT, socket.flush()).await;
                    continue;
                }
                Some(Ok(Message::Pong(_))) => continue,
                Some(Ok(Message::Close(_))) | None => break,
                _ => break,
            },
            outbound_frame = outbound.recv() => match outbound_frame {
                Some(frame) => frame,
                None => break,
            },
            _ = ping.tick() => "{\"type\":6}\x1e".into(),
        };
        if !send_ws_frame(&mut socket, next_frame).await {
            break;
        }
    }

    hub.unregister_connection(connection_id);
}

async fn handle_client_text(
    hub: &WolverineSignalRHub,
    connection_id: Uuid,
    raw_text: &str,
    socket: &mut WebSocket,
) -> bool {
    if !raw_text.ends_with(SEPARATOR) {
        return false;
    }
    let records = raw_text.trim_end_matches(SEPARATOR).split(SEPARATOR);
    for record in records {
        if record.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(record) else {
            return false;
        };
        match value.get("type").and_then(Value::as_u64) {
            Some(6) => {}
            Some(7) => return false,
            Some(1) => {
                if !handle_client_invocation(hub, connection_id, &value, socket).await {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}

async fn handle_client_invocation(
    hub: &WolverineSignalRHub,
    connection_id: Uuid,
    frame: &Value,
    socket: &mut WebSocket,
) -> bool {
    let invocation_id = frame.get("invocationId").and_then(Value::as_str);
    let Some(target) = frame.get("target").and_then(Value::as_str) else {
        return send_completion_error(socket, invocation_id, "missing target").await;
    };
    let Some(args) = frame.get("arguments").and_then(Value::as_array) else {
        return send_completion_error(socket, invocation_id, "missing arguments array").await;
    };

    if target == JOIN_GROUP_METHOD {
        if let [Value::String(group)] = args.as_slice()
            && !group.is_empty()
            && group.len() <= 128
        {
            hub.add_to_group(connection_id, group);
            return send_completion_ok(socket, invocation_id).await;
        }
        return send_completion_error(socket, invocation_id, "invalid group name").await;
    }
    if target == LEAVE_GROUP_METHOD {
        if let [Value::String(group)] = args.as_slice() {
            hub.remove_from_group(connection_id, group);
            return send_completion_ok(socket, invocation_id).await;
        }
        return send_completion_error(socket, invocation_id, "invalid group name").await;
    }

    if target != SIGNALR_DEFAULT_OP {
        return send_completion_error(socket, invocation_id, "unsupported hub target").await;
    }

    // S1 strictly requires exactly ONE JSON string argument (never an object or multiple args).
    let [Value::String(ce_json)] = args.as_slice() else {
        return send_completion_error(
            socket,
            invocation_id,
            "ReceiveMessage requires exactly one CloudEvents JSON string argument",
        )
        .await;
    };

    let decoded = match hub
        .inner
        .mapper
        .decode_structured(ce_json.as_bytes(), Some(Utc::now()))
    {
        Ok(WolverineDecoded::Message(env)) => env,
        _ => {
            return send_completion_error(
                socket,
                invocation_id,
                "invalid CloudEvents payload or unregistered alias",
            )
            .await;
        }
    };

    if let Some(claimed_tenant) = decoded
        .metadata
        .tenant_id
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        && claimed_tenant != hub.inner.tenant
    {
        return send_completion_error(
            socket,
            invocation_id,
            "CloudEvent tenantid does not match authenticated connection tenant",
        )
        .await;
    }

    // Separate type-3 completion acknowledges method receipt independently of business reply.
    if !send_completion_ok(socket, invocation_id).await {
        return false;
    }

    if let Ok(SignalRIngressReply::CallerOnly {
        envelope,
        metadata,
        operation,
    }) = hub
        .inner
        .handler
        .handle(decoded, &hub.inner.tenant, connection_id)
        .await
    {
        hub.inner.flush_gate.wait_until_flushed().await;
        let _ = hub.publish_single(
            &SignalRAudience::Connection(connection_id),
            &operation,
            &envelope,
            &metadata,
        );
    }
    true
}

async fn send_completion_ok(socket: &mut WebSocket, invocation_id: Option<&str>) -> bool {
    let Some(id) = invocation_id else {
        return true;
    };
    let mut text = json!({
        "type": 3,
        "invocationId": id,
    })
    .to_string();
    text.push(SEPARATOR);
    send_ws_frame(socket, text.into()).await
}

async fn send_completion_error(
    socket: &mut WebSocket,
    invocation_id: Option<&str>,
    message: &str,
) -> bool {
    let Some(id) = invocation_id else {
        return true;
    };
    let mut text = json!({
        "type": 3,
        "invocationId": id,
        "error": message,
    })
    .to_string();
    text.push(SEPARATOR);
    send_ws_frame(socket, text.into()).await
}

async fn send_ws_frame(socket: &mut WebSocket, frame: Utf8Bytes) -> bool {
    matches!(
        timeout(IO_TIMEOUT, socket.send(Message::Text(frame))).await,
        Ok(Ok(()))
    )
}

fn is_valid_json_v1_handshake(raw: &str) -> bool {
    let Some(body) = raw.strip_suffix(SEPARATOR) else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<Value>(body) else {
        return false;
    };
    value.get("protocol").and_then(Value::as_str) == Some("json")
        && value.get("version").and_then(Value::as_u64) == Some(1)
}

fn validate_operation_name(name: &str, allow_coalesced: bool) -> Result<(), InteropError> {
    if name.is_empty()
        || name.len() > 128
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(InteropError::Configuration);
    }
    if !allow_coalesced && name.eq_ignore_ascii_case(SIGNALR_COALESCED_OP) {
        return Err(InteropError::Configuration);
    }
    Ok(())
}

fn encode_hub_invocation(operation: &str, argument: &str) -> Result<Utf8Bytes, InteropError> {
    let mut frame = json!({
        "type": 1,
        "target": operation,
        "arguments": [argument],
    })
    .to_string();
    frame.push(SEPARATOR);
    if frame.len() > MAX_FRAME_BYTES {
        return Err(InteropError::Configuration);
    }
    Ok(frame.into())
}

/// Decoded inbound hub-to-client delivery observed by [`WolverineSignalRClient`].
#[derive(Clone, Debug)]
pub enum InboundSignalRDelivery {
    /// One single invocation on `ReceiveMessage` or a registered named operation (`ReceiveInterop`).
    Single {
        /// Exact target operation name from the SignalR frame.
        operation: String,
        /// Validated Wolverine envelope decoded from the single CloudEvents string argument.
        envelope: Box<WolverineEnvelope>,
    },
    /// One coalesced batch invocation (`ReceiveCoalescedMessages`) decoded in arrival order.
    Coalesced {
        /// Validated items decoded from `{"wolverineBatch":true,"items":[...]}`.
        items: Vec<WolverineEnvelope>,
    },
}

type AsyncTokenProvider =
    dyn Fn() -> BoxFuture<'static, Result<Option<String>, InteropError>> + Send + Sync;

/// Configuration for [`WolverineSignalRClient`] (`S1` R→W & `S2` W→R).
#[derive(Clone)]
pub struct WolverineSignalRClientEndpoint {
    url: Url,
    tenant: String,
    http: reqwest::Client,
    mapper: Arc<WolverineCloudEventsMapper>,
    limits: WolverineLimits,
    allowed_operations: BTreeSet<String>,
    token_provider: Option<Arc<AsyncTokenProvider>>,
}

impl WolverineSignalRClientEndpoint {
    /// Configures a SignalR client endpoint for `hub_url` and authenticated `tenant`.
    ///
    /// Automatically subscribes to `ReceiveMessage`; call [`Self::allow_named_operation`] to also
    /// accept a named application operation such as [`SIGNALR_NAMED_OP`] (`ReceiveInterop`).
    pub fn new(
        hub_url: &str,
        tenant: impl Into<String>,
        binding: Arc<WolverineEndpointBinding>,
        default_source: impl Into<String>,
    ) -> Result<Self, InteropError> {
        let url = Url::parse(hub_url).map_err(|_| InteropError::Configuration)?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.has_host()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(InteropError::Configuration);
        }
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(IO_TIMEOUT)
            .build()
            .map_err(|_| InteropError::Configuration)?;
        let limits = binding.limits();
        let mapper = WolverineCloudEventsMapper::new(
            binding,
            WolverineCloudEventsOptions {
                default_source: default_source.into(),
                allow_non_guid_id: false,
            },
        )?;
        let mut allowed_operations = BTreeSet::new();
        allowed_operations.insert(SIGNALR_DEFAULT_OP.to_owned());
        Ok(Self {
            url,
            tenant: tenant.into(),
            http,
            mapper: Arc::new(mapper),
            limits,
            allowed_operations,
            token_provider: None,
        })
    }

    /// Registers one explicit named receive operation (e.g., `"ReceiveInterop"` for S2).
    pub fn allow_named_operation(mut self, operation: &str) -> Result<Self, InteropError> {
        validate_operation_name(operation, false)?;
        self.allowed_operations.insert(operation.to_owned());
        Ok(self)
    }

    /// Registers an access-token callback invoked on initial negotiation/upgrade and every
    /// [`WolverineSignalRClient::reconnect`].
    pub fn with_token_provider<F, Fut>(mut self, provider: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<String>, InteropError>> + Send + 'static,
    {
        self.token_provider = Some(Arc::new(move || Box::pin(provider())));
        self
    }

    /// Performs SignalR v1 negotiation, WebSocket upgrade, and JSON Hub Protocol v1 handshake.
    pub async fn connect(&self) -> Result<WolverineSignalRClient, InteropError> {
        let socket = self.open_socket().await?;
        Ok(WolverineSignalRClient {
            endpoint: self.clone(),
            socket: Some(socket),
            buffered_records: VecDeque::new(),
            pending_deliveries: VecDeque::new(),
        })
    }

    async fn open_socket(
        &self,
    ) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>, InteropError> {
        let bearer = match &self.token_provider {
            Some(provider) => provider().await?,
            None => None,
        };

        let mut neg_url = self.url.clone();
        neg_url
            .path_segments_mut()
            .map_err(|_| InteropError::Configuration)?
            .pop_if_empty()
            .push("negotiate");
        neg_url
            .query_pairs_mut()
            .append_pair("negotiateVersion", "1");

        let mut req = self.http.post(neg_url).header(TENANT_HEADER, &self.tenant);
        if let Some(ref token) = bearer {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let resp = req.send().await.map_err(|_| InteropError::Transport)?;
        if resp.status().as_u16() != 200 {
            return Err(InteropError::UnexpectedStatus(resp.status().as_u16()));
        }
        let bytes = resp.bytes().await.map_err(|_| InteropError::Transport)?;
        if bytes.len() > MAX_NEGOTIATE_BYTES {
            return Err(InteropError::ProtocolMismatch);
        }
        let negotiated: NegotiatedPayload =
            serde_json::from_slice(&bytes).map_err(|_| InteropError::ProtocolMismatch)?;
        if negotiated.negotiate_version != 1
            || negotiated.connection_token.is_empty()
            || negotiated.error.is_some()
        {
            return Err(InteropError::ProtocolMismatch);
        }

        let mut ws_url = self.url.clone();
        let ws_scheme = if ws_url.scheme() == "https" {
            "wss"
        } else {
            "ws"
        };
        ws_url
            .set_scheme(ws_scheme)
            .map_err(|_| InteropError::Configuration)?;
        ws_url
            .query_pairs_mut()
            .append_pair("id", &negotiated.connection_token);

        let mut ws_req = ws_url
            .as_str()
            .into_client_request()
            .map_err(|_| InteropError::Transport)?;
        let tenant_val =
            WsHeaderValue::from_str(&self.tenant).map_err(|_| InteropError::Configuration)?;
        ws_req
            .headers_mut()
            .insert(WsHeaderName::from_static(TENANT_HEADER), tenant_val);
        if let Some(ref token) = bearer {
            let mut auth_val = WsHeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| InteropError::Configuration)?;
            auth_val.set_sensitive(true);
            ws_req.headers_mut().insert(AUTHORIZATION, auth_val);
        }

        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_FRAME_BYTES))
            .max_frame_size(Some(MAX_FRAME_BYTES))
            .max_write_buffer_size(MAX_FRAME_BYTES * 2);
        let (mut socket, _) = timeout(
            IO_TIMEOUT,
            connect_async_with_config(ws_req, Some(config), false),
        )
        .await
        .map_err(|_| InteropError::TimedOut)?
        .map_err(|_| InteropError::Transport)?;

        timeout(
            IO_TIMEOUT,
            socket.send(WsMessage::Text(WsUtf8Bytes::from_static(
                "{\"protocol\":\"json\",\"version\":1}\x1e",
            ))),
        )
        .await
        .map_err(|_| InteropError::TimedOut)?
        .map_err(|_| InteropError::Transport)?;

        let handshake_text = match timeout(IO_TIMEOUT, socket.next()).await {
            Ok(Some(Ok(WsMessage::Text(text)))) => text,
            Ok(_) => return Err(InteropError::ProtocolMismatch),
            Err(_) => return Err(InteropError::TimedOut),
        };
        let Some(first) = handshake_text.as_str().split(SEPARATOR).next() else {
            return Err(InteropError::ProtocolMismatch);
        };
        let hs: Value = serde_json::from_str(first).map_err(|_| InteropError::ProtocolMismatch)?;
        if !hs.is_object() || hs.get("error").is_some() {
            return Err(InteropError::ProtocolMismatch);
        }
        Ok(socket)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NegotiatedPayload {
    negotiate_version: u32,
    connection_token: String,
    error: Option<String>,
}

/// Live Wolverine SignalR JSON Hub Protocol v1 client (`S1` / `S2`).
pub struct WolverineSignalRClient {
    endpoint: WolverineSignalRClientEndpoint,
    socket: Option<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    buffered_records: VecDeque<Value>,
    pending_deliveries: VecDeque<InboundSignalRDelivery>,
}

impl WolverineSignalRClient {
    /// Invokes `ReceiveMessage(string)` with one Wolverine CloudEvents 1.0 JSON string and waits
    /// for its separate type-3 completion while preserving any concurrent inbound publications.
    pub async fn invoke_receive_message(
        &mut self,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
    ) -> Result<String, InteropError> {
        let ce_bytes = self.endpoint.mapper.encode_structured(envelope, metadata)?;
        let ce_json = String::from_utf8(ce_bytes).map_err(|_| InteropError::Envelope)?;
        self.invoke_raw(SIGNALR_DEFAULT_OP, vec![Value::String(ce_json.clone())])
            .await?;
        Ok(ce_json)
    }

    /// Invokes an explicit hub method (`JoinInteropGroup`, `LeaveInteropGroup`, or negative tests)
    /// and awaits its type-3 completion record.
    pub async fn invoke_raw(
        &mut self,
        target: &str,
        arguments: Vec<Value>,
    ) -> Result<(), InteropError> {
        let invocation_id = Uuid::new_v4().to_string();
        let mut frame = json!({
            "type": 1,
            "invocationId": invocation_id,
            "target": target,
            "arguments": arguments,
        })
        .to_string();
        frame.push(SEPARATOR);
        if frame.len() > MAX_FRAME_BYTES {
            return Err(InteropError::Configuration);
        }

        let socket = self.socket.as_mut().ok_or(InteropError::SignalRRejected)?;
        timeout(
            IO_TIMEOUT,
            socket.send(WsMessage::Text(WsUtf8Bytes::from(frame))),
        )
        .await
        .map_err(|_| InteropError::TimedOut)?
        .map_err(|_| InteropError::Transport)?;

        let deadline = Instant::now() + IO_TIMEOUT;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(InteropError::TimedOut);
            }
            let record = self.next_record(remaining).await?;
            match record.get("type").and_then(Value::as_u64) {
                Some(3)
                    if record.get("invocationId").and_then(Value::as_str)
                        == Some(invocation_id.as_str()) =>
                {
                    if record.get("error").is_some() {
                        return Err(InteropError::SignalRRejected);
                    }
                    return Ok(());
                }
                Some(1) => {
                    if let Some(delivery) = self.decode_inbound_invocation(&record) {
                        self.pending_deliveries.push_back(delivery);
                    }
                }
                Some(3 | 6) => {}
                Some(7) => {
                    self.socket = None;
                    return Err(InteropError::SignalRRejected);
                }
                _ => return Err(InteropError::ProtocolMismatch),
            }
        }
    }

    /// Receives the next valid, authorized hub-to-client publication within `wait`.
    ///
    /// Invalid wrappers, unregistered operations, unknown aliases, and unauthorized tenant claims
    /// are ignored with zero business effect.
    pub async fn receive_next(
        &mut self,
        wait: Duration,
    ) -> Result<InboundSignalRDelivery, InteropError> {
        if let Some(delivery) = self.pending_deliveries.pop_front() {
            return Ok(delivery);
        }
        let deadline = Instant::now() + wait;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(InteropError::TimedOut);
            }
            let record = self.next_record(remaining).await?;
            match record.get("type").and_then(Value::as_u64) {
                Some(1) => {
                    if let Some(delivery) = self.decode_inbound_invocation(&record) {
                        return Ok(delivery);
                    }
                }
                Some(3 | 6) => {}
                Some(7) => {
                    self.socket = None;
                    return Err(InteropError::SignalRRejected);
                }
                _ => return Err(InteropError::ProtocolMismatch),
            }
        }
    }

    /// Discards the old WebSocket connection and negotiates a fresh authenticated connection
    /// (invoking the configured token provider if present).
    pub async fn reconnect(&mut self) -> Result<(), InteropError> {
        if let Some(mut old) = self.socket.take() {
            let _ = timeout(Duration::from_millis(500), old.close(None)).await;
        }
        self.buffered_records.clear();
        let fresh = self.endpoint.open_socket().await?;
        self.socket = Some(fresh);
        Ok(())
    }

    /// Cleanly closes the WebSocket connection.
    pub async fn close(mut self) -> Result<(), InteropError> {
        if let Some(mut socket) = self.socket.take() {
            let _ = timeout(IO_TIMEOUT, socket.close(None)).await;
        }
        Ok(())
    }

    async fn next_record(&mut self, wait: Duration) -> Result<Value, InteropError> {
        if let Some(record) = self.buffered_records.pop_front() {
            return Ok(record);
        }
        let socket = self.socket.as_mut().ok_or(InteropError::SignalRRejected)?;
        loop {
            let item = timeout(wait, socket.next())
                .await
                .map_err(|_| InteropError::TimedOut)?;
            match item {
                Some(Ok(WsMessage::Text(text))) => {
                    let s = text.as_str();
                    if !s.ends_with(SEPARATOR) {
                        return Err(InteropError::ProtocolMismatch);
                    }
                    for part in s.trim_end_matches(SEPARATOR).split(SEPARATOR) {
                        if part.is_empty() {
                            continue;
                        }
                        let parsed: Value = serde_json::from_str(part)
                            .map_err(|_| InteropError::ProtocolMismatch)?;
                        self.buffered_records.push_back(parsed);
                    }
                    if let Some(first) = self.buffered_records.pop_front() {
                        return Ok(first);
                    }
                }
                Some(Ok(WsMessage::Ping(payload))) => {
                    let _ = timeout(IO_TIMEOUT, socket.send(WsMessage::Pong(payload))).await;
                }
                Some(Ok(WsMessage::Pong(_))) => {}
                Some(Ok(WsMessage::Close(_))) | None => {
                    self.socket = None;
                    return Err(InteropError::SignalRRejected);
                }
                _ => return Err(InteropError::ProtocolMismatch),
            }
        }
    }

    fn decode_inbound_invocation(&self, frame: &Value) -> Option<InboundSignalRDelivery> {
        let target = frame.get("target").and_then(Value::as_str)?;
        let args = frame.get("arguments").and_then(Value::as_array)?;
        let [Value::String(payload)] = args.as_slice() else {
            return None;
        };

        if target == SIGNALR_COALESCED_OP {
            let batch = CoalescedSignalRBatch::decode(payload, self.endpoint.limits).ok()?;
            let mut decoded_items = Vec::new();
            for item_json in batch.items {
                if let Ok(WolverineDecoded::Message(env)) = self
                    .endpoint
                    .mapper
                    .decode_structured(item_json.as_bytes(), Some(Utc::now()))
                    && self.tenant_allowed(&env.metadata)
                {
                    decoded_items.push(env);
                }
            }
            if decoded_items.is_empty() {
                return None;
            }
            return Some(InboundSignalRDelivery::Coalesced {
                items: decoded_items,
            });
        }

        if !self.endpoint.allowed_operations.contains(target) {
            return None;
        }
        let Ok(WolverineDecoded::Message(env)) = self
            .endpoint
            .mapper
            .decode_structured(payload.as_bytes(), Some(Utc::now()))
        else {
            return None;
        };
        if !self.tenant_allowed(&env.metadata) {
            return None;
        }
        Some(InboundSignalRDelivery::Single {
            operation: target.to_owned(),
            envelope: Box::new(env),
        })
    }

    fn tenant_allowed(&self, meta: &WolverineMetadata) -> bool {
        meta.tenant_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .is_none_or(|t| t == self.endpoint.tenant)
    }
}

/// Convenience helper returning the named S2 operation constant (`ReceiveInterop`).
#[must_use]
pub const fn named_interop_operation() -> &'static str {
    SIGNALR_NAMED_OP
}
