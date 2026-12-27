//! Opt-in `H3` and `HTTP-DURABLE` Wolverine HTTP messaging adapters (`/_wolverine/invoke`
//! and `/_wolverine/batch/{queue}`).
//!
//! Native `/_raddle/invoke` and `/_raddle/batch/{queue}` routes are never modified. Batch
//! acceptance prevalidates the entire binary batch before custody and never flattens a partial
//! refusal or lost durable receipt into HTTP 200.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::Utc;
use futures_util::future::BoxFuture;
use raddle::wire::Envelope;
use raddle_postgres::{Delivery, DeliveryKind, Store as PostgresStore};
use raddle_serialization::wolverine::binary::{
    self, FAILURE_ACKNOWLEDGEMENT_TYPE, FailureAcknowledgement, WOLVERINE_BINARY_BATCH_MEDIA,
    WOLVERINE_BINARY_SINGLE_MEDIA, WOLVERINE_INTRINSIC_MEDIA,
};
use raddle_serialization::wolverine::{
    CLOUDEVENTS_STRUCTURED_MEDIA, WolverineCloudEventsMapper, WolverineCloudEventsOptions,
    WolverineDecoded, WolverineEndpointBinding, WolverineEnvelope, WolverineError,
    WolverineMetadata,
};
use serde_json::json;
use url::Url;
use uuid::Uuid;

use super::contracts::{
    FAILURE_ERROR_TOKEN, MemoryPackNameMessage, MemoryPackNameReply, MessagePackIndexedName,
    MessagePackIndexedReply, MessagePackMappedName, MessagePackMappedReply, MessagePackRecordName,
    MessagePackRecordReply, NewtonsoftReadingGraph, NewtonsoftReadingReceipt, PutReading,
    PutReadingAckOnly, PutReadingFail, ReadingReceipt, ReadingV0Control, TestProtobufMessage,
    TestProtobufReply,
};
use super::http::{build_interop_http_client, parse_http_base, problem_response};
use super::{EffectRecord, InteropBarrier, InteropError, InteropWitnessLedger};

/// Opt-in Wolverine inline invoke route (`POST /_wolverine/invoke`).
pub const WOLVERINE_INVOKE_PATH: &str = "/_wolverine/invoke";
/// Opt-in Wolverine binary batch route (`POST /_wolverine/batch/{queue}`).
pub const WOLVERINE_BATCH_PATH: &str = "/_wolverine/batch/{queue}";
/// CloudEvents batch media type explicitly rejected (`415`) by pinned binary batch ingress.
pub const CLOUDEVENTS_BATCH_MEDIA: &str = "application/cloudevents-batch+json";
/// Default isolated PostgreSQL schema used by Raddle's durable HTTP batch store (distinct from
/// `.NET` Wolverine's `wolverine_app` schema).
pub const DEFAULT_RADDLE_HTTP_DURABLE_SCHEMA: &str = "raddle_http_durable";

/// Durable custody admission outcome for one `/_wolverine/batch/{queue}` request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BatchAdmitOutcome {
    /// Every declared batch member acquired a valid custody receipt (`HTTP 200`).
    StoredAll,
    /// At least one member failed custody or receipt confirmation (`HTTP 503`, retain IDs).
    PartialOrUnavailable,
}

/// Pluggable durable custody store seam for `/_wolverine/batch/{queue}` (`H3` / `HTTP-DURABLE`).
pub trait WolverineBatchCustody: Send + Sync + 'static {
    /// Atomically or idempotently stores a prevalidated batch for `queue` under `tenant`.
    fn admit_batch<'a>(
        &'a self,
        queue: &'a str,
        tenant: &'a str,
        envelopes: &'a [WolverineEnvelope],
    ) -> BoxFuture<'a, BatchAdmitOutcome>;
}

/// Fault-injectable, deduplicating in-memory durable batch store for `H3` / `HTTP-DURABLE`
/// retry and idempotency verification.
///
/// Tracks exact original envelope `Uuid` custody separately from HTTP status so a partial failure
/// returns `503` while deduplicating already-stored IDs when the reliable sender retries.
#[derive(Clone)]
pub struct MemoryDurableBatchStore {
    inner: Arc<Mutex<StoreState>>,
    ledger: InteropWitnessLedger,
    profile: String,
    fail_whole_remaining: Arc<AtomicUsize>,
    fail_partial_after_first: Arc<AtomicUsize>,
}

#[derive(Default)]
struct StoreState {
    stored_ids: BTreeSet<Uuid>,
    stored_order: Vec<Uuid>,
    stored_by_queue: BTreeMap<String, Vec<Uuid>>,
}

impl MemoryDurableBatchStore {
    /// Creates a store wired to `ledger` under `profile` (e.g., `"h3"` or `"http-durable"`).
    #[must_use]
    pub fn new(ledger: InteropWitnessLedger, profile: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(StoreState::default())),
            ledger,
            profile: profile.into(),
            fail_whole_remaining: Arc::new(AtomicUsize::new(0)),
            fail_partial_after_first: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Injects one whole-batch store outage (`HTTP 503`, zero newly stored members).
    pub fn arm_store_failure(&self, count: usize) {
        self.fail_whole_remaining.store(count, Ordering::SeqCst);
    }

    /// Injects one partial store failure that stores the first member then loses custody receipt
    /// for remaining members, returning `HTTP 503` so a reliable retry must deduplicate member 1.
    pub fn arm_partial_failure_after_first(&self, count: usize) {
        self.fail_partial_after_first.store(count, Ordering::SeqCst);
    }

    /// Returns all unique envelope IDs that have acquired custody in insertion order.
    #[must_use]
    pub fn stored_ids(&self) -> Vec<Uuid> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.stored_order.clone()
    }

    fn record_member(
        state: &mut StoreState,
        ledger: &InteropWitnessLedger,
        profile: &str,
        queue: &str,
        tenant: &str,
        item: &WolverineEnvelope,
    ) {
        let id = item.envelope.id();
        if state.stored_ids.insert(id) {
            state.stored_order.push(id);
            state
                .stored_by_queue
                .entry(queue.to_owned())
                .or_default()
                .push(id);
            let (sensor, sequence, note) = extract_effect_fields(&item.envelope);
            ledger.try_record(EffectRecord {
                profile: profile.to_owned(),
                tenant: tenant.to_owned(),
                request_id: id.to_string(),
                message_type: item
                    .metadata
                    .message_type
                    .clone()
                    .unwrap_or_else(|| item.envelope.contract().to_owned()),
                sensor,
                sequence,
                note,
                correlation_id: item.metadata.correlation_id.clone(),
                recorded_at: Utc::now(),
            });
        }
    }
}

impl WolverineBatchCustody for MemoryDurableBatchStore {
    fn admit_batch<'a>(
        &'a self,
        queue: &'a str,
        tenant: &'a str,
        envelopes: &'a [WolverineEnvelope],
    ) -> BoxFuture<'a, BatchAdmitOutcome> {
        Box::pin(async move {
            if decrement_if_positive(&self.fail_whole_remaining) {
                return BatchAdmitOutcome::PartialOrUnavailable;
            }
            if decrement_if_positive(&self.fail_partial_after_first) {
                if let Some(first) = envelopes.first() {
                    let mut guard = self
                        .inner
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    Self::record_member(
                        &mut guard,
                        &self.ledger,
                        &self.profile,
                        queue,
                        tenant,
                        first,
                    );
                }
                return BatchAdmitOutcome::PartialOrUnavailable;
            }

            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for item in envelopes {
                Self::record_member(&mut guard, &self.ledger, &self.profile, queue, tenant, item);
            }
            BatchAdmitOutcome::StoredAll
        })
    }
}

/// Real PostgreSQL-backed durable batch custody store (`HTTP-DURABLE`) built over
/// [`raddle_postgres::Store`].
///
/// Stages every prevalidated envelope in one PostgreSQL transaction via `Scope::stage_received`
/// (preserving retry-independent idempotency per `envelope.id()`) and commits before returning
/// [`BatchAdmitOutcome::StoredAll`]. Any staging or commit error rolls back and yields
/// [`BatchAdmitOutcome::PartialOrUnavailable`] (`HTTP 503`), never flattening unconfirmed custody
/// into HTTP 200.
#[derive(Clone)]
pub struct PostgresDurableBatchStore {
    store: PostgresStore,
    ledger: InteropWitnessLedger,
    profile: String,
    subject: String,
    fail_whole_remaining: Arc<AtomicUsize>,
}

impl PostgresDurableBatchStore {
    /// Creates a PostgreSQL-backed durable batch store wired to an already-migrated
    /// [`raddle_postgres::Store`] and `ledger`.
    #[must_use]
    pub fn new(
        store: PostgresStore,
        ledger: InteropWitnessLedger,
        profile: impl Into<String>,
    ) -> Self {
        Self {
            store,
            ledger,
            profile: profile.into(),
            subject: "wolverine-http-batch".to_owned(),
            fail_whole_remaining: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Overrides the authenticated subject recorded alongside durable ingress jobs.
    #[must_use]
    pub fn with_subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = subject.into();
        self
    }

    /// Injects `count` deterministic `HTTP 503` store refusals before opening a transaction.
    pub fn arm_store_failure(&self, count: usize) {
        self.fail_whole_remaining.store(count, Ordering::SeqCst);
    }

    /// Borrows the underlying [`raddle_postgres::Store`].
    #[must_use]
    pub fn store(&self) -> &PostgresStore {
        &self.store
    }
}

impl WolverineBatchCustody for PostgresDurableBatchStore {
    fn admit_batch<'a>(
        &'a self,
        queue: &'a str,
        tenant: &'a str,
        envelopes: &'a [WolverineEnvelope],
    ) -> BoxFuture<'a, BatchAdmitOutcome> {
        Box::pin(async move {
            if decrement_if_positive(&self.fail_whole_remaining) {
                return BatchAdmitOutcome::PartialOrUnavailable;
            }
            if envelopes.is_empty() {
                return BatchAdmitOutcome::StoredAll;
            }
            let Ok(mut scope) = self.store.begin().await else {
                return BatchAdmitOutcome::PartialOrUnavailable;
            };
            let now = Utc::now();
            for item in envelopes {
                let delivery = Delivery::new(DeliveryKind::Local, queue, now);
                if scope
                    .stage_received(&self.subject, tenant, &item.envelope, &[delivery])
                    .await
                    .is_err()
                {
                    return BatchAdmitOutcome::PartialOrUnavailable;
                }
            }
            if scope.commit(now).await.is_err() {
                return BatchAdmitOutcome::PartialOrUnavailable;
            }
            for item in envelopes {
                let (sensor, sequence, note) = extract_effect_fields(&item.envelope);
                self.ledger.try_record(EffectRecord {
                    profile: self.profile.clone(),
                    tenant: tenant.to_owned(),
                    request_id: item.envelope.id().to_string(),
                    message_type: item
                        .metadata
                        .message_type
                        .clone()
                        .unwrap_or_else(|| item.envelope.contract().to_owned()),
                    sensor,
                    sequence,
                    note,
                    correlation_id: item.metadata.correlation_id.clone(),
                    recorded_at: now,
                });
            }
            BatchAdmitOutcome::StoredAll
        })
    }
}

/// Validates a safe PostgreSQL schema identifier (`[A-Za-z_][A-Za-z0-9_]{0,62}`).
pub fn validate_postgres_schema_name(schema: &str) -> Result<(), InteropError> {
    let bytes = schema.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 {
        return Err(InteropError::Configuration);
    }
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return Err(InteropError::Configuration);
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err(InteropError::Configuration);
    }
    Ok(())
}

/// Normalizes either a standard libpq URI (`postgres://...` / `postgresql://...`) or an Npgsql
/// ADO.NET semicolon-delimited connection string
/// (`Host=127.0.0.1;Port=5432;Database=...;Username=...`) into a canonical `postgresql://` URL.
pub fn normalize_postgres_connection_url(raw: &str) -> Result<String, InteropError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(InteropError::Configuration);
    }
    if trimmed.starts_with("postgres://") || trimmed.starts_with("postgresql://") {
        let parsed = Url::parse(trimmed).map_err(|_| InteropError::Configuration)?;
        if !parsed.has_host() || parsed.path().trim_start_matches('/').is_empty() {
            return Err(InteropError::Configuration);
        }
        return Ok(parsed.into());
    }

    let mut host: Option<String> = None;
    let mut port: Option<u16> = None;
    let mut database: Option<String> = None;
    let mut username: Option<String> = None;
    let mut password: Option<String> = None;
    let mut sslmode: Option<String> = None;

    for segment in trimmed.split(';') {
        let segment = segment.trim();
        if segment.is_empty() {
            continue;
        }
        let Some((raw_key, raw_value)) = segment.split_once('=') else {
            return Err(InteropError::Configuration);
        };
        let key = raw_key.trim().to_ascii_lowercase();
        let value = raw_value.trim().trim_matches('"').trim_matches('\'');
        match key.as_str() {
            "host" | "server" => host = Some(value.to_owned()),
            "port" => {
                let parsed = value
                    .parse::<u16>()
                    .map_err(|_| InteropError::Configuration)?;
                if parsed == 0 {
                    return Err(InteropError::Configuration);
                }
                port = Some(parsed);
            }
            "database" | "initial catalog" => database = Some(value.to_owned()),
            "username" | "user id" | "user" | "uid" => username = Some(value.to_owned()),
            "password" | "pwd" => password = Some(value.to_owned()),
            "ssl mode" | "sslmode" => {
                let normalized = value.to_ascii_lowercase();
                if matches!(
                    normalized.as_str(),
                    "disable" | "allow" | "prefer" | "require" | "verify-ca" | "verify-full"
                ) {
                    sslmode = Some(normalized);
                }
            }
            _ => {}
        }
    }

    let host = host
        .filter(|h| !h.is_empty())
        .ok_or(InteropError::Configuration)?;
    let database = database
        .filter(|d| !d.is_empty())
        .ok_or(InteropError::Configuration)?;

    let mut url = Url::parse("postgresql://127.0.0.1/").map_err(|_| InteropError::Configuration)?;
    url.set_host(Some(&host))
        .map_err(|_| InteropError::Configuration)?;
    if let Some(p) = port {
        url.set_port(Some(p))
            .map_err(|_| InteropError::Configuration)?;
    }
    if let Some(user) = username.filter(|u| !u.is_empty()) {
        url.set_username(&user)
            .map_err(|_| InteropError::Configuration)?;
    }
    if let Some(pwd) = password {
        url.set_password(Some(&pwd))
            .map_err(|_| InteropError::Configuration)?;
    }
    url.set_path(&format!("/{database}"));
    if let Some(mode) = sslmode {
        url.query_pairs_mut().append_pair("sslmode", &mode);
    }
    Ok(url.into())
}

/// Outcome returned by an inline `/_wolverine/invoke` handler.
#[derive(Clone, Debug)]
pub enum InvokeOutcome {
    /// Typed response envelope encoded with optional explicit media type (`HTTP 200`).
    Reply {
        /// Validated canonical response envelope.
        envelope: Envelope,
        /// Optional explicit body media override (e.g., `"binary/messagepack"`).
        content_type: Option<String>,
    },
    /// Declared no-reply / ack-only command completed (`HTTP 200`, empty body).
    NoReply,
    /// Controlled business failure (`HTTP 500`, binary `FailureAcknowledgement`).
    Failure {
        /// Stable fixture error token carried in `FailureAcknowledgement.message`.
        message: String,
    },
}

/// Application handler dispatch seam for `/_wolverine/invoke`.
pub trait WolverineInvokeHandler: Send + Sync + 'static {
    /// Executes one decoded, authorized Wolverine envelope under `tenant`.
    fn handle<'a>(
        &'a self,
        request: WolverineEnvelope,
        tenant: &'a str,
    ) -> BoxFuture<'a, InvokeOutcome>;
}

/// Standard Phase 2 invoke handler covering H3, `PutReading*`, `ReadingV0Control`, and C1–C5.
#[derive(Clone)]
pub struct DefaultInteropInvokeHandler {
    ledger: InteropWitnessLedger,
    barrier: InteropBarrier,
    profile: String,
}

impl DefaultInteropInvokeHandler {
    /// Builds the standard H3/C1–C5 invoke handler wired to `ledger` and `barrier`.
    #[must_use]
    pub fn new(
        ledger: InteropWitnessLedger,
        barrier: InteropBarrier,
        profile: impl Into<String>,
    ) -> Self {
        Self {
            ledger,
            barrier,
            profile: profile.into(),
        }
    }

    fn record(
        &self,
        tenant: &str,
        req: &WolverineEnvelope,
        profile_override: Option<&str>,
        sensor: String,
        sequence: u32,
        note: Option<String>,
    ) {
        self.ledger.try_record(EffectRecord {
            profile: profile_override.unwrap_or(&self.profile).to_owned(),
            tenant: tenant.to_owned(),
            request_id: req.envelope.id().to_string(),
            message_type: req
                .metadata
                .message_type
                .clone()
                .unwrap_or_else(|| req.envelope.contract().to_owned()),
            sensor,
            sequence,
            note,
            correlation_id: req.metadata.correlation_id.clone(),
            recorded_at: Utc::now(),
        });
    }
}

impl WolverineInvokeHandler for DefaultInteropInvokeHandler {
    fn handle<'a>(
        &'a self,
        request: WolverineEnvelope,
        tenant: &'a str,
    ) -> BoxFuture<'a, InvokeOutcome> {
        Box::pin(async move {
            let contract = request.envelope.contract();
            let now = Utc::now();
            match contract {
                "interop.put-reading" => {
                    let Ok(msg) = request.envelope.decode::<PutReading>() else {
                        return InvokeOutcome::Failure {
                            message: "MALFORMED_PUT_READING".to_owned(),
                        };
                    };
                    self.barrier.wait_if_armed(&msg.sensor).await;
                    self.record(
                        tenant,
                        &request,
                        None,
                        msg.sensor.clone(),
                        msg.sequence,
                        msg.note.clone(),
                    );
                    let receipt = ReadingReceipt {
                        sensor: msg.sensor,
                        sequence: msg.sequence,
                        accepted: true,
                    };
                    reply_envelope(&receipt, now, Some("application/json"))
                }
                "interop.put-reading-ack" => {
                    let Ok(msg) = request.envelope.decode::<PutReadingAckOnly>() else {
                        return InvokeOutcome::Failure {
                            message: "MALFORMED_PUT_READING_ACK".to_owned(),
                        };
                    };
                    self.barrier.wait_if_armed(&msg.sensor).await;
                    self.record(tenant, &request, None, msg.sensor, msg.sequence, msg.note);
                    InvokeOutcome::NoReply
                }
                "interop.put-reading-fail" => {
                    let token = request
                        .envelope
                        .decode::<PutReadingFail>()
                        .ok()
                        .map(|m| m.token)
                        .filter(|t| !t.trim().is_empty())
                        .unwrap_or_else(|| FAILURE_ERROR_TOKEN.to_owned());
                    InvokeOutcome::Failure { message: token }
                }
                "interop.reading-v0" => {
                    let Ok(msg) = request.envelope.decode::<ReadingV0Control>() else {
                        return InvokeOutcome::Failure {
                            message: "MALFORMED_READING_V0".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        None,
                        msg.sensor.clone(),
                        msg.sequence,
                        None,
                    );
                    let receipt = ReadingReceipt {
                        sensor: msg.sensor,
                        sequence: msg.sequence,
                        accepted: true,
                    };
                    reply_envelope(&receipt, now, Some("application/json"))
                }
                "interop.newtonsoft-reading" => {
                    let Ok(graph) = request.envelope.decode::<NewtonsoftReadingGraph>() else {
                        return InvokeOutcome::Failure {
                            message: "MALFORMED_NEWTONSOFT_GRAPH".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c2"),
                        graph.sensor.clone(),
                        graph.sequence,
                        Some(graph.primary.text.clone()),
                    );
                    let receipt = NewtonsoftReadingReceipt::from_validated_graph(&graph);
                    reply_envelope(&receipt, now, Some("application/json"))
                }
                "interop.msgpack-indexed" => {
                    let Ok(msg) = request.envelope.decode::<MessagePackIndexedName>() else {
                        return InvokeOutcome::Failure {
                            message: "MALFORMED_MSGPACK_INDEXED".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c3"),
                        msg.name.clone(),
                        0,
                        Some(msg.name.clone()),
                    );
                    let reply = MessagePackIndexedReply {
                        name: msg.name,
                        accepted: true,
                    };
                    reply_envelope(&reply, now, Some("binary/messagepack"))
                }
                "interop.msgpack-record" => {
                    let Ok(msg) = request.envelope.decode::<MessagePackRecordName>() else {
                        return InvokeOutcome::Failure {
                            message: "MALFORMED_MSGPACK_RECORD".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c3"),
                        msg.name.clone(),
                        0,
                        Some(msg.name.clone()),
                    );
                    let reply = MessagePackRecordReply {
                        name: msg.name,
                        accepted: true,
                    };
                    reply_envelope(&reply, now, Some("binary/messagepack"))
                }
                "interop.msgpack-map" => {
                    let Ok(msg) = request.envelope.decode::<MessagePackMappedName>() else {
                        return InvokeOutcome::Failure {
                            message: "MALFORMED_MSGPACK_MAP".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c3"),
                        msg.name.clone(),
                        0,
                        Some(msg.name.clone()),
                    );
                    let reply = MessagePackMappedReply {
                        name: msg.name,
                        accepted: true,
                    };
                    reply_envelope(&reply, now, Some("binary/messagepack"))
                }
                "interop.memorypack-name" => {
                    let Ok(msg) = request.envelope.decode::<MemoryPackNameMessage>() else {
                        return InvokeOutcome::Failure {
                            message: "MALFORMED_MEMORYPACK".to_owned(),
                        };
                    };
                    let sensor = msg.name.clone().unwrap_or_else(|| "<null>".to_owned());
                    self.record(tenant, &request, Some("c4"), sensor, 0, msg.name.clone());
                    let reply = MemoryPackNameReply {
                        name: msg.name,
                        accepted: true,
                    };
                    reply_envelope(&reply, now, Some("binary/memorypack"))
                }
                "interop.protobuf-name" => {
                    let Ok(msg) = request.envelope.decode::<TestProtobufMessage>() else {
                        return InvokeOutcome::Failure {
                            message: "MALFORMED_PROTOBUF".to_owned(),
                        };
                    };
                    self.record(
                        tenant,
                        &request,
                        Some("c5"),
                        msg.name.clone(),
                        0,
                        Some(msg.name.clone()),
                    );
                    let reply = TestProtobufReply {
                        name: msg.name,
                        accepted: true,
                    };
                    reply_envelope(&reply, now, Some("binary/protobuf"))
                }
                _ => InvokeOutcome::Failure {
                    message: "UNREGISTERED_HANDLER".to_owned(),
                },
            }
        })
    }
}

/// Configuration for the opt-in Wolverine HTTP messaging router (`/_wolverine/*`).
pub struct WolverineTransportConfig {
    /// Bound authenticated tenant for this mounted endpoint.
    pub tenant: String,
    /// Profile label reported on `/_interop/ready` (e.g., `"h3"`, `"http-durable"`, `"c3"`).
    pub profile: String,
    /// Durable store backend label reported on `/_interop/ready` (`"memory"` or `"postgres"`).
    pub durable_store_kind: String,
    /// Explicit set of mounted queue names accepted on `/_wolverine/batch/{queue}`.
    pub allowed_queues: BTreeSet<String>,
    /// Endpoint binding owning aliases, body codecs, limits, and reply URI allowlist.
    pub binding: Arc<WolverineEndpointBinding>,
    /// Structured CloudEvents mapper for `application/cloudevents+json` single invoke control.
    pub cloud_events: Arc<WolverineCloudEventsMapper>,
    /// Durable batch custody store for `/_wolverine/batch/{queue}`.
    pub batch_store: Arc<dyn WolverineBatchCustody>,
    /// Inline invoke handler for `/_wolverine/invoke`.
    pub invoke_handler: Arc<dyn WolverineInvokeHandler>,
    /// Shared witness ledger for `/_interop/effects`.
    pub ledger: InteropWitnessLedger,
    /// Shared pre-effect barrier for `/_interop/barrier/*`.
    pub barrier: InteropBarrier,
}

impl WolverineTransportConfig {
    /// Builds a default H3 configuration mounting queue `"interop"` with an in-memory durable store.
    pub fn with_default_interop(
        tenant: impl Into<String>,
        profile: impl Into<String>,
        binding: Arc<WolverineEndpointBinding>,
        ledger: InteropWitnessLedger,
        barrier: InteropBarrier,
    ) -> Result<(Self, MemoryDurableBatchStore), InteropError> {
        let profile = profile.into();
        let store = MemoryDurableBatchStore::new(ledger.clone(), profile.clone());
        let handler =
            DefaultInteropInvokeHandler::new(ledger.clone(), barrier.clone(), profile.clone());
        let cloud_events = WolverineCloudEventsMapper::new(
            Arc::clone(&binding),
            WolverineCloudEventsOptions::default(),
        )?;
        let mut allowed_queues = BTreeSet::new();
        allowed_queues.insert("interop".to_owned());
        let config = Self {
            tenant: tenant.into(),
            profile,
            durable_store_kind: "memory".to_owned(),
            allowed_queues,
            binding,
            cloud_events: Arc::new(cloud_events),
            batch_store: Arc::new(store.clone()),
            invoke_handler: Arc::new(handler),
            ledger,
            barrier,
        };
        Ok((config, store))
    }

    /// Builds an `HTTP-DURABLE` configuration mounting queue `"interop"` backed by a real
    /// PostgreSQL [`raddle_postgres::Store`] (independent of `.NET`'s `wolverine_app` schema).
    pub fn with_postgres_durable_interop(
        tenant: impl Into<String>,
        profile: impl Into<String>,
        binding: Arc<WolverineEndpointBinding>,
        postgres_store: PostgresStore,
        ledger: InteropWitnessLedger,
        barrier: InteropBarrier,
    ) -> Result<(Self, PostgresDurableBatchStore), InteropError> {
        let profile = profile.into();
        let store = PostgresDurableBatchStore::new(postgres_store, ledger.clone(), profile.clone());
        let handler =
            DefaultInteropInvokeHandler::new(ledger.clone(), barrier.clone(), profile.clone());
        let cloud_events = WolverineCloudEventsMapper::new(
            Arc::clone(&binding),
            WolverineCloudEventsOptions::default(),
        )?;
        let mut allowed_queues = BTreeSet::new();
        allowed_queues.insert("interop".to_owned());
        let config = Self {
            tenant: tenant.into(),
            profile,
            durable_store_kind: "postgres".to_owned(),
            allowed_queues,
            binding,
            cloud_events: Arc::new(cloud_events),
            batch_store: Arc::new(store.clone()),
            invoke_handler: Arc::new(handler),
            ledger,
            barrier,
        };
        Ok((config, store))
    }
}

/// Mounts the opt-in `/_wolverine/batch/{queue}`, `/_wolverine/invoke`, and `/_interop/*` routes.
pub fn wolverine_transport_router(config: WolverineTransportConfig) -> Router {
    let state = Arc::new(config);
    Router::new()
        .route(WOLVERINE_BATCH_PATH, post(handle_wolverine_batch))
        .route(WOLVERINE_INVOKE_PATH, post(handle_wolverine_invoke))
        .route("/_interop/ready", get(handle_transport_ready))
        .route("/_interop/effects", get(handle_transport_effects))
        .route("/_interop/barrier/arm/{key}", post(handle_transport_arm))
        .route("/_interop/barrier/release", post(handle_transport_release))
        .with_state(state)
}

async fn handle_transport_ready(
    State(state): State<Arc<WolverineTransportConfig>>,
) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({
            "ready": true,
            "profile": state.profile,
            "tenant": state.tenant,
            "durableStore": state.durable_store_kind,
        })
        .to_string(),
    )
}

async fn handle_transport_effects(
    State(state): State<Arc<WolverineTransportConfig>>,
) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({
            "effects": state.ledger.snapshot_effects(),
            "barrierEntered": state.barrier.is_entered(),
            "cancelled": state.barrier.cancelled_count(),
        })
        .to_string(),
    )
}

async fn handle_transport_arm(
    State(state): State<Arc<WolverineTransportConfig>>,
    Path(key): Path<String>,
) -> impl IntoResponse {
    state.barrier.arm(key.clone());
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({ "armed": key }).to_string(),
    )
}

async fn handle_transport_release(
    State(state): State<Arc<WolverineTransportConfig>>,
) -> impl IntoResponse {
    state.barrier.release();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({ "released": true }).to_string(),
    )
}

async fn handle_wolverine_batch(
    State(state): State<Arc<WolverineTransportConfig>>,
    Path(queue): Path<String>,
    request: Request,
) -> Response {
    if !state.allowed_queues.contains(&queue) {
        return problem_response(
            StatusCode::NOT_FOUND,
            "Unknown Wolverine queue",
            "Requested batch queue is not mounted.",
        );
    }

    let Some(outer_media) = extract_base_media_type(request.headers()) else {
        return problem_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported Media Type",
            "Wolverine binary batch requires Content-Type: binary/wolverine-envelopes.",
        );
    };
    if outer_media != WOLVERINE_BINARY_BATCH_MEDIA {
        return problem_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported Media Type",
            "Pinned binary batch rejects non-binary/wolverine-envelopes media (including application/cloudevents-batch+json).",
        );
    }

    let limits = state.binding.limits();
    let body = match axum::body::to_bytes(request.into_body(), limits.binary.max_total_frame_bytes)
        .await
    {
        Ok(bytes) => bytes,
        Err(_) => {
            return problem_response(
                StatusCode::BAD_REQUEST,
                "Invalid batch body",
                "Failed to read bounded binary batch body.",
            );
        }
    };

    let raw_frames = match binary::decode_batch(&body, limits.binary) {
        Ok(frames) => frames,
        Err(_) => {
            return problem_response(
                StatusCode::BAD_REQUEST,
                "Malformed binary batch",
                "Binary envelope batch failed framing or length validation.",
            );
        }
    };

    // Prevalidate EVERY member before admitting any envelope to durable custody.
    let mut validated = Vec::with_capacity(raw_frames.len());
    for raw in raw_frames {
        match decode_and_authorize_raw_frame(&state.binding, &state.tenant, &raw, false) {
            Ok(Some(env)) => validated.push(env),
            Ok(None) => {}
            Err(resp) => return *resp,
        }
    }

    match state
        .batch_store
        .admit_batch(&queue, &state.tenant, &validated)
        .await
    {
        BatchAdmitOutcome::StoredAll => StatusCode::OK.into_response(),
        BatchAdmitOutcome::PartialOrUnavailable => problem_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Durable store unavailable",
            "Batch could not confirm custody for all members; retain original IDs and retry.",
        ),
    }
}

async fn handle_wolverine_invoke(
    State(state): State<Arc<WolverineTransportConfig>>,
    request: Request,
) -> Response {
    let Some(outer_media) = extract_base_media_type(request.headers()) else {
        return problem_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported Media Type",
            "Missing Content-Type on /_wolverine/invoke.",
        );
    };

    let limits = state.binding.limits();
    let is_cloud_event = outer_media == CLOUDEVENTS_STRUCTURED_MEDIA;
    if !is_cloud_event && outer_media != WOLVERINE_BINARY_SINGLE_MEDIA {
        return problem_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported Media Type",
            "Wolverine invoke requires binary/wolverine-envelope or application/cloudevents+json.",
        );
    }

    let body = match axum::body::to_bytes(request.into_body(), limits.binary.max_total_frame_bytes)
        .await
    {
        Ok(bytes) => bytes,
        Err(_) => {
            return problem_response(
                StatusCode::BAD_REQUEST,
                "Invalid invoke body",
                "Failed to read bounded invoke body.",
            );
        }
    };

    let (decoded_env, request_headers) = if is_cloud_event {
        let decoded = match state
            .cloud_events
            .decode_structured(&body, Some(Utc::now()))
        {
            Ok(WolverineDecoded::Message(env)) => env,
            Ok(_) => {
                return problem_response(
                    StatusCode::BAD_REQUEST,
                    "Unexpected control CloudEvent",
                    "Structured invoke expects a registered application message.",
                );
            }
            Err(WolverineError::Unsupported) => {
                return problem_response(
                    StatusCode::BAD_REQUEST,
                    "Unsupported CloudEvent contract",
                    "CloudEvent alias or codec is not registered.",
                );
            }
            Err(_) => {
                return problem_response(
                    StatusCode::BAD_REQUEST,
                    "Malformed CloudEvent",
                    "Structured CloudEvents 1.0 payload failed validation.",
                );
            }
        };
        if let Err(resp) =
            authorize_metadata(&state.binding, &state.tenant, &decoded.metadata, true)
        {
            return *resp;
        }
        (decoded, Vec::new())
    } else {
        let raw = match binary::decode_single(&body, limits.binary) {
            Ok(frame) => frame,
            Err(_) => {
                return problem_response(
                    StatusCode::BAD_REQUEST,
                    "Malformed binary envelope",
                    "Binary envelope failed framing or length validation.",
                );
            }
        };
        match decode_and_authorize_raw_frame(&state.binding, &state.tenant, &raw, true) {
            Ok(Some(env)) => (env, raw.headers),
            Ok(None) => return StatusCode::OK.into_response(),
            Err(resp) => return *resp,
        }
    };

    let req_id = decoded_env.envelope.id();
    let req_meta = decoded_env.metadata.clone();
    match state
        .invoke_handler
        .handle(decoded_env, &state.tenant)
        .await
    {
        InvokeOutcome::NoReply => {
            if !is_cloud_event && req_meta.ack_requested {
                match encode_empty_ack_envelope(&state.binding, &req_meta, req_id) {
                    Ok(bytes) => (
                        StatusCode::OK,
                        [(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static(WOLVERINE_BINARY_SINGLE_MEDIA),
                        )],
                        bytes,
                    )
                        .into_response(),
                    Err(_) => problem_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Acknowledgement encoding failed",
                        "Could not encode binary Wolverine acknowledgement.",
                    ),
                }
            } else {
                StatusCode::OK.into_response()
            }
        }
        InvokeOutcome::Reply {
            envelope,
            content_type,
        } => {
            if is_cloud_event {
                let reply_meta = WolverineMetadata::for_response(
                    &req_meta,
                    req_id,
                    envelope.id(),
                    envelope.created_at(),
                );
                match state.cloud_events.encode_structured(&envelope, &reply_meta) {
                    Ok(bytes) => (
                        StatusCode::OK,
                        [(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static(CLOUDEVENTS_STRUCTURED_MEDIA),
                        )],
                        bytes,
                    )
                        .into_response(),
                    Err(_) => problem_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Reply projection failed",
                        "Could not encode structured CloudEvents reply.",
                    ),
                }
            } else {
                match state.binding.encode_inline_reply(
                    &req_meta,
                    &request_headers,
                    &state.tenant,
                    &envelope,
                    content_type.as_deref(),
                ) {
                    Ok(bytes) => (
                        StatusCode::OK,
                        [(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static(WOLVERINE_BINARY_SINGLE_MEDIA),
                        )],
                        bytes,
                    )
                        .into_response(),
                    Err(_) => problem_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Reply encoding failed",
                        "Could not encode binary Wolverine reply.",
                    ),
                }
            }
        }
        InvokeOutcome::Failure { message } => {
            match encode_failure_ack_envelope(&state.binding, &req_meta, req_id, message) {
                Ok(bytes) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static(WOLVERINE_BINARY_SINGLE_MEDIA),
                    )],
                    bytes,
                )
                    .into_response(),
                Err(_) => problem_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Failure encoding error",
                    "Could not encode binary FailureAcknowledgement.",
                ),
            }
        }
    }
}

fn decode_and_authorize_raw_frame(
    binding: &WolverineEndpointBinding,
    configured_tenant: &str,
    raw: &binary::RawBinaryEnvelope,
    check_reply_requested: bool,
) -> Result<Option<WolverineEnvelope>, Box<Response>> {
    let limits = binding.limits();
    let meta = WolverineMetadata::from_binary_envelope(raw, limits).map_err(|_| {
        Box::new(problem_response(
            StatusCode::BAD_REQUEST,
            "Malformed binary metadata",
            "Envelope headers failed validation.",
        ))
    })?;

    if meta
        .message_type
        .as_deref()
        .is_some_and(|t| t == binary::PING_MESSAGE_TYPE || t == "ping")
    {
        return Ok(None);
    }

    authorize_metadata(binding, configured_tenant, &meta, check_reply_requested)?;

    let contract_key = binding
        .aliases()
        .resolve_incoming(meta.message_type.as_deref())
        .map_err(|_| {
            Box::new(problem_response(
                StatusCode::BAD_REQUEST,
                "Unknown message type",
                "Envelope message-type alias is not registered on this endpoint.",
            ))
        })?;

    let raw_media = meta
        .content_type
        .as_deref()
        .unwrap_or_else(|| binding.codecs().default_media());
    let media = raw_media
        .split_once(';')
        .map_or(raw_media, |(head, _)| head)
        .trim()
        .to_ascii_lowercase();
    if media.is_empty()
        || !binding
            .codecs()
            .supports(&media, contract_key.contract.as_str(), contract_key.version)
    {
        return Err(Box::new(problem_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported inner codec",
            "Inner envelope content-type is not supported for the declared contract.",
        )));
    }

    match binding.decode_wire_parts(meta, None, &raw.body, None, Some(raw.sent_at)) {
        Ok(WolverineDecoded::Message(env)) => Ok(Some(env)),
        Ok(WolverineDecoded::Control { .. }) => Ok(None),
        Ok(_) => Err(Box::new(problem_response(
            StatusCode::BAD_REQUEST,
            "Unexpected response envelope",
            "Request route cannot dispatch an acknowledgement or response envelope.",
        ))),
        Err(WolverineError::Unsupported) => Err(Box::new(problem_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported inner codec",
            "Inner body codec refused payload.",
        ))),
        Err(_) => Err(Box::new(problem_response(
            StatusCode::BAD_REQUEST,
            "Malformed envelope body",
            "Envelope body failed typed decoding or validation.",
        ))),
    }
}

fn authorize_metadata(
    binding: &WolverineEndpointBinding,
    configured_tenant: &str,
    meta: &WolverineMetadata,
    check_reply_requested: bool,
) -> Result<(), Box<Response>> {
    if let Some(claimed_tenant) = meta.tenant_id.as_deref().filter(|s| !s.trim().is_empty())
        && claimed_tenant != configured_tenant
    {
        return Err(Box::new(problem_response(
            StatusCode::FORBIDDEN,
            "Tenant mismatch",
            "Envelope tenant-id does not match the configured endpoint tenant.",
        )));
    }
    if let Some(reply_uri) = meta.reply_uri.as_deref().filter(|s| !s.is_empty())
        && binding.validate_reply_uri(reply_uri).is_err()
    {
        return Err(Box::new(problem_response(
            StatusCode::BAD_REQUEST,
            "Unallowlisted reply-uri",
            "Envelope reply-uri is not permitted by this endpoint's allowlist.",
        )));
    }
    if check_reply_requested
        && let Some(reply_alias) = meta.reply_requested.as_deref().filter(|s| !s.is_empty())
        && binding
            .aliases()
            .resolve_incoming(Some(reply_alias))
            .is_err()
    {
        return Err(Box::new(problem_response(
            StatusCode::BAD_REQUEST,
            "Unknown requested reply",
            "Envelope reply-requested alias is not registered on this endpoint.",
        )));
    }
    Ok(())
}

/// Encodes a minimal correlated empty-body `EnvelopeSerializer` reply frame for ack-only
/// `InvokeAsync` calls (`ack-requested: true`).
fn encode_empty_ack_envelope(
    binding: &WolverineEndpointBinding,
    request_meta: &WolverineMetadata,
    request_id: Uuid,
) -> Result<Vec<u8>, WolverineError> {
    let now = Utc::now();
    let meta = WolverineMetadata::for_response(request_meta, request_id, Uuid::new_v4(), now);
    let raw = meta.to_raw_binary_envelope(now, Vec::new())?;
    binary::encode_single(&raw, binding.limits().binary)
}

/// Encodes a binary `EnvelopeSerializer` single frame carrying a `FailureAcknowledgement`
/// (`content-type: binary/wolverine`) correlated to `request_id`.
pub fn encode_failure_ack_envelope(
    binding: &WolverineEndpointBinding,
    request_meta: &WolverineMetadata,
    request_id: Uuid,
    message: String,
) -> Result<Vec<u8>, WolverineError> {
    let limits = binding.limits();
    let ack = FailureAcknowledgement {
        request_id,
        message,
    };
    let body = binary::encode_failure_ack(&ack, limits.max_failure_ack_bytes)?;
    let now = Utc::now();
    let mut meta = WolverineMetadata::for_response(request_meta, request_id, Uuid::new_v4(), now);
    meta.message_type = Some(FAILURE_ACKNOWLEDGEMENT_TYPE.to_owned());
    meta.content_type = Some(WOLVERINE_INTRINSIC_MEDIA.to_owned());
    let raw = meta.to_raw_binary_envelope(now, body)?;
    binary::encode_single(&raw, limits.binary)
}

/// Decoded outcome returned by [`WolverineHttpClient::invoke_binary`].
#[derive(Clone, Debug)]
pub enum WolverineInvokeReply {
    /// Typed response envelope whose `conversation_id` matched the request ID (`HTTP 200`).
    Typed(WolverineEnvelope),
    /// Declared no-reply / ack-only empty response (`HTTP 200`, 0 bytes).
    EmptyAck,
    /// Controlled remote handler failure (`HTTP 500`) verified against both outer
    /// `conversation_id` and inner `.NET Guid` `request_id`.
    FailureAck {
        /// Response wire metadata.
        metadata: WolverineMetadata,
        /// Verified inner failure acknowledgement.
        ack: FailureAcknowledgement,
    },
}

/// Opt-in `R→W` Wolverine HTTP transport client driving `/_wolverine/batch/{queue}` and
/// `/_wolverine/invoke`.
#[derive(Clone)]
pub struct WolverineHttpClient {
    base: Url,
    http: reqwest::Client,
    binding: Arc<WolverineEndpointBinding>,
    cloud_events: Arc<WolverineCloudEventsMapper>,
}

impl WolverineHttpClient {
    /// Creates a client bound to `base_url` and `binding`.
    pub fn new(
        base_url: &str,
        binding: Arc<WolverineEndpointBinding>,
    ) -> Result<Self, InteropError> {
        let base = parse_http_base(base_url)?;
        let http = build_interop_http_client()?;
        let cloud_events = WolverineCloudEventsMapper::new(
            Arc::clone(&binding),
            WolverineCloudEventsOptions::default(),
        )?;
        Ok(Self {
            base,
            http,
            binding,
            cloud_events: Arc::new(cloud_events),
        })
    }

    /// Sends one binary batch (`Content-Type: binary/wolverine-envelopes`) to
    /// `/_wolverine/batch/{queue}`.
    ///
    /// Returns [`InteropError::RetryableUnavailable`] on HTTP 503 so callers retain the exact
    /// original envelope IDs for reliable retry.
    pub async fn send_batch(
        &self,
        queue: &str,
        items: &[(&Envelope, &WolverineMetadata)],
        media_override: Option<&str>,
    ) -> Result<Vec<u8>, InteropError> {
        let limits = self.binding.limits();
        let mut raws = Vec::with_capacity(items.len());
        for &(envelope, meta) in items {
            let (wire_type, media, body) =
                self.binding
                    .encode_wire_parts(envelope, meta, media_override)?;
            let mut out_meta = meta.clone();
            out_meta.id = Some(envelope.id());
            out_meta.sent_at = Some(envelope.created_at());
            out_meta.message_type = Some(wire_type);
            out_meta.content_type = Some(media);
            raws.push(out_meta.to_raw_binary_envelope(envelope.created_at(), body)?);
        }
        let frame = binary::encode_batch(&raws, limits.binary)?;
        let resp = self
            .post_raw(
                &format!("/_wolverine/batch/{queue}"),
                Some(WOLVERINE_BINARY_BATCH_MEDIA),
                frame.clone(),
            )
            .await?;
        match resp.0 {
            200 => Ok(frame),
            503 => Err(InteropError::RetryableUnavailable),
            status => Err(InteropError::UnexpectedStatus(status)),
        }
    }

    /// Executes an inline binary request/reply call to `POST /_wolverine/invoke`.
    ///
    /// Verifies `conversation_id == Some(envelope.id())` on typed replies and verifies BOTH outer
    /// `conversation_id` and inner mixed-endian `FailureAcknowledgement.request_id` on HTTP 500.
    pub async fn invoke_binary(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        media_override: Option<&str>,
    ) -> Result<(WolverineInvokeReply, Vec<u8>, Vec<u8>), InteropError> {
        let request_id = envelope.id();
        let wire_req = self
            .binding
            .encode_binary_single(envelope, meta, media_override)?;
        let (status, resp_bytes) = self
            .post_raw(
                WOLVERINE_INVOKE_PATH,
                Some(WOLVERINE_BINARY_SINGLE_MEDIA),
                wire_req.clone(),
            )
            .await?;

        match status {
            200 if resp_bytes.is_empty() => {
                Ok((WolverineInvokeReply::EmptyAck, wire_req, resp_bytes))
            }
            200 => {
                let limits = self.binding.limits();
                let raw = binary::decode_single(&resp_bytes, limits.binary)?;
                let meta = WolverineMetadata::from_binary_envelope(&raw, limits)?;
                if raw.body.is_empty() && meta.message_type.is_none() {
                    if meta.conversation_id != Some(request_id) {
                        return Err(InteropError::ProtocolMismatch);
                    }
                    return Ok((WolverineInvokeReply::EmptyAck, wire_req, resp_bytes));
                }
                match self.binding.decode_wire_parts(
                    meta,
                    None,
                    &raw.body,
                    None,
                    Some(raw.sent_at),
                )? {
                    WolverineDecoded::Message(env) => {
                        if env.metadata.conversation_id != Some(request_id) {
                            return Err(InteropError::ProtocolMismatch);
                        }
                        Ok((WolverineInvokeReply::Typed(env), wire_req, resp_bytes))
                    }
                    WolverineDecoded::EmptyAck(reply_meta) => {
                        if reply_meta.conversation_id != Some(request_id) {
                            return Err(InteropError::ProtocolMismatch);
                        }
                        Ok((WolverineInvokeReply::EmptyAck, wire_req, resp_bytes))
                    }
                    _ => Err(InteropError::ProtocolMismatch),
                }
            }
            500 => match self.binding.decode_binary_single(&resp_bytes)? {
                WolverineDecoded::FailureAck { metadata, ack } => {
                    if ack.request_id != request_id {
                        return Err(InteropError::ProtocolMismatch);
                    }
                    if let Some(conv) = metadata.conversation_id
                        && conv != request_id
                    {
                        return Err(InteropError::ProtocolMismatch);
                    }
                    Ok((
                        WolverineInvokeReply::FailureAck { metadata, ack },
                        wire_req,
                        resp_bytes,
                    ))
                }
                _ => Err(InteropError::ProtocolMismatch),
            },
            503 => Err(InteropError::RetryableUnavailable),
            other => Err(InteropError::UnexpectedStatus(other)),
        }
    }

    /// Sends one structured CloudEvents 1.0 single invoke (`application/cloudevents+json`).
    pub async fn invoke_cloudevent(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
    ) -> Result<(u16, Vec<u8>, Vec<u8>), InteropError> {
        let wire_req = self.cloud_events.encode_structured(envelope, meta)?;
        let (status, resp_bytes) = self
            .post_raw(
                WOLVERINE_INVOKE_PATH,
                Some(CLOUDEVENTS_STRUCTURED_MEDIA),
                wire_req.clone(),
            )
            .await?;
        Ok((status, wire_req, resp_bytes))
    }

    /// Sends raw bytes with an explicit media type for negative route testing (`RDSB1`,
    /// `application/cloudevents-batch+json`, truncated frames, unknown media).
    pub async fn post_raw(
        &self,
        path: &str,
        content_type: Option<&str>,
        body: Vec<u8>,
    ) -> Result<(u16, Vec<u8>), InteropError> {
        let mut url = self.base.clone();
        url.set_path(path);
        let mut req = self.http.post(url).body(body);
        if let Some(ct) = content_type {
            req = req.header("content-type", ct);
        }
        let resp = req.send().await.map_err(|_| InteropError::Transport)?;
        let status = resp.status().as_u16();
        let bytes = resp
            .bytes()
            .await
            .map_err(|_| InteropError::Transport)?
            .to_vec();
        Ok((status, bytes))
    }
}

fn reply_envelope<M: raddle::wire::WireMessage>(
    message: &M,
    now: chrono::DateTime<Utc>,
    content_type: Option<&str>,
) -> InvokeOutcome {
    match Envelope::with_identity(Uuid::new_v4(), now, message) {
        Ok(envelope) => InvokeOutcome::Reply {
            envelope,
            content_type: content_type.map(str::to_owned),
        },
        Err(_) => InvokeOutcome::Failure {
            message: "REPLY_ENVELOPE_FAILED".to_owned(),
        },
    }
}

fn extract_base_media_type(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::CONTENT_TYPE)?.to_str().ok()?;
    let base = raw.split(';').next()?.trim();
    if base.is_empty() {
        None
    } else {
        Some(base.to_ascii_lowercase())
    }
}

fn decrement_if_positive(counter: &AtomicUsize) -> bool {
    let mut current = counter.load(Ordering::SeqCst);
    while current > 0 {
        match counter.compare_exchange(current, current - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(observed) => current = observed,
        }
    }
    false
}

fn extract_effect_fields(envelope: &Envelope) -> (String, u32, Option<String>) {
    if let Ok(r) = envelope.decode::<PutReading>() {
        return (r.sensor, r.sequence, r.note);
    }
    if let Ok(r) = envelope.decode::<PutReadingAckOnly>() {
        return (r.sensor, r.sequence, r.note);
    }
    if let Ok(r) = envelope.decode::<ReadingV0Control>() {
        return (r.sensor, r.sequence, None);
    }
    (envelope.contract().to_owned(), 0, None)
}
