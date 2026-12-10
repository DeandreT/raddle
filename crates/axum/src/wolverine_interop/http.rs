//! Opt-in `H1` (strict STJ JSON) and `H2` (isolated restricted Newtonsoft graph) HTTP adapters.
//!
//! Each profile mounts only its explicitly selected routes (`POST /interop/readings`,
//! `POST /interop/readings/optional`, or `POST /interop/newtonsoft`) without modifying global
//! Axum serialization or unselected sibling routes.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::Utc;
use raddle_serialization::Limits;
use raddle_serialization::wolverine::NewtonsoftGraphPolicy;
use serde::Serialize;
use serde_json::json;
use url::Url;
use uuid::Uuid;

use super::codecs::{
    decode_strict_newtonsoft_graph, decode_strict_newtonsoft_receipt, default_newtonsoft_policy,
    encode_newtonsoft_graph, encode_newtonsoft_receipt,
};
use super::contracts::{
    MISSING_SENSOR, NewtonsoftReadingGraph, NewtonsoftReadingReceipt, PutReading,
    REQUEST_ID_HEADER, ReadingReceipt, TENANT_HEADER,
};
use super::{EffectRecord, InteropBarrier, InteropError, InteropWitnessLedger};

/// Route path for H1 required-body JSON readings (`POST /interop/readings`).
pub const H1_READINGS_PATH: &str = "/interop/readings";
/// Route path for H1 optional-body JSON readings (`POST /interop/readings/optional`).
pub const H1_OPTIONAL_READINGS_PATH: &str = "/interop/readings/optional";
/// Route path for isolated H2 Newtonsoft shared-reference graphs (`POST /interop/newtonsoft`).
pub const H2_NEWTONSOFT_PATH: &str = "/interop/newtonsoft";

const DEFAULT_MAX_BODY_BYTES: usize = 256 * 1024;
const PROBLEM_JSON_MEDIA: &str = "application/problem+json";

/// Configuration for the H1 strict application-JSON interop router.
#[derive(Clone)]
pub struct H1InteropConfig {
    /// Authenticated tenant required in `X-Interop-Tenant`.
    pub tenant: String,
    /// Maximum accepted HTTP request body size in bytes.
    pub max_body_bytes: usize,
    /// Shared business witness ledger.
    pub ledger: InteropWitnessLedger,
    /// Cancellable pre-effect barrier.
    pub barrier: InteropBarrier,
}

impl H1InteropConfig {
    /// Creates an H1 configuration for `tenant` with default bounds.
    #[must_use]
    pub fn new(tenant: impl Into<String>) -> Self {
        Self {
            tenant: tenant.into(),
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            ledger: InteropWitnessLedger::new(),
            barrier: InteropBarrier::new(),
        }
    }
}

/// Builds the opt-in H1 router (`POST /interop/readings`, `POST /interop/readings/optional`,
/// and `/_interop/*` control endpoints).
pub fn h1_router(config: H1InteropConfig) -> Router {
    let state = Arc::new(config);
    Router::new()
        .route(H1_READINGS_PATH, post(handle_h1_required))
        .route(H1_OPTIONAL_READINGS_PATH, post(handle_h1_optional))
        .route("/_interop/ready", get(handle_h1_ready))
        .route("/_interop/effects", get(handle_h1_effects))
        .route("/_interop/barrier/arm/{key}", post(handle_h1_arm))
        .route("/_interop/barrier/release", post(handle_h1_release))
        .with_state(state)
}

/// Minimal unselected native sibling route proving H1/H2 guards never alter global routes.
pub fn unselected_native_sibling_router() -> Router {
    Router::new().route(
        "/native/sibling",
        post(|body: axum::body::Bytes| async move {
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/octet-stream")],
                body,
            )
        }),
    )
}

async fn handle_h1_ready(State(state): State<Arc<H1InteropConfig>>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({
            "ready": true,
            "profile": "h1",
            "tenant": state.tenant,
        })
        .to_string(),
    )
}

async fn handle_h1_effects(State(state): State<Arc<H1InteropConfig>>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({
            "effects": state.ledger.snapshot_effects(),
            "signalRClientReceipts": state.ledger.snapshot_signalr_client_receipts(),
            "barrierEntered": state.barrier.is_entered(),
            "cancelled": state.barrier.cancelled_count(),
        })
        .to_string(),
    )
}

async fn handle_h1_arm(
    State(state): State<Arc<H1InteropConfig>>,
    Path(key): Path<String>,
) -> impl IntoResponse {
    state.barrier.arm(key.clone());
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({ "armed": key }).to_string(),
    )
}

async fn handle_h1_release(State(state): State<Arc<H1InteropConfig>>) -> impl IntoResponse {
    state.barrier.release();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({ "released": true }).to_string(),
    )
}

async fn handle_h1_required(
    State(state): State<Arc<H1InteropConfig>>,
    request: Request,
) -> Response {
    if let Err(resp) = enforce_tenant_and_accept(request.headers(), &state.tenant) {
        return *resp;
    }
    if !is_json_content_type(request.headers()) {
        return problem_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported Media Type",
            "H1 requires Content-Type: application/json.",
        );
    }
    let request_id = extract_request_id(request.headers());
    let body = match read_bounded_body(request.into_body(), state.max_body_bytes).await {
        Ok(bytes) => bytes,
        Err(resp) => return resp,
    };
    if body.iter().all(u8::is_ascii_whitespace) {
        return problem_response(
            StatusCode::BAD_REQUEST,
            "Missing required body",
            "POST /interop/readings requires a non-empty JSON body.",
        );
    }
    let reading: PutReading = match decode_strict_stj_json(&body) {
        Ok(value) => value,
        Err(()) => {
            return problem_response(
                StatusCode::BAD_REQUEST,
                "Malformed JSON request",
                "Request body must be a valid strict PutReading JSON object.",
            );
        }
    };
    if reading.sensor == MISSING_SENSOR {
        return empty_not_found();
    }

    state.barrier.wait_if_armed(&reading.sensor).await;

    state.ledger.try_record(EffectRecord {
        profile: "h1".to_owned(),
        tenant: state.tenant.clone(),
        request_id,
        message_type: "interop.put-reading.V1".to_owned(),
        sensor: reading.sensor.clone(),
        sequence: reading.sequence,
        note: reading.note.clone(),
        correlation_id: None,
        recorded_at: Utc::now(),
    });

    let receipt = ReadingReceipt {
        sensor: reading.sensor,
        sequence: reading.sequence,
        accepted: true,
    };
    json_ok_response(&receipt)
}

async fn handle_h1_optional(
    State(state): State<Arc<H1InteropConfig>>,
    request: Request,
) -> Response {
    if let Err(resp) = enforce_tenant_and_accept(request.headers(), &state.tenant) {
        return *resp;
    }
    let has_json_ct = is_json_content_type(request.headers());
    let request_id = extract_request_id(request.headers());
    let body = match read_bounded_body(request.into_body(), state.max_body_bytes).await {
        Ok(bytes) => bytes,
        Err(resp) => return resp,
    };

    let reading = if body.iter().all(u8::is_ascii_whitespace) {
        None
    } else {
        if !has_json_ct {
            return problem_response(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Unsupported Media Type",
                "Non-empty body on /interop/readings/optional requires Content-Type: application/json.",
            );
        }
        match decode_strict_stj_json::<PutReading>(&body) {
            Ok(value) => Some(value),
            Err(()) => {
                return problem_response(
                    StatusCode::BAD_REQUEST,
                    "Malformed JSON request",
                    "Optional body must be a valid strict PutReading JSON object.",
                );
            }
        }
    };

    let sensor = reading
        .as_ref()
        .map_or_else(|| "optional-empty".to_owned(), |r| r.sensor.clone());
    let sequence = reading.as_ref().map_or(0, |r| r.sequence);
    let note = reading.as_ref().and_then(|r| r.note.clone());

    state.ledger.try_record(EffectRecord {
        profile: "h1-optional".to_owned(),
        tenant: state.tenant.clone(),
        request_id,
        message_type: "interop.put-reading.V1".to_owned(),
        sensor: sensor.clone(),
        sequence,
        note,
        correlation_id: None,
        recorded_at: Utc::now(),
    });

    let receipt = ReadingReceipt {
        sensor,
        sequence,
        accepted: true,
    };
    json_ok_response(&receipt)
}

/// Configuration for the isolated H2 restricted-Newtonsoft HTTP router.
#[derive(Clone)]
pub struct H2NewtonsoftConfig {
    /// Authenticated tenant required in `X-Interop-Tenant`.
    pub tenant: String,
    /// Maximum accepted HTTP request body size in bytes.
    pub max_body_bytes: usize,
    /// Explicit `$type` allowlist and depth/node policy.
    pub policy: NewtonsoftGraphPolicy,
    /// Serialization bounds applied during graph normalization.
    pub limits: Limits,
    /// Shared business witness ledger.
    pub ledger: InteropWitnessLedger,
    /// Cancellable pre-effect barrier.
    pub barrier: InteropBarrier,
}

impl H2NewtonsoftConfig {
    /// Builds an isolated H2 configuration with the allowlisted `Interop.Note` policy.
    pub fn new(tenant: impl Into<String>) -> Result<Self, InteropError> {
        Ok(Self {
            tenant: tenant.into(),
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            policy: default_newtonsoft_policy()?,
            limits: Limits::default(),
            ledger: InteropWitnessLedger::new(),
            barrier: InteropBarrier::new(),
        })
    }
}

/// Builds the isolated opt-in H2 router (`POST /interop/newtonsoft` + `/_interop/*` controls).
pub fn h2_newtonsoft_router(config: H2NewtonsoftConfig) -> Router {
    let state = Arc::new(config);
    Router::new()
        .route(H2_NEWTONSOFT_PATH, post(handle_h2_newtonsoft))
        .route("/_interop/ready", get(handle_h2_ready))
        .route("/_interop/effects", get(handle_h2_effects))
        .route("/_interop/barrier/arm/{key}", post(handle_h2_arm))
        .route("/_interop/barrier/release", post(handle_h2_release))
        .with_state(state)
}

async fn handle_h2_ready(State(state): State<Arc<H2NewtonsoftConfig>>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({
            "ready": true,
            "profile": "h2",
            "tenant": state.tenant,
        })
        .to_string(),
    )
}

async fn handle_h2_effects(State(state): State<Arc<H2NewtonsoftConfig>>) -> impl IntoResponse {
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

async fn handle_h2_arm(
    State(state): State<Arc<H2NewtonsoftConfig>>,
    Path(key): Path<String>,
) -> impl IntoResponse {
    state.barrier.arm(key.clone());
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({ "armed": key }).to_string(),
    )
}

async fn handle_h2_release(State(state): State<Arc<H2NewtonsoftConfig>>) -> impl IntoResponse {
    state.barrier.release();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({ "released": true }).to_string(),
    )
}

async fn handle_h2_newtonsoft(
    State(state): State<Arc<H2NewtonsoftConfig>>,
    request: Request,
) -> Response {
    if let Err(resp) = enforce_tenant_and_accept(request.headers(), &state.tenant) {
        return *resp;
    }
    if !is_json_content_type(request.headers()) {
        return problem_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported Media Type",
            "H2 requires Content-Type: application/json.",
        );
    }
    let request_id = extract_request_id(request.headers());
    let body = match read_bounded_body(request.into_body(), state.max_body_bytes).await {
        Ok(bytes) => bytes,
        Err(resp) => return resp,
    };
    if body.iter().all(u8::is_ascii_whitespace) {
        return problem_response(
            StatusCode::BAD_REQUEST,
            "Missing required body",
            "POST /interop/newtonsoft requires a non-empty JSON graph body.",
        );
    }
    let graph = match decode_strict_newtonsoft_graph(&body, &state.policy, state.limits) {
        Ok(graph) => graph,
        Err(_) => {
            return problem_response(
                StatusCode::BAD_REQUEST,
                "Invalid Newtonsoft graph",
                "Request failed allowlisted $type, $id/$ref identity, or nesting bounds.",
            );
        }
    };
    if graph.sensor == MISSING_SENSOR {
        return empty_not_found();
    }

    state.barrier.wait_if_armed(&graph.sensor).await;

    state.ledger.try_record(EffectRecord {
        profile: "h2".to_owned(),
        tenant: state.tenant.clone(),
        request_id,
        message_type: "interop.newtonsoft-reading.V1".to_owned(),
        sensor: graph.sensor.clone(),
        sequence: graph.sequence,
        note: Some(graph.primary.text.clone()),
        correlation_id: None,
        recorded_at: Utc::now(),
    });

    let receipt = NewtonsoftReadingReceipt::from_validated_graph(&graph);
    match encode_newtonsoft_receipt(&receipt, state.limits) {
        Ok(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            bytes,
        )
            .into_response(),
        Err(_) => problem_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Graph projection failed",
            "Could not project receipt graph.",
        ),
    }
}

/// Captured raw HTTP response returned by [`H1InteropClient`] and [`H2NewtonsoftClient`].
#[derive(Clone, Debug)]
pub struct CapturedHttpResponse {
    /// Observed HTTP status code.
    pub status: u16,
    /// Observed `Content-Type` header if present.
    pub content_type: Option<String>,
    /// Raw wire response body bytes.
    pub body: Vec<u8>,
}

/// Typed `R→W` HTTP client for H1 (`POST /interop/readings` and `/interop/readings/optional`).
#[derive(Clone)]
pub struct H1InteropClient {
    base: Url,
    http: reqwest::Client,
    tenant: String,
}

impl H1InteropClient {
    /// Configures an H1 client bound to `base_url` and authenticated `tenant`.
    pub fn new(base_url: &str, tenant: impl Into<String>) -> Result<Self, InteropError> {
        let base = parse_http_base(base_url)?;
        let http = build_interop_http_client()?;
        Ok(Self {
            base,
            http,
            tenant: tenant.into(),
        })
    }

    /// Sends a typed [`PutReading`] to `POST /interop/readings` and decodes the [`ReadingReceipt`].
    pub async fn post_reading(
        &self,
        reading: &PutReading,
        request_id: &str,
    ) -> Result<(ReadingReceipt, Vec<u8>, Vec<u8>), InteropError> {
        let wire_req = serde_json::to_vec(reading).map_err(|_| InteropError::Envelope)?;
        let resp = self
            .send_raw(
                H1_READINGS_PATH,
                wire_req.clone(),
                Some("application/json"),
                Some("application/json"),
                Some(&self.tenant),
                Some(request_id),
            )
            .await?;
        if resp.status != StatusCode::OK.as_u16() {
            return Err(InteropError::UnexpectedStatus(resp.status));
        }
        let receipt: ReadingReceipt =
            decode_strict_stj_json(&resp.body).map_err(|()| InteropError::ProtocolMismatch)?;
        Ok((receipt, wire_req, resp.body))
    }

    /// Sends an optional reading (`None` = empty body) to `POST /interop/readings/optional`.
    pub async fn post_optional(
        &self,
        reading: Option<&PutReading>,
        request_id: &str,
    ) -> Result<ReadingReceipt, InteropError> {
        let (body, ct) = match reading {
            Some(value) => (
                serde_json::to_vec(value).map_err(|_| InteropError::Envelope)?,
                Some("application/json"),
            ),
            None => (Vec::new(), None),
        };
        let resp = self
            .send_raw(
                H1_OPTIONAL_READINGS_PATH,
                body,
                ct,
                Some("application/json"),
                Some(&self.tenant),
                Some(request_id),
            )
            .await?;
        if resp.status != StatusCode::OK.as_u16() {
            return Err(InteropError::UnexpectedStatus(resp.status));
        }
        decode_strict_stj_json(&resp.body).map_err(|()| InteropError::ProtocolMismatch)
    }

    /// Sends an arbitrary raw HTTP POST request for negative and recovery checks.
    pub async fn send_raw(
        &self,
        path: &str,
        body: Vec<u8>,
        content_type: Option<&str>,
        accept: Option<&str>,
        tenant: Option<&str>,
        request_id: Option<&str>,
    ) -> Result<CapturedHttpResponse, InteropError> {
        send_raw_post(
            &self.http,
            &self.base,
            path,
            body,
            content_type,
            accept,
            tenant,
            request_id,
        )
        .await
    }
}

/// Typed `R→W` HTTP client for isolated H2 (`POST /interop/newtonsoft`).
#[derive(Clone)]
pub struct H2NewtonsoftClient {
    base: Url,
    http: reqwest::Client,
    tenant: String,
    policy: NewtonsoftGraphPolicy,
    limits: Limits,
}

impl H2NewtonsoftClient {
    /// Configures an H2 client bound to `base_url` and `tenant` with strict `Interop.Note` policy.
    pub fn new(base_url: &str, tenant: impl Into<String>) -> Result<Self, InteropError> {
        let base = parse_http_base(base_url)?;
        let http = build_interop_http_client()?;
        Ok(Self {
            base,
            http,
            tenant: tenant.into(),
            policy: default_newtonsoft_policy()?,
            limits: Limits::default(),
        })
    }

    /// Sends a constrained shared-reference [`NewtonsoftReadingGraph`] and verifies the reply graph.
    pub async fn post_graph(
        &self,
        graph: &NewtonsoftReadingGraph,
        request_id: &str,
    ) -> Result<(NewtonsoftReadingReceipt, Vec<u8>, Vec<u8>), InteropError> {
        let wire_req = encode_newtonsoft_graph(graph, self.limits)?;
        let resp = self
            .send_raw(
                wire_req.clone(),
                Some("application/json"),
                Some("application/json"),
                Some(&self.tenant),
                Some(request_id),
            )
            .await?;
        if resp.status != StatusCode::OK.as_u16() {
            return Err(InteropError::UnexpectedStatus(resp.status));
        }
        let receipt = decode_strict_newtonsoft_receipt(&resp.body, &self.policy, self.limits)?;
        Ok((receipt, wire_req, resp.body))
    }

    /// Sends raw bytes to `POST /interop/newtonsoft` for negative and recovery assertions.
    pub async fn send_raw(
        &self,
        body: Vec<u8>,
        content_type: Option<&str>,
        accept: Option<&str>,
        tenant: Option<&str>,
        request_id: Option<&str>,
    ) -> Result<CapturedHttpResponse, InteropError> {
        send_raw_post(
            &self.http,
            &self.base,
            H2_NEWTONSOFT_PATH,
            body,
            content_type,
            accept,
            tenant,
            request_id,
        )
        .await
    }
}

pub(crate) fn parse_http_base(raw: &str) -> Result<Url, InteropError> {
    let url = Url::parse(raw).map_err(|_| InteropError::Configuration)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(InteropError::Configuration);
    }
    Ok(url)
}

pub(crate) fn build_interop_http_client() -> Result<reqwest::Client, InteropError> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()
        .map_err(|_| InteropError::Configuration)
}

#[allow(clippy::too_many_arguments)]
async fn send_raw_post(
    http: &reqwest::Client,
    base: &Url,
    path: &str,
    body: Vec<u8>,
    content_type: Option<&str>,
    accept: Option<&str>,
    tenant: Option<&str>,
    request_id: Option<&str>,
) -> Result<CapturedHttpResponse, InteropError> {
    let mut url = base.clone();
    url.set_path(path);
    let mut req = http.post(url).body(body);
    if let Some(ct) = content_type {
        req = req.header("content-type", ct);
    }
    if let Some(acc) = accept {
        req = req.header("accept", acc);
    }
    if let Some(t) = tenant {
        req = req.header(TENANT_HEADER, t);
    }
    if let Some(id) = request_id {
        req = req.header(REQUEST_ID_HEADER, id);
    }
    let resp = req.send().await.map_err(|_| InteropError::Transport)?;
    let status = resp.status().as_u16();
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let body = resp
        .bytes()
        .await
        .map_err(|_| InteropError::Transport)?
        .to_vec();
    Ok(CapturedHttpResponse {
        status,
        content_type,
        body,
    })
}

fn enforce_tenant_and_accept(
    headers: &HeaderMap,
    expected_tenant: &str,
) -> Result<(), Box<Response>> {
    let supplied = headers
        .get(TENANT_HEADER)
        .and_then(|value| value.to_str().ok());
    if supplied != Some(expected_tenant) {
        return Err(Box::new(problem_response(
            StatusCode::FORBIDDEN,
            "Tenant mismatch",
            "Header 'X-Interop-Tenant' does not match the configured tenant.",
        )));
    }

    if let Some(accept_raw) = headers.get(header::ACCEPT) {
        let Ok(accept) = accept_raw.to_str() else {
            return Err(Box::new(problem_response(
                StatusCode::NOT_ACCEPTABLE,
                "Not Acceptable",
                "Invalid Accept header.",
            )));
        };
        if !accept.trim().is_empty() && !accepts_strict_json(accept) {
            return Err(Box::new(problem_response(
                StatusCode::NOT_ACCEPTABLE,
                "Not Acceptable",
                "Strict JSON interop requires Accept: application/json.",
            )));
        }
    }
    Ok(())
}

fn accepts_strict_json(accept: &str) -> bool {
    accept.split(',').any(|entry| {
        let media = entry.split(';').next().unwrap_or("").trim();
        media.eq_ignore_ascii_case("application/json")
    })
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|raw| {
            let base = raw.split(';').next().unwrap_or("").trim();
            base.eq_ignore_ascii_case("application/json")
        })
}

fn extract_request_id(headers: &HeaderMap) -> String {
    headers
        .get(REQUEST_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| Uuid::new_v4().to_string(), str::to_owned)
}

async fn read_bounded_body(body: Body, max_bytes: usize) -> Result<Vec<u8>, Response> {
    axum::body::to_bytes(body, max_bytes)
        .await
        .map(|bytes| bytes.to_vec())
        .map_err(|_| {
            problem_response(
                StatusCode::BAD_REQUEST,
                "Body read failed",
                "HTTP request body exceeded configured bounds or closed unexpectedly.",
            )
        })
}

fn decode_strict_stj_json<T: Serialize + serde::de::DeserializeOwned>(
    bytes: &[u8],
) -> Result<T, ()> {
    let trimmed = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    raddle_serialization::BodyCodec::<T>::decode(
        &raddle_serialization::Json,
        trimmed,
        Limits::default(),
    )
    .map_err(|_| ())
}

fn empty_not_found() -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::NOT_FOUND;
    response
}

fn json_ok_response<T: Serialize>(value: &T) -> Response {
    match serde_json::to_vec(value) {
        Ok(bytes) => (
            StatusCode::OK,
            [(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            bytes,
        )
            .into_response(),
        Err(_) => problem_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Serialization error",
            "Could not serialize JSON response.",
        ),
    }
}

pub(crate) fn problem_response(status: StatusCode, title: &str, detail: &str) -> Response {
    let payload = json!({
        "status": status.as_u16(),
        "title": title,
        "detail": detail,
    })
    .to_string();
    (
        status,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static(PROBLEM_JSON_MEDIA),
        )],
        payload,
    )
        .into_response()
}
