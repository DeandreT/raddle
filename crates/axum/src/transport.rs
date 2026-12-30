//! Queue-specific HTTP batch intake with per-member PostgreSQL custody receipts.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use chrono::Utc;
use raddle::SubscriptionName;
use raddle::wire::{Envelope, EnvelopeLimits, WireError, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind, Error as StoreError, Store};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::{ApiError, Authenticator, ErrorCode, Permission, Principal};

#[cfg(feature = "transport-client")]
mod client;
#[cfg(feature = "transport-buffered")]
pub use client::buffered::BufferedTransport;
mod invoke;
#[cfg(feature = "transport-client")]
pub use client::{BatchEndpoint, BatchMember, BatchReport, TransportClient, TransportClientError};
#[cfg(feature = "transport-cloudevents")]
pub use invoke::CLOUD_EVENT_CONTENT_TYPE;
#[cfg(feature = "transport-client")]
pub use invoke::client::{InvokeClient, InvokeEndpoint, InvokeError};
pub use invoke::{INVOKE_CONTENT_TYPE, INVOKE_PATH, InvokeIngress};

/// Receiver route; the queue segment selects an explicitly configured destination.
pub const BATCH_PATH: &str = "/_raddle/batch/{queue}";
/// Native length-delimited envelope batch format.
pub const BATCH_CONTENT_TYPE: &str = "application/vnd.raddle.envelope-batch";
/// Maximum number of members in a batch.
pub const MAX_BATCH_MEMBERS: usize = 64;
/// Maximum total encoded HTTP body size, including member lengths.
pub const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;

/// Outcome for one member, in the same order as the submitted batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchReceipt {
    /// The database committed custody, including an exact previously committed duplicate.
    Accepted,
    /// No confirmation; retry the original member with the original identity.
    Retry,
    /// Invalid content, unsupported type or conflicting immutable identity.
    Rejected,
}

/// Finite ordered result. Only `Accepted` confirms a member's custody.
#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BatchReceipts {
    /// One result per member; request-wide failures have no receipt body.
    pub members: Vec<BatchReceipt>,
}

/// Extended response with the original identity for each well-formed envelope.
/// An unparseable or unread member has no identity. Older clients can read
/// the unchanged `members` field as [`BatchReceipts`].
#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IdentifiedBatchReceipts {
    /// One result per member in submission order.
    pub members: Vec<BatchReceipt>,
    /// One optional identity per member in the same order.
    pub message_ids: Vec<Option<uuid::Uuid>>,
}

type Validator = fn(&Envelope) -> bool;
type Authorization = dyn Fn(&Principal) -> bool + Send + Sync;

/// A fixed PostgreSQL queue and independent authorization rule.
pub struct BatchQueue {
    store: Store,
    authorize: Arc<Authorization>,
    contracts: BTreeMap<(&'static str, u32), Validator>,
}

impl BatchQueue {
    /// Requires an explicit authorization decision for this queue. The caller
    /// must also have the existing `Permission::Invoke` permission.
    pub fn new(
        store: Store,
        authorize: impl Fn(&Principal) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            store,
            authorize: Arc::new(authorize),
            contracts: BTreeMap::new(),
        }
    }

    /// Enrolls exactly this native contract and schema version. Its typed body
    /// must decode successfully before custody can be attempted.
    pub fn allow<M: WireMessage>(&mut self) -> Result<&mut Self, ApiError> {
        let key = (M::NAME, M::VERSION);
        if !valid_name(M::NAME)
            || M::VERSION == 0
            || self.contracts.len() >= 256
            || self.contracts.contains_key(&key)
        {
            return Err(ApiError::invalid());
        }
        self.contracts
            .insert(key, |envelope| envelope.decode::<M>().is_ok());
        Ok(self)
    }

    fn accepts(&self, envelope: &Envelope) -> bool {
        native_envelope(envelope).is_ok()
            && self.contracts.iter().any(|(&(name, version), validate)| {
                name == envelope.contract() && version == envelope.version() && validate(envelope)
            })
    }
}

/// Registers a native batch receiver that can be merged into an existing Axum
/// application. This builder does not start a listener or migrate storage.
pub struct BatchIngress {
    auth: Arc<dyn Authenticator>,
    queues: BTreeMap<String, BatchQueue>,
    capacity: usize,
    deadline: Duration,
}

impl BatchIngress {
    /// Uses the existing authenticator and defaults to 32 concurrent requests
    /// with a 15-second whole-batch budget.
    pub fn new(auth: impl Authenticator) -> Self {
        Self {
            auth: Arc::new(auth),
            queues: BTreeMap::new(),
            capacity: 32,
            deadline: Duration::from_secs(15),
        }
    }

    /// Validates immediate admission and whole-request time bounds.
    pub fn with_limits(mut self, capacity: usize, deadline: Duration) -> Result<Self, ApiError> {
        if !(1..=1024).contains(&capacity)
            || !(Duration::from_millis(1)..=Duration::from_secs(120)).contains(&deadline)
        {
            return Err(ApiError::invalid());
        }
        self.capacity = capacity;
        self.deadline = deadline;
        Ok(self)
    }

    /// Registers one exact queue alias and its authorized transport contracts.
    pub fn queue(&mut self, name: &str, queue: BatchQueue) -> Result<&mut Self, ApiError> {
        if !valid_name(name)
            || queue.contracts.is_empty()
            || self.queues.len() >= 128
            || self.queues.contains_key(name)
        {
            return Err(ApiError::invalid());
        }
        self.queues.insert(name.to_owned(), queue);
        Ok(self)
    }

    /// Produces the queue batch route. Other application endpoints are left to
    /// the caller's existing router.
    pub fn build(self) -> Result<Router, ApiError> {
        if self.queues.is_empty() {
            return Err(ApiError::invalid());
        }
        let state = Arc::new(IngressState {
            auth: self.auth,
            queues: self.queues,
            slots: Semaphore::new(self.capacity),
            deadline: self.deadline,
        });
        Ok(Router::new()
            .route(BATCH_PATH, post(receive))
            .with_state(state))
    }
}

struct IngressState {
    auth: Arc<dyn Authenticator>,
    queues: BTreeMap<String, BatchQueue>,
    slots: Semaphore,
    deadline: Duration,
}

async fn receive(
    State(state): State<Arc<IngressState>>,
    Path(queue_name): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let deadline = tokio::time::Instant::now() + state.deadline;
    let principal = authenticate(state.auth.as_ref(), request.headers())?;
    let queue = state
        .queues
        .get(&queue_name)
        .ok_or_else(ApiError::not_found)?;
    if !(queue.authorize)(&principal) {
        return Err(ApiError::forbidden());
    }
    require_media(request.headers(), BATCH_CONTENT_TYPE)?;
    let _permit = state
        .slots
        .try_acquire()
        .map_err(|_| ApiError::unavailable())?;
    let body = tokio::time::timeout_at(deadline, read_body(request.into_body(), MAX_BATCH_BYTES))
        .await
        .map_err(|_| ApiError::unavailable())??;
    // Validate every frame boundary before staging any jobs. A malformed
    // envelope within known boundaries is only a member-level refusal.
    let members = frames(&body)?;
    let mut receipts = Vec::with_capacity(members.len());
    let mut message_ids = Vec::with_capacity(members.len());
    for bytes in members {
        if tokio::time::Instant::now() >= deadline {
            receipts.push(BatchReceipt::Retry);
            message_ids.push(None);
            continue;
        }
        let Ok(envelope) = Envelope::from_slice(bytes, EnvelopeLimits::default()) else {
            receipts.push(BatchReceipt::Rejected);
            message_ids.push(None);
            continue;
        };
        message_ids.push(Some(envelope.id()));
        let receipt = if queue.accepts(&envelope) {
            tokio::time::timeout_at(deadline, accept(queue, &principal, &queue_name, &envelope))
                .await
                .unwrap_or(BatchReceipt::Retry)
        } else {
            BatchReceipt::Rejected
        };
        receipts.push(receipt);
    }
    Ok((
        receipt_status(&receipts),
        [(header::CACHE_CONTROL, "no-store")],
        axum::Json(IdentifiedBatchReceipts {
            members: receipts,
            message_ids,
        }),
    )
        .into_response())
}

pub(crate) fn authenticate(
    auth: &dyn Authenticator,
    headers: &HeaderMap,
) -> Result<Principal, ApiError> {
    let mut authorization = headers.get_all(header::AUTHORIZATION).iter();
    let mut credential = authorization
        .next()
        .filter(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.strip_prefix("Bearer "))
                .is_some_and(|token| {
                    !token.is_empty()
                        && token.len() <= 4096
                        && token.bytes().all(|b| b.is_ascii_graphic())
                })
        })
        .cloned()
        .ok_or_else(ApiError::unauthorized)?;
    if authorization.next().is_some() {
        return Err(ApiError::unauthorized());
    }
    // Only the verified bearer goes to the verifier. Headers such as tenant,
    // message identity and queue preferences must not influence identity.
    let mut auth_headers = HeaderMap::new();
    credential.set_sensitive(true);
    auth_headers.insert(header::AUTHORIZATION, credential);
    let principal = auth.authenticate(&auth_headers)?;
    principal.require(Permission::Invoke)?;
    Ok(principal)
}

fn require_media(headers: &HeaderMap, media: &'static str) -> Result<(), ApiError> {
    let mut content_types = headers.get_all(header::CONTENT_TYPE).iter();
    if content_types.next().is_none_or(|value| value != media) || content_types.next().is_some() {
        return Err(ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ErrorCode::UnsupportedMediaType,
            "unsupported transport content type",
        ));
    }
    if headers.contains_key(header::CONTENT_ENCODING) {
        return Err(ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ErrorCode::UnsupportedMediaType,
            "transport content encoding is not supported",
        ));
    }
    Ok(())
}

fn receipt_status(receipts: &[BatchReceipt]) -> StatusCode {
    if receipts.iter().all(|item| *item == BatchReceipt::Accepted) {
        StatusCode::OK
    } else if receipts.contains(&BatchReceipt::Retry) {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::UNPROCESSABLE_ENTITY
    }
}

fn native_envelope(envelope: &Envelope) -> Result<(), WireError> {
    envelope.require_legacy_dispatch()?;
    envelope.plaintext_payload()?;
    Ok(())
}

async fn read_body(body: Body, limit: usize) -> Result<axum::body::Bytes, ApiError> {
    axum::body::to_bytes(body, limit).await.map_err(|error| {
        if std::error::Error::source(&error)
            .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
        {
            ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                ErrorCode::PayloadTooLarge,
                "transport body size limit exceeded",
            )
        } else {
            ApiError::invalid()
        }
    })
}

async fn accept(
    queue: &BatchQueue,
    principal: &Principal,
    name: &str,
    envelope: &Envelope,
) -> BatchReceipt {
    let now = Utc::now();
    let outcome = async {
        let mut scope = queue.store.begin().await?;
        scope
            .stage_received(
                principal.subject(),
                principal.tenant(),
                envelope,
                &[Delivery::new(DeliveryKind::Local, name, now)],
            )
            .await?;
        scope.commit(now).await
    }
    .await;
    match outcome {
        Ok(()) => BatchReceipt::Accepted,
        Err(StoreError::IdentityConflict | StoreError::Wire(_) | StoreError::Invalid(_)) => {
            BatchReceipt::Rejected
        }
        Err(_) => BatchReceipt::Retry,
    }
}

/// Frames already validated envelopes for `BATCH_CONTENT_TYPE`. Invalid or
/// oversized batches fail before producing a request body.
pub fn encode_batch(envelopes: &[Envelope]) -> Result<Vec<u8>, ApiError> {
    if !(1..=MAX_BATCH_MEMBERS).contains(&envelopes.len()) {
        return Err(ApiError::invalid());
    }
    frame_envelopes(envelopes.iter())
}

fn frame_envelopes<'a>(
    envelopes: impl IntoIterator<Item = &'a Envelope>,
) -> Result<Vec<u8>, ApiError> {
    let mut result = Vec::new();
    for envelope in envelopes {
        native_envelope(envelope).map_err(|_| ApiError::invalid())?;
        envelope
            .validate(EnvelopeLimits::default())
            .map_err(|_| ApiError::invalid())?;
        let bytes = envelope.to_vec().map_err(|_| ApiError::invalid())?;
        if result.len() + 4 + bytes.len() > MAX_BATCH_BYTES {
            return Err(ApiError::invalid());
        }
        result.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        result.extend_from_slice(&bytes);
    }
    Ok(result)
}

fn frames(mut bytes: &[u8]) -> Result<Vec<&[u8]>, ApiError> {
    let mut frames = Vec::new();
    while !bytes.is_empty() {
        if frames.len() == MAX_BATCH_MEMBERS {
            return Err(ApiError::invalid());
        }
        let (length, remainder) = bytes
            .split_first_chunk::<4>()
            .ok_or_else(ApiError::invalid)?;
        let (frame, next) = remainder
            .split_at_checked(u32::from_be_bytes(*length) as usize)
            .ok_or_else(ApiError::invalid)?;
        frames.push(frame);
        bytes = next;
    }
    if frames.is_empty() {
        return Err(ApiError::invalid());
    }
    Ok(frames)
}

fn valid_name(name: &str) -> bool {
    name.len() <= 128 && SubscriptionName::try_new(name).is_ok()
}
