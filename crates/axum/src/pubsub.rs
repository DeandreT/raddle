//! Authenticated wrapped Google Pub/Sub push into committed PostgreSQL custody.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::routing::post;
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, TimeDelta, Utc};
use raddle::SubscriptionName;
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::http_responses::{self, ClaimResult, ResponseKey, StoredResponse};
use raddle_postgres::{Delivery, DeliveryKind, Error as StoreError, Store};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use crate::{ApiError, Authenticator, ErrorCode, Permission, Principal};

/// The mounted POST route for wrapped push requests.
pub const PUSH_PATH: &str = "/_raddle/pubsub/push";
/// Maximum wrapped JSON body size. The resulting envelope has the normal 1 MiB limit.
pub const MAX_PUSH_BYTES: usize = 2 * 1024 * 1024;
const MAX_BATCH_ITEMS: usize = 8;

/// Immutable broker message data available to a subscription's typed mapper.
/// Attributes and ordering keys are publisher inputs, never credentials.
pub struct PushMessage {
    id: String,
    published_at: DateTime<Utc>,
    data: Vec<u8>,
    attributes: BTreeMap<String, String>,
    ordering_key: String,
    delivery_attempt: Option<u32>,
}

impl PushMessage {
    /// Provider message ID; unique within the configured subscription.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Timestamp supplied by Pub/Sub when the message was published.
    pub fn published_at(&self) -> DateTime<Utc> {
        self.published_at
    }

    /// Base64-decoded application bytes.
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// Untrusted publisher attributes.
    pub fn attributes(&self) -> &BTreeMap<String, String> {
        &self.attributes
    }

    /// Publisher-supplied ordering key, or empty when absent.
    pub fn ordering_key(&self) -> &str {
        &self.ordering_key
    }

    /// Positive delivery attempt reported by the verified push sender, when
    /// included. This is delivery metadata; durable worker attempts are separate.
    pub fn delivery_attempt(&self) -> Option<u32> {
        self.delivery_attempt
    }
}

type Map = dyn Fn(&PushMessage, Uuid) -> Result<Vec<Envelope>, ApiError> + Send + Sync;

struct Subscription {
    tenant: String,
    subject: String,
    destination: String,
    source: String,
    map: Box<Map>,
}

/// Frozen subscription allowlist over an application-owned store and authenticator.
/// The application provisions the schema and mounts the returned Axum router.
pub struct PubsubPush {
    store: Store,
    auth: Arc<dyn Authenticator>,
    subscriptions: BTreeMap<String, Subscription>,
    concurrency: usize,
    deadline: Duration,
}

impl PubsubPush {
    /// Sets the verifier. It receives only the bounded initial bearer header.
    /// The default is 32 active push requests with a 10-second budget.
    pub fn new(store: Store, auth: impl Authenticator) -> Self {
        Self {
            store,
            auth: Arc::new(auth),
            subscriptions: BTreeMap::new(),
            concurrency: 32,
            deadline: Duration::from_secs(10),
        }
    }

    /// Sets immediate admission capacity and whole-request budget.
    pub fn with_limits(mut self, concurrency: usize, deadline: Duration) -> Result<Self, ApiError> {
        if !(1..=1024).contains(&concurrency)
            || !(Duration::from_millis(1)..=Duration::from_secs(120)).contains(&deadline)
        {
            return Err(ApiError::invalid());
        }
        self.concurrency = concurrency;
        self.deadline = deadline;
        Ok(self)
    }

    /// Registers data as JSON for one native wire contract and one local queue.
    pub fn subscribe<M: WireMessage>(
        &mut self,
        resource: &str,
        tenant: &str,
        subject: &str,
        destination: &str,
    ) -> Result<&mut Self, ApiError> {
        self.subscribe_with(resource, tenant, subject, destination, |message| {
            serde_json::from_slice::<M>(message.data()).map_err(|_| ApiError::invalid())
        })
    }

    /// Registers a bounded, deterministic, side-effect-free mapper for one exact
    /// subscription. The independently verified tenant and subject must both match.
    pub fn subscribe_with<M: WireMessage>(
        &mut self,
        resource: &str,
        tenant: &str,
        subject: &str,
        destination: &str,
        map: impl Fn(&PushMessage) -> Result<M, ApiError> + Send + Sync + 'static,
    ) -> Result<&mut Self, ApiError> {
        self.register::<M>(
            resource,
            tenant,
            subject,
            destination,
            move |message, id| {
                let typed = map(message)?;
                let envelope = Envelope::with_identity(id, message.published_at(), &typed)
                    .map_err(|_| ApiError::invalid())?;
                Ok(vec![envelope])
            },
        )
    }

    /// Registers an application-owned batch format on an exact subscription.
    /// One wrapped Pub/Sub message may carry one through eight local jobs.
    /// All jobs and the HTTP receipt commit in one transaction. The mapper must
    /// preserve item order and content across delivery attempts.
    pub fn subscribe_batch_with<M: WireMessage>(
        &mut self,
        resource: &str,
        tenant: &str,
        subject: &str,
        destination: &str,
        map: impl Fn(&PushMessage) -> Result<Vec<M>, ApiError> + Send + Sync + 'static,
    ) -> Result<&mut Self, ApiError> {
        self.register::<M>(
            resource,
            tenant,
            subject,
            destination,
            move |message, id| {
                let items = map(message)?;
                if !(1..=MAX_BATCH_ITEMS).contains(&items.len()) {
                    return Err(ApiError::invalid());
                }
                items
                    .iter()
                    .enumerate()
                    .map(|(index, item)| {
                        Envelope::with_identity(
                            batch_identity(id, index),
                            message.published_at(),
                            item,
                        )
                        .map_err(|_| ApiError::invalid())
                    })
                    .collect()
            },
        )
    }

    fn register<M: WireMessage>(
        &mut self,
        resource: &str,
        tenant: &str,
        subject: &str,
        destination: &str,
        map: impl Fn(&PushMessage, Uuid) -> Result<Vec<Envelope>, ApiError> + Send + Sync + 'static,
    ) -> Result<&mut Self, ApiError> {
        Principal::try_new(tenant, subject, []).map_err(|_| ApiError::invalid())?;
        if !valid_subscription(resource)
            || SubscriptionName::try_new(destination).is_err()
            || SubscriptionName::try_new(M::NAME).is_err()
            || M::VERSION == 0
            || self.subscriptions.len() >= 256
            || self.subscriptions.contains_key(resource)
        {
            return Err(ApiError::invalid());
        }
        let source = format!("pubsub.{:x}", Sha256::digest(resource.as_bytes()));
        self.subscriptions.insert(
            resource.into(),
            Subscription {
                tenant: tenant.into(),
                subject: subject.into(),
                destination: destination.into(),
                source,
                map: Box::new(map),
            },
        );
        Ok(self)
    }

    /// Mounts the receiver. No anonymous route, listener, migration or worker is started.
    pub fn build(self) -> Result<Router, ApiError> {
        if self.subscriptions.is_empty() {
            return Err(ApiError::invalid());
        }
        let admission = Semaphore::new(self.concurrency);
        Ok(Router::new()
            .route(PUSH_PATH, post(receive))
            .with_state(Arc::new((self, admission))))
    }
}

#[derive(Deserialize)]
struct Push {
    subscription: String,
    message: WrappedMessage,
    #[serde(rename = "deliveryAttempt", default)]
    delivery_attempt: Option<DeliveryAttempt>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum DeliveryAttempt {
    Number(u32),
    Text(String),
}

impl DeliveryAttempt {
    fn positive(self) -> Result<u32, ApiError> {
        let attempt = match self {
            Self::Number(attempt) => attempt,
            Self::Text(attempt) => attempt.parse().map_err(|_| ApiError::invalid())?,
        };
        (attempt > 0)
            .then_some(attempt)
            .ok_or_else(ApiError::invalid)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WrappedMessage {
    #[serde(default)]
    data: String,
    #[serde(default)]
    attributes: BTreeMap<String, String>,
    message_id: Option<String>,
    #[serde(rename = "message_id")]
    alternate_id: Option<String>,
    publish_time: Option<DateTime<Utc>>,
    #[serde(rename = "publish_time")]
    alternate_time: Option<DateTime<Utc>>,
    #[serde(default)]
    ordering_key: String,
}

impl WrappedMessage {
    fn decode(self, delivery_attempt: Option<u32>) -> Result<PushMessage, ApiError> {
        let id = aliases(self.message_id, self.alternate_id)?;
        if id.is_empty()
            || id.len() > 128
            || !id.bytes().all(|b| b.is_ascii_graphic())
            || self.ordering_key.len() > 1024
            || self.ordering_key.chars().any(char::is_control)
            || self.attributes.len() > 100
            || self
                .attributes
                .iter()
                .any(|(key, value)| key.is_empty() || key.len() > 256 || value.len() > 1024)
        {
            return Err(ApiError::invalid());
        }
        let data = STANDARD
            .decode(self.data)
            .map_err(|_| ApiError::invalid())?;
        if data.is_empty() && self.attributes.is_empty() {
            return Err(ApiError::invalid());
        }
        Ok(PushMessage {
            id,
            published_at: aliases(self.publish_time, self.alternate_time)?,
            data,
            attributes: self.attributes,
            ordering_key: self.ordering_key,
            delivery_attempt,
        })
    }
}

fn aliases<T: Eq>(primary: Option<T>, alternate: Option<T>) -> Result<T, ApiError> {
    if let (Some(primary), Some(alternate)) = (&primary, &alternate)
        && primary != alternate
    {
        return Err(ApiError::invalid());
    }
    primary.or(alternate).ok_or_else(ApiError::invalid)
}

async fn receive(
    State(state): State<Arc<(PubsubPush, Semaphore)>>,
    request: Request,
) -> Result<StatusCode, ApiError> {
    let deadline = Instant::now() + state.0.deadline;
    let principal = authenticate(state.0.auth.as_ref(), request.headers())?;
    let mut media = request.headers().get_all(header::CONTENT_TYPE).iter();
    if !media
        .next()
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("application/json"))
        })
        || media.next().is_some()
        || request.headers().contains_key(header::CONTENT_ENCODING)
    {
        return Err(ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ErrorCode::UnsupportedMediaType,
            "wrapped JSON required",
        ));
    }
    let _permit = state.1.try_acquire().map_err(|_| ApiError::unavailable())?;
    timeout_at(deadline, async {
        let body = axum::body::to_bytes(request.into_body(), MAX_PUSH_BYTES)
            .await
            .map_err(|error| {
                if std::error::Error::source(&error)
                    .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
                {
                    ApiError::new(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        ErrorCode::PayloadTooLarge,
                        "wrapped push size limit exceeded",
                    )
                } else {
                    ApiError::invalid()
                }
            })?;
        let push: Push = serde_json::from_slice(&body).map_err(|_| ApiError::invalid())?;
        let subscription = state
            .0
            .subscriptions
            .get(&push.subscription)
            .filter(|binding| {
                binding.tenant == principal.tenant() && binding.subject == principal.subject()
            })
            .ok_or_else(ApiError::forbidden)?;
        let attempt = push
            .delivery_attempt
            .map(DeliveryAttempt::positive)
            .transpose()?;
        let message = push.message.decode(attempt)?;
        if Instant::now() >= deadline {
            return Err(ApiError::unavailable());
        }
        settle(&state.0.store, subscription, &principal, &message).await
    })
    .await
    .map_err(|_| ApiError::unavailable())?
}

async fn settle(
    store: &Store,
    binding: &Subscription,
    principal: &Principal,
    message: &PushMessage,
) -> Result<StatusCode, ApiError> {
    let key = ResponseKey::new(
        Some(principal.tenant()),
        None,
        Some(&binding.source),
        message.id(),
    )
    .map_err(|_| ApiError::invalid())?;
    // Hash decoded data and sorted metadata. Redelivery count and wrapper spelling
    // are not part of the immutable message. This also fences non-injective mappers.
    let mut fingerprint = Sha256::new();
    fingerprint.update(Sha256::digest(message.data()));
    fingerprint.update(
        serde_json::to_vec(&(
            message.published_at(),
            message.attributes(),
            message.ordering_key(),
        ))
        .map_err(|_| ApiError::invalid())?,
    );
    let fingerprint = fingerprint.finalize().into();
    let now = Utc::now();
    let mut scope = store.begin().await.map_err(|_| ApiError::unavailable())?;
    let claim = match http_responses::claim(
        &mut scope,
        &key,
        &fingerprint,
        now + TimeDelta::days(31),
    )
    .await
    {
        Ok(ClaimResult::Claimed(claim)) => claim,
        Ok(ClaimResult::Replay(receipt)) if receipt.status == 204 => {
            return Ok(StatusCode::NO_CONTENT);
        }
        Ok(ClaimResult::Mismatch) => return Err(conflict()),
        _ => return Err(ApiError::unavailable()),
    };
    let id = message_identity(&binding.source, message.id());
    let envelopes = (binding.map)(message, id)?;
    let mut delivery = Delivery::new(DeliveryKind::Local, &binding.destination, now);
    if !message.ordering_key().is_empty() {
        let digest = Sha256::digest(message.ordering_key().as_bytes());
        delivery.partition_key = Some(format!("{}:{digest:x}", binding.source));
    }
    for envelope in &envelopes {
        scope
            .stage_received(
                &binding.source,
                principal.tenant(),
                envelope,
                std::slice::from_ref(&delivery),
            )
            .await
            .map_err(|error| match error {
                StoreError::IdentityConflict => conflict(),
                StoreError::Wire(_) => ApiError::invalid(),
                _ => ApiError::unavailable(),
            })?;
    }
    http_responses::complete(
        &mut scope,
        &claim,
        &StoredResponse {
            status: 204,
            body: Vec::new(),
            location: None,
        },
    )
    .await
    .map_err(|_| ApiError::unavailable())?;
    scope
        .commit(now)
        .await
        .map_err(|_| ApiError::unavailable())?;
    Ok(StatusCode::NO_CONTENT)
}

fn message_identity(source: &str, id: &str) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"raddle.pubsub.push.v1\0");
    hash.update(source.as_bytes());
    hash.update(id.as_bytes());
    identity_from_hash(hash)
}

fn batch_identity(carrier: Uuid, index: usize) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"raddle.pubsub.push.batch.v1\0");
    hash.update(carrier.as_bytes());
    hash.update((index as u64).to_be_bytes());
    identity_from_hash(hash)
}

fn identity_from_hash(hash: Sha256) -> Uuid {
    let mut identity = [0; 16];
    identity.copy_from_slice(&hash.finalize()[..16]);
    identity[6] = (identity[6] & 0x0f) | 0x80;
    identity[8] = (identity[8] & 0x3f) | 0x80;
    Uuid::from_bytes(identity)
}

fn valid_subscription(resource: &str) -> bool {
    let parts: Vec<_> = resource.splitn(5, '/').collect();
    let ["projects", project, "subscriptions", subscription] = parts.as_slice() else {
        return false;
    };
    !project.is_empty()
        && project.len() <= 128
        && project
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b':'))
        && (3..=255).contains(&subscription.len())
        && subscription.as_bytes()[0].is_ascii_alphabetic()
        && !subscription.starts_with("goog")
        && subscription.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'+' | b'%')
        })
}

fn authenticate(auth: &dyn Authenticator, headers: &HeaderMap) -> Result<Principal, ApiError> {
    let mut credentials = headers.get_all(header::AUTHORIZATION).iter();
    let mut credential = credentials
        .next()
        .filter(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.split_once(' '))
                .is_some_and(|(scheme, token)| {
                    scheme.eq_ignore_ascii_case("Bearer")
                        && !token.is_empty()
                        && token.len() <= 4096
                        && token.bytes().all(|b| b.is_ascii_graphic())
                })
        })
        .cloned()
        .ok_or_else(ApiError::unauthorized)?;
    if credentials.next().is_some() {
        return Err(ApiError::unauthorized());
    }
    let mut verified_input = HeaderMap::new();
    credential.set_sensitive(true);
    verified_input.insert(header::AUTHORIZATION, credential);
    let principal = auth.authenticate(&verified_input)?;
    principal.require(Permission::Invoke)?;
    Ok(principal)
}

fn conflict() -> ApiError {
    ApiError::new(
        StatusCode::CONFLICT,
        ErrorCode::Conflict,
        "push message identity conflicts",
    )
}
