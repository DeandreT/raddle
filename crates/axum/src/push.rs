//! Inline broker push. Each original owns its own PostgreSQL transaction.
use std::{collections::BTreeMap, panic::AssertUnwindSafe, sync::Arc, time::Duration};

use axum::{
    Router,
    extract::{Request, State},
    http::StatusCode,
    routing::post,
};
use chrono::{TimeDelta, Utc};
use futures_util::{FutureExt, future::BoxFuture};
use raddle::{SubscriptionName, wire::WireMessage};
use raddle_postgres::{
    Scope, Store,
    http_responses::{self, ClaimResult, ResponseKey, StoredResponse},
};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::{ApiError, Authenticator, Permission, Principal};

/// Mount under a different prefix with `Router::nest`.
pub const PUSH_PATH: &str = "/_raddle/push";
const LIMIT: usize = 1024 * 1024;
const RETRY: StatusCode = StatusCode::INTERNAL_SERVER_ERROR;
const RECEIPT: &[u8] = b"raddle.push.v1";

/// Mapper output. Keep the original JSON bytes, not a reserialized DTO.
/// Routing, reply addresses and identity are deliberately not mapper inputs to dispatch.
pub struct PushItem {
    /// Stable original identifier, not the batch's delivery identifier.
    pub id: Uuid,
    /// Positive delivery attempt, excluded from identity.
    pub attempt: u32,
    /// Allowlisted wire name.
    pub contract: String,
    /// Exact schema version.
    pub version: u32,
    /// Original immutable JSON payload.
    pub payload: Vec<u8>,
}

/// A registered handler receives only the verified origin and its typed member.
pub struct Delivery<M> {
    /// Verified identity or the application's explicitly fixed anonymous identity.
    pub principal: Principal,
    /// Stable original ID.
    pub id: Uuid,
    /// Positive broker delivery attempt.
    pub attempt: u32,
    /// Decoded message.
    pub message: M,
}

/// Report a terminal disposition only after its work (including a DLQ copy) succeeds.
pub enum Disposition {
    /// Success depends on any returned outgoing send succeeding.
    Handled,
    /// An error policy has already handled the failure.
    HandledError,
    /// Terminal policy decision, already settled.
    Discarded,
    /// Confirmed dead-letter handling, already settled.
    DeadLettered,
    /// Roll back and ask for whole-request redelivery.
    Retry,
}

/// Inline continuation. A failed success-path send prevents acknowledgement.
/// An optional fault notification cannot reverse an already settled error policy.
pub struct Outcome {
    disposition: Disposition,
    outgoing: Option<BoxFuture<'static, Result<(), ApiError>>>,
}

impl From<Disposition> for Outcome {
    fn from(disposition: Disposition) -> Self {
        Self {
            disposition,
            outgoing: None,
        }
    }
}

impl Disposition {
    /// The receiver awaits this future before recording the disposition.
    pub fn with_outgoing(
        self,
        send: impl Future<Output = Result<(), ApiError>> + Send + 'static,
    ) -> Outcome {
        Outcome {
            disposition: self,
            outgoing: Some(Box::pin(send)),
        }
    }
}

type Work = Box<
    dyn for<'a> FnOnce(&'a mut Scope<'static>) -> BoxFuture<'a, Result<Outcome, ApiError>> + Send,
>;
type Prepare = dyn Fn(Principal, &PushItem) -> Result<Work, ApiError> + Send + Sync;
type Mapper = dyn Fn(&[u8]) -> Result<Vec<PushItem>, ApiError> + Send + Sync;
enum Access {
    Protected(Box<dyn Authenticator>),
    Anonymous(Principal),
}

/// Explicit registrations for one logical push origin. No routes are installed by default.
pub struct PushReceiver {
    store: Store,
    endpoint: String,
    retention: TimeDelta,
    mapper: Box<Mapper>,
    access: Option<Access>,
    handlers: BTreeMap<(&'static str, u32), Box<Prepare>>,
    slots: Semaphore,
}

impl PushReceiver {
    /// Use a stable endpoint name. Return an empty vector for malformed/no message
    /// (400), an error for mapper failure (500). Input is bounded to 1 MiB.
    pub fn new(
        name: &str,
        store: Store,
        retention: Duration,
        mapper: impl Fn(&[u8]) -> Result<Vec<PushItem>, ApiError> + Send + Sync + 'static,
    ) -> Result<Self, ApiError> {
        if SubscriptionName::try_new(name).is_err()
            || !(Duration::from_secs(1)..=Duration::from_secs(365 * 86400)).contains(&retention)
        {
            return Err(ApiError::invalid());
        }
        Ok(Self {
            store,
            endpoint: format!("push.v1.{:x}", Sha256::digest(name.as_bytes())),
            retention: TimeDelta::from_std(retention).map_err(|_| ApiError::invalid())?,
            mapper: Box::new(mapper),
            access: None,
            handlers: BTreeMap::new(),
            slots: Semaphore::new(32),
        })
    }

    /// Require verified bearer credentials with Invoke permission.
    pub fn require_authorization(mut self, auth: impl Authenticator) -> Self {
        self.access = Some(Access::Protected(Box::new(auth)));
        self
    }

    /// Explicitly trust the surrounding application boundary; never read identity from the request.
    pub fn allow_anonymous(mut self, principal: Principal) -> Result<Self, ApiError> {
        principal.require(Permission::Invoke)?;
        self.access = Some(Access::Anonymous(principal));
        Ok(self)
    }

    /// Register an exact wire contract. Use the borrowed scope for business writes.
    /// Returning an error rolls back this original and asks for redelivery.
    pub fn register<M: WireMessage>(
        &mut self,
        handle: impl for<'a> Fn(
            Delivery<M>,
            &'a mut Scope<'static>,
        ) -> BoxFuture<'a, Result<Outcome, ApiError>>
        + Send
        + Sync
        + 'static,
    ) -> Result<&mut Self, ApiError> {
        let key = (M::NAME, M::VERSION);
        if SubscriptionName::try_new(M::NAME).is_err()
            || M::VERSION == 0
            || self.handlers.len() >= 128
            || self.handlers.contains_key(&key)
        {
            return Err(ApiError::invalid());
        }
        let handle = Arc::new(handle);
        self.handlers.insert(
            key,
            Box::new(move |principal, item| {
                let message =
                    serde_json::from_slice(&item.payload).map_err(|_| ApiError::invalid())?;
                let delivery = Delivery {
                    principal,
                    id: item.id,
                    attempt: item.attempt,
                    message,
                };
                let handle = Arc::clone(&handle);
                Ok(Box::new(move |scope| handle(delivery, scope)))
            }),
        );
        Ok(self)
    }

    /// Build a bounded POST route. Unconfigured authorization fails closed at startup.
    pub fn build(self) -> Result<Router, ApiError> {
        if self.access.is_none() || self.handlers.is_empty() {
            return Err(ApiError::invalid());
        }
        Ok(Router::new()
            .route(PUSH_PATH, post(receive))
            .with_state(Arc::new(self)))
    }

    async fn run(&self, request: Request) -> Result<StatusCode, ApiError> {
        let principal = match &self.access {
            Some(Access::Protected(auth)) => {
                crate::transport::authenticate(auth.as_ref(), request.headers())?
            }
            Some(Access::Anonymous(p)) => p.clone(),
            None => return Err(ApiError::unauthorized()),
        };
        let Ok(_slot) = self.slots.try_acquire() else {
            return Ok(RETRY);
        };
        let body = match axum::body::to_bytes(request.into_body(), LIMIT).await {
            Ok(bytes) => bytes,
            Err(error)
                if std::error::Error::source(&error)
                    .is_some_and(|source| source.is::<http_body_util::LengthLimitError>()) =>
            {
                return Ok(StatusCode::PAYLOAD_TOO_LARGE);
            }
            Err(_) => return Ok(RETRY),
        };
        if body.is_empty() {
            return Err(ApiError::invalid());
        }
        let Ok(items) = (self.mapper)(&body) else {
            return Ok(RETRY);
        };
        if !(1..=128).contains(&items.len()) {
            return Err(ApiError::invalid());
        }
        let mut batch = Vec::with_capacity(items.len());
        let mut originals = BTreeMap::new();
        let mut remaining = LIMIT;
        for item in items {
            remaining = remaining
                .checked_sub(item.payload.len())
                .ok_or_else(ApiError::invalid)?;
            if item.id.is_nil() || item.attempt == 0 {
                return Err(ApiError::invalid());
            }
            let prepare = self
                .handlers
                .get(&(item.contract.as_str(), item.version))
                .ok_or_else(ApiError::invalid)?;
            let key = ResponseKey::new(
                Some(principal.tenant()),
                Some(principal.subject()),
                Some(&self.endpoint),
                &item.id.to_string(),
            )
            .map_err(|_| ApiError::invalid())?;
            let mut hash = Sha256::new();
            hash.update((item.contract.len() as u64).to_be_bytes());
            hash.update(item.contract.as_bytes());
            hash.update(item.version.to_be_bytes());
            hash.update(&item.payload);
            let hash = <[u8; 32]>::from(hash.finalize());
            // A later conflicting original must not leave a committed prefix.
            let id = item.id;
            let work = prepare(principal.clone(), &item)?;
            if let Some(previous) = originals.insert(id, hash) {
                if previous != hash {
                    return Ok(StatusCode::UNPROCESSABLE_ENTITY);
                }
                continue;
            }
            batch.push((key, hash, work));
        }
        for (key, hash, work) in batch {
            let status = self.member(key, hash, work).await.unwrap_or(RETRY);
            if status != StatusCode::OK {
                return Ok(status);
            }
        }
        Ok(StatusCode::OK)
    }

    async fn member(
        &self,
        key: ResponseKey,
        hash: [u8; 32],
        work: Work,
    ) -> Result<StatusCode, raddle_postgres::Error> {
        let mut scope = self.store.begin().await?;
        let claim =
            match http_responses::claim(&mut scope, &key, &hash, Utc::now() + self.retention)
                .await?
            {
                ClaimResult::Claimed(c) => c,
                ClaimResult::Replay(r)
                    if r.status == 200 && r.body == RECEIPT && r.location.is_none() =>
                {
                    return Ok(StatusCode::OK);
                }
                ClaimResult::Mismatch => return Ok(StatusCode::UNPROCESSABLE_ENTITY),
                _ => return Ok(RETRY),
            };
        let Ok(Outcome {
            disposition,
            outgoing,
        }) = work(&mut scope).await
        else {
            scope.rollback().await?;
            return Ok(RETRY);
        };
        let failed = match outgoing {
            Some(send) => send.await.is_err(),
            None => false,
        };
        if matches!(disposition, Disposition::Retry)
            || (failed && matches!(disposition, Disposition::Handled))
        {
            scope.rollback().await?;
            return Ok(RETRY);
        }
        http_responses::complete_with_retention(
            &mut scope,
            &claim,
            &StoredResponse {
                status: 200,
                body: RECEIPT.to_vec(),
                location: None,
            },
            self.retention,
        )
        .await?;
        scope.commit(Utc::now()).await?;
        Ok(StatusCode::OK)
    }
}

async fn receive(
    State(receiver): State<Arc<PushReceiver>>,
    request: Request,
) -> Result<StatusCode, ApiError> {
    // Drop failed request work (including any open scope) before answering.
    let run = AssertUnwindSafe(receiver.run(request)).catch_unwind();
    match tokio::time::timeout(Duration::from_secs(15), run).await {
        Ok(Ok(response)) => response,
        _ => Ok(RETRY),
    }
}
