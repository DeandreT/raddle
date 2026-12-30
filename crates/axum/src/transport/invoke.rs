use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use futures_util::future::BoxFuture;
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use raddle::{ExecutionError, Runtime};
#[cfg(feature = "transport-cloudevents")]
use raddle_serialization::cloudevents::Mapper;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use super::{Authorization, authenticate, native_envelope, read_body, require_media, valid_name};
use crate::{ApiError, Authenticated, Authenticator, ErrorCode, Principal};

#[cfg(feature = "transport-client")]
pub(super) mod client;

/// Native peer inline request/reply route.
pub const INVOKE_PATH: &str = "/_raddle/invoke";
/// One canonical Raddle envelope, used for requests, replies and failure acknowledgments.
pub const INVOKE_CONTENT_TYPE: &str = "application/vnd.raddle.envelope+json";
/// Optional structured CloudEvents request media type for inline invocation.
#[cfg(feature = "transport-cloudevents")]
pub const CLOUD_EVENT_CONTENT_TYPE: &str = "application/cloudevents+json";
const REPLY_CONTRACT: &str = "raddle-reply-contract";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HandlerFailure {
    request_id: Uuid,
}

impl WireMessage for HandlerFailure {
    const NAME: &'static str = "raddle.http.invoke-failure";
    const VERSION: u32 = 1;
}

type Call =
    dyn Fn(Principal, Envelope) -> BoxFuture<'static, Result<Envelope, ApiError>> + Send + Sync;

struct Operation {
    authorize: Box<Authorization>,
    reply: &'static str,
    call: Box<Call>,
}

/// Explicit allowlist of native inline request and reply contracts.
/// The application owns the listener and the business execution runtime.
pub struct InvokeIngress {
    auth: Arc<dyn Authenticator>,
    operations: BTreeMap<(&'static str, u32), Operation>,
    capacity: usize,
    timeout: Duration,
    #[cfg(feature = "transport-cloudevents")]
    cloud_events: Option<Mapper>,
}

impl InvokeIngress {
    /// Starts with no registered operations and a 15-second, 32-call budget.
    pub fn new(auth: impl Authenticator) -> Self {
        Self {
            auth: Arc::new(auth),
            operations: BTreeMap::new(),
            capacity: 32,
            timeout: Duration::from_secs(15),
            #[cfg(feature = "transport-cloudevents")]
            cloud_events: None,
        }
    }

    /// Sets immediate admission and the whole-call deadline.
    pub fn with_limits(mut self, capacity: usize, timeout: Duration) -> Result<Self, ApiError> {
        if !(1..=1024).contains(&capacity)
            || !(Duration::from_millis(1)..=Duration::from_secs(120)).contains(&timeout)
        {
            return Err(ApiError::invalid());
        }
        self.capacity = capacity;
        self.timeout = timeout;
        Ok(self)
    }

    /// Enables structured CloudEvents requests through an explicit mapper.
    /// The receiver still authenticates the caller, checks the allowed
    /// operation and reply contract, and returns a native response envelope.
    #[cfg(feature = "transport-cloudevents")]
    #[must_use]
    pub fn with_cloud_events(mut self, mapper: Mapper) -> Self {
        self.cloud_events = Some(mapper);
        self
    }

    fn request_media(&self, headers: &HeaderMap) -> Result<&'static str, ApiError> {
        #[cfg(feature = "transport-cloudevents")]
        if self.cloud_events.is_some()
            && headers
                .get(header::CONTENT_TYPE)
                .is_some_and(|value| value == CLOUD_EVENT_CONTENT_TYPE)
        {
            require_media(headers, CLOUD_EVENT_CONTENT_TYPE)?;
            return Ok(CLOUD_EVENT_CONTENT_TYPE);
        }
        require_media(headers, INVOKE_CONTENT_TYPE)?;
        Ok(INVOKE_CONTENT_TYPE)
    }

    fn decode_request(
        &self,
        _media: &str,
        bytes: &[u8],
        limits: EnvelopeLimits,
    ) -> Result<Envelope, ApiError> {
        #[cfg(feature = "transport-cloudevents")]
        if _media == CLOUD_EVENT_CONTENT_TYPE {
            let mapper = self.cloud_events.as_ref().ok_or_else(ApiError::invalid)?;
            let event = mapper
                .decode_structured(CLOUD_EVENT_CONTENT_TYPE, bytes)
                .map_err(|_| ApiError::invalid())?;
            event
                .envelope
                .validate(limits)
                .map_err(|_| ApiError::invalid())?;
            return Ok(event.envelope);
        }
        Envelope::from_slice(bytes, limits).map_err(|_| ApiError::invalid())
    }

    /// Executes the existing `Authenticated<M>` runtime request handler inline.
    pub fn request<M>(
        &mut self,
        runtime: Runtime,
        authorize: impl Fn(&Principal) -> bool + Send + Sync + 'static,
    ) -> Result<&mut Self, ApiError>
    where
        M: WireMessage + raddle::Request,
        M::Reply: WireMessage,
    {
        if !runtime.has_request::<Authenticated<M>>() {
            return Err(ApiError::invalid());
        }
        self.register::<M, M::Reply>(authorize, move |principal, envelope| {
            let runtime = runtime.clone();
            Box::pin(async move {
                let request = envelope.decode::<M>().map_err(|_| ApiError::invalid())?;
                match runtime.invoke(Authenticated::new(principal, request)).await {
                    Ok(reply) => reply_envelope(envelope.id(), &reply),
                    Err(ExecutionError::Handler(_)) => handler_failure(envelope.id()),
                    Err(_) => Err(ApiError::unavailable()),
                }
            })
        })
    }

    /// Uses the existing host-owned scoped handler and its transaction, including
    /// staged cascades. A lost response does not imply rollback or allow an
    /// automatic repeat. Keep the original business identity for reconciliation.
    #[cfg(feature = "transport-messaging")]
    pub fn scoped<M, H>(
        &mut self,
        bus: raddle_messaging::MessageBus,
        registration: raddle_messaging::ScopedRegistration<M, H>,
        authorize: impl Fn(&Principal) -> bool + Send + Sync + 'static,
    ) -> Result<&mut Self, ApiError>
    where
        M: WireMessage,
        H: raddle_messaging::scoped::ScopedHandler<M>,
        H::Reply: WireMessage,
    {
        use raddle_messaging::scoped::Failure;
        let registration = Arc::new(registration);
        self.register::<M, H::Reply>(authorize, move |principal, envelope| {
            let bus = bus.clone();
            let registration = Arc::clone(&registration);
            Box::pin(async move {
                let id = envelope.id();
                let context = scoped_context::<M>(principal, envelope)?;
                match bus.invoke_scoped(&registration, context).await {
                    Ok(committed) => reply_envelope(id, &committed.reply),
                    Err(Failure::Handler(_)) => handler_failure(id),
                    Err(Failure::TimedOut) => Err(deadline_error()),
                    Err(_) => Err(ApiError::unavailable()),
                }
            })
        })
    }

    /// Registers one authorized reply contract for an ordered set of scoped groups.
    /// Only the unique group projecting `R` runs. Missing or ambiguous projections
    /// produce a correlated failure without invoking any group.
    #[cfg(feature = "transport-messaging")]
    pub fn scoped_reply<M, R, C>(
        &mut self,
        bus: raddle_messaging::MessageBus,
        plan: raddle_messaging::handler_routing::OrderedRegistration<M, C>,
        authorize: impl Fn(&Principal) -> bool + Send + Sync + 'static,
    ) -> Result<&mut Self, ApiError>
    where
        M: WireMessage,
        R: WireMessage,
        C: raddle_messaging::composition::Chain<M>,
    {
        use raddle_messaging::handler_routing::SelectionError;
        use raddle_messaging::scoped::Failure;

        let plan = Arc::new(plan);
        self.register::<M, R>(authorize, move |principal, envelope| {
            let bus = bus.clone();
            let plan = Arc::clone(&plan);
            Box::pin(async move {
                let id = envelope.id();
                let context = scoped_context::<M>(principal, envelope)?;
                match bus.invoke_for_scoped::<R, _, _>(&plan, context).await {
                    Ok(selected) => {
                        selected
                            .commit
                            .post_commit
                            .map_err(|_| ApiError::unavailable())?;
                        reply_envelope(id, &selected.reply)
                    }
                    Err(
                        SelectionError::Missing { .. }
                        | SelectionError::Ambiguous { .. }
                        | SelectionError::Execution {
                            cause: Failure::Handler(_),
                            ..
                        },
                    ) => handler_failure(id),
                    Err(SelectionError::Execution {
                        cause: Failure::TimedOut,
                        ..
                    }) => Err(deadline_error()),
                    Err(_) => Err(ApiError::unavailable()),
                }
            })
        })
    }

    fn register<M: WireMessage, R: WireMessage>(
        &mut self,
        authorize: impl Fn(&Principal) -> bool + Send + Sync + 'static,
        call: impl Fn(Principal, Envelope) -> BoxFuture<'static, Result<Envelope, ApiError>>
        + Send
        + Sync
        + 'static,
    ) -> Result<&mut Self, ApiError> {
        let key = (M::NAME, M::VERSION);
        if !valid_name(M::NAME)
            || !valid_name(R::NAME)
            || M::NAME == HandlerFailure::NAME
            || R::NAME == HandlerFailure::NAME
            || M::VERSION == 0
            || R::VERSION == 0
            || self.operations.len() >= 256
            || self.operations.contains_key(&key)
        {
            return Err(ApiError::invalid());
        }
        self.operations.insert(
            key,
            Operation {
                authorize: Box::new(authorize),
                reply: R::NAME,
                call: Box::new(call),
            },
        );
        Ok(self)
    }

    /// Produces the single native invoke route. Merge it into the app router.
    pub fn build(self) -> Result<Router, ApiError> {
        if self.operations.is_empty() {
            return Err(ApiError::invalid());
        }
        let slots = Semaphore::new(self.capacity);
        Ok(Router::new()
            .route(INVOKE_PATH, post(invoke))
            .with_state(Arc::new((self, slots))))
    }
}

#[cfg(feature = "transport-messaging")]
fn scoped_context<M: WireMessage>(
    principal: Principal,
    envelope: Envelope,
) -> Result<raddle_messaging::MessageContext, ApiError> {
    use raddle_messaging::{MessageContext, TrustedOrigin};

    envelope.decode::<M>().map_err(|_| ApiError::invalid())?;
    let origin = TrustedOrigin::authenticated(principal.tenant(), principal.subject(), None)
        .map_err(|_| ApiError::invalid())?;
    Ok(MessageContext::new(origin, envelope, chrono::Utc::now()))
}

async fn invoke(
    State(state): State<Arc<(InvokeIngress, Semaphore)>>,
    request: Request,
) -> Result<Response, ApiError> {
    let deadline = Instant::now() + state.0.timeout;
    let principal = authenticate(state.0.auth.as_ref(), request.headers())?;
    let media = state.0.request_media(request.headers())?;
    let mut contracts = request.headers().get_all(REPLY_CONTRACT).iter();
    let reply = contracts
        .next()
        .and_then(|value| value.to_str().ok())
        .filter(|value| valid_name(value))
        .ok_or_else(ApiError::invalid)?
        .to_owned();
    if contracts.next().is_some() {
        return Err(ApiError::invalid());
    }
    let _permit = state.1.try_acquire().map_err(|_| ApiError::unavailable())?;
    timeout_at(deadline, async {
        let limits = EnvelopeLimits::default();
        let body = read_body(request.into_body(), limits.max_bytes).await?;
        let envelope = state.0.decode_request(media, &body, limits)?;
        native_envelope(&envelope).map_err(|_| ApiError::invalid())?;
        let operation = state
            .0
            .operations
            .iter()
            .find_map(|(&(name, version), op)| {
                (name == envelope.contract() && version == envelope.version()).then_some(op)
            })
            .ok_or_else(ApiError::invalid)?;
        if !(operation.authorize)(&principal) {
            return Err(ApiError::forbidden());
        }
        if reply != operation.reply {
            return Err(ApiError::invalid());
        }
        if Instant::now() >= deadline {
            return Err(deadline_error());
        }
        let response = (operation.call)(principal, envelope).await?;
        let status = if response.contract() == HandlerFailure::NAME {
            StatusCode::INTERNAL_SERVER_ERROR
        } else {
            StatusCode::OK
        };
        let bytes = encode_inline(&response).ok_or_else(ApiError::unavailable)?;
        if Instant::now() >= deadline {
            return Err(deadline_error());
        }
        Ok((
            status,
            [
                (header::CONTENT_TYPE, INVOKE_CONTENT_TYPE),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response())
    })
    .await
    .map_err(|_| deadline_error())?
}

fn deadline_error() -> ApiError {
    ApiError::new(
        StatusCode::GATEWAY_TIMEOUT,
        ErrorCode::Unavailable,
        "inline invocation deadline exceeded",
    )
}

fn reply_envelope<R: WireMessage>(id: Uuid, reply: &R) -> Result<Envelope, ApiError> {
    Envelope::encode(reply)
        .and_then(|envelope| envelope.correlated(id, id))
        .map_err(|_| ApiError::unavailable())
}

fn handler_failure(id: Uuid) -> Result<Envelope, ApiError> {
    reply_envelope(id, &HandlerFailure { request_id: id })
}

fn encode_inline(envelope: &Envelope) -> Option<Vec<u8>> {
    let limits = EnvelopeLimits::default();
    native_envelope(envelope).ok()?;
    envelope.validate(limits).ok()?;
    let bytes = envelope.to_vec().ok()?;
    (bytes.len() <= limits.max_bytes).then_some(bytes)
}
