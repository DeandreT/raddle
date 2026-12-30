use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{FromRequestParts, Path};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use futures_util::future::BoxFuture;
use raddle::{Request, RuntimeBuilder};
#[cfg(feature = "mysql-replay")]
use raddle_mysql::responses::{MySqlConnection, ResponseRetention};
use raddle_postgres::http_responses::{
    self, ClaimResult, ResponseClaim, ResponseKey, StoredResponse,
};
use raddle_postgres::{Scope, Store};
use schemars::JsonSchema;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tracing::{Instrument, Span, field};
use uuid::Uuid;

#[cfg(feature = "mysql-replay")]
use super::MySqlReplayPolicy;
#[cfg(feature = "mysql-replay")]
use super::mysql_replay::{MySqlWork, RegisteredMySqlReplay};
use super::{
    CsrfPolicy, EndpointContract, EndpointResponse, HttpForwarding, MissingEntity, MissingResponse,
    Problem, RequestInput, ResourceWriter, ResponseCache, Validation, response::Rendered,
};
use crate::{Permission, Principal};

use super::AuthenticationFailure;
use super::authentication::Verify;

#[path = "late_replay.rs"]
mod late_replay;

/// Explicit native endpoint with typed input, resource and domain error.
/// All runtime hooks, including binding and resource authorization, execute while
/// holding the *same* application's core admission permit. Do not recursively
/// invoke that runtime from a hook when its last permit may be held.
pub trait Endpoint: Send + Sync + 'static {
    /// Mixed-source application input, built explicitly by `bind`.
    type Input: Send + Sync + 'static;
    /// Primary JSON representation, also used for generated schemas.
    type Resource: Serialize + JsonSchema + Send + 'static;
    /// Typed domain failure, mapped safely by `map_error`.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Middleware may consume fields from the shared multipart cursor before binding.
    fn before_bind(
        &self,
        _input: &mut RequestInput,
    ) -> impl Future<Output = Result<(), Problem>> + Send {
        async { Ok(()) }
    }
    /// Constructs an immutable mixed-source request using the declared body reader.
    fn bind(
        &self,
        input: &mut RequestInput,
    ) -> impl Future<Output = Result<Self::Input, Problem>> + Send;
    /// Replaces or enriches the bound input before resource authorization and
    /// validation. The replacement is passed to both checks and to the handler.
    /// Returning a problem short-circuits the endpoint. The principal and
    /// replay fingerprint remain those of the original authenticated request.
    fn transform_input(
        &self,
        _context: &mut EndpointContext,
        _parameters: &super::Parameters,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Input, Problem>> + Send {
        async move { Ok(input) }
    }
    /// Loads/checks resource permissions on *every* request, before cache lookup.
    /// The default still requires the authenticated Invoke permission globally.
    fn authorize(
        &self,
        _context: &mut EndpointContext,
        _input: &Self::Input,
    ) -> impl Future<Output = Result<(), Problem>> + Send {
        async { Ok(()) }
    }
    /// Explicit NoProblems sentinel continues; Reject stops before work/effects.
    fn validate(
        &self,
        _context: &mut EndpointContext,
        _input: &Self::Input,
    ) -> impl Future<Output = Validation> + Send {
        async { Validation::NoProblems }
    }
    /// Extract a logical key from the authorized DTO for `DeduplicationKey::Input`.
    /// An absent optional member returns `Ok(None)`; no implicit fallback.
    fn deduplication_key(&self, _input: &Self::Input) -> Result<Option<String>, Problem> {
        Err(Problem::internal().detail("Missing input key extractor"))
    }
    /// Executes application behavior. PostgreSQL replay and duplicate refusal
    /// enroll business writes through `context.scope()`; SQLite claims do not.
    /// For MariaDB replay, use `context.mysql_connection()` instead.
    fn handle(
        &self,
        context: &mut EndpointContext,
        input: Self::Input,
    ) -> impl Future<Output = Result<EndpointOutput<Self::Resource>, Self::Error>> + Send;
    /// Postprocesses the primary response before effects and transaction commit.
    fn after(
        &self,
        _context: &mut EndpointContext,
        _output: &mut EndpointOutput<Self::Resource>,
    ) -> impl Future<Output = Result<(), Problem>> + Send {
        async { Ok(()) }
    }
    /// Runs after admitted processing succeeds or fails. Authentication/rate/CSRF
    /// denials do not enter the endpoint lifecycle. Cancellation drops owned resources;
    /// Rust does not promise an async finally callback when its future is dropped.
    fn finally(
        &self,
        _context: &mut EndpointContext,
        _status: StatusCode,
    ) -> impl Future<Output = ()> + Send {
        async {}
    }
    /// Typed/filtered error mapping; unhandled errors are redacted 500s.
    /// Match native enum variants here to keep mixed aggregate failures distinct.
    fn map_error(&self, _error: Self::Error) -> Problem {
        Problem::internal()
    }
    /// Ordered custom resource writers. First matching media substring wins.
    /// Evaluated once during preparation; metadata and requests share that frozen list.
    fn writers(&self) -> Vec<ResourceWriter<Self::Resource>> {
        Vec::new()
    }
    /// OpenAPI schema for a configured writer's wire representation.
    /// Writers without a schema retain the default string representation.
    /// Evaluated when routes are mounted, never while writing a response.
    fn writer_schema(&self, _media_type: &str) -> Option<serde_json::Value> {
        None
    }
    /// Default for a missing resource returned by this endpoint. An explicit
    /// route policy wins; if both inherit, the application default applies.
    /// This policy does not govern entity loading or binding errors.
    fn missing_response_default(&self) -> MissingResponse {
        MissingResponse::Inherit
    }
    /// Cache headers for this endpoint type when its route supplies no policy.
    /// Evaluated at preparation so execution and OpenAPI share the decision.
    fn response_cache(&self) -> Option<ResponseCache> {
        None
    }
    /// Runs only after a confirmed enrolled business commit. An error here cannot
    /// roll back committed work or release its response claim or refusal key.
    /// In separate claim mode this precedes recording; in same-transaction mode it follows
    /// atomic response recording. SQLite replay does not enroll a business
    /// scope or run this hook. Do not use this hook for transactional writes.
    fn after_commit(
        &self,
        _context: &mut EndpointContext,
    ) -> impl Future<Output = Result<(), Problem>> + Send {
        async { Ok(()) }
    }
    /// JSON/form request schema, separate from route/header/query inputs.
    /// Override for the exact body DTO; Serde controls converters and aliases.
    fn body_schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }
    /// Declared messaging provenance, frozen when the endpoint is prepared.
    /// Dynamic messages are omitted unless explicitly declared here.
    fn forwarding(&self) -> Vec<HttpForwarding> {
        Vec::new()
    }
}

/// One inline effect, executed after the primary result but before commit.
/// It receives the same transaction/context. External effects are not rollbackable.
pub type EndpointEffect =
    Box<dyn for<'a> FnOnce(&'a mut EndpointContext) -> BoxFuture<'a, Result<(), Problem>> + Send>;

/// Separates the primary HTTP response from secondary effects.
pub struct EndpointOutput<R> {
    /// First/primary return value.
    pub response: EndpointResponse<R>,
    /// Secondary returns. Never serialized as tuple elements.
    pub effects: Vec<EndpointEffect>,
}
impl<R> From<EndpointResponse<R>> for EndpointOutput<R> {
    fn from(response: EndpointResponse<R>) -> Self {
        Self {
            response,
            effects: Vec::new(),
        }
    }
}
impl<R> From<(EndpointResponse<R>, Vec<EndpointEffect>)> for EndpointOutput<R> {
    fn from((response, effects): (EndpointResponse<R>, Vec<EndpointEffect>)) -> Self {
        Self { response, effects }
    }
}

/// Per-call context. Trusted identity is separate from untrusted binding values.
pub struct EndpointContext {
    principal: Option<Principal>,
    tenant: Option<String>,
    /// Validated selected native API version, separate from raw caller headers.
    pub api_version: Option<String>,
    /// Original URI including raw query.
    pub uri: Uri,
    /// Original headers; these do not themselves grant permissions.
    pub headers: HeaderMap,
    /// Headers added by endpoint middleware to the first live response. Response
    /// replay intentionally does not restore these; version/cache policy headers
    /// are recomputed separately for every response.
    pub response_headers: HeaderMap,
    request_span: Span,
    scope: Option<Scope<'static>>,
    #[cfg(feature = "mysql-replay")]
    pub(super) mysql_response: Option<MySqlWork>,
    #[cfg(feature = "mysql-replay")]
    mysql_replay: Option<Arc<RegisteredMySqlReplay>>,
    // Context ownership keeps concurrency admission through Finally and header
    // postprocessing, not only through the handler/cache phase.
    _rate: Option<super::rate::RateGuard>,
    lifecycle_started: bool,
}
impl EndpointContext {
    /// Identity already verified by the application-supplied authenticator.
    pub fn principal(&self) -> Option<&Principal> {
        self.principal.as_ref()
    }
    /// Records an application-selected correlation ID on the native request span.
    /// The application remains responsible for validating the value and choosing
    /// where to persist or forward it; this does not grant authority or alter routing.
    pub fn record_trace_correlation(&self, correlation: Uuid) {
        self.request_span
            .record("correlation_id", field::display(correlation));
    }
    /// Effective authorized tenant for application storage and outgoing work.
    /// The authenticated principal remains unchanged and can have a different
    /// home tenant. Non-tenanted calls always return `None`.
    pub fn tenant(&self) -> Option<&str> {
        self.tenant.as_deref()
    }
    /// The exact enrolled replay/business transaction, never a hidden second scope.
    pub fn scope(&mut self) -> Result<&mut Scope<'static>, Problem> {
        self.scope
            .as_mut()
            .ok_or_else(|| Problem::internal().detail("Endpoint has no enrolled transaction"))
    }

    /// The enrolled InnoDB transaction for a MySQL replay endpoint. Use
    /// ordinary transactional SQL only; do not commit or set session state.
    #[cfg(feature = "mysql-replay")]
    pub fn mysql_connection(&mut self) -> Result<&mut MySqlConnection, Problem> {
        self.mysql_response
            .as_mut()
            .map(MySqlWork::connection)
            .ok_or_else(|| Problem::internal().detail("Endpoint has no enrolled MySQL transaction"))
    }
}

/// Selected nonzero replay identity dimensions. Values come from authorized
/// tenancy, the verified principal and the stable endpoint name.
#[derive(Clone, Copy, Debug)]
pub struct ReplayScope {
    /// Include the effective authorized tenant.
    pub tenant: bool,
    /// Include verified subject.
    pub user: bool,
    /// Include stable registration name.
    pub endpoint: bool,
}

/// The crash boundary is an explicit API choice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReplayMode {
    /// Claim commits first; business commit precedes separate response recording.
    /// Crashes can leave an unanswered 409 until explicit expiry cleanup.
    SeparateClaim,
    /// Claim, business writes and response commit on the *same* supplied scope.
    /// A crash before commit rolls back all; concurrent duplicates return 409.
    SameTransaction,
    /// Required-key JSON only. Concurrent handlers may both run. Use only
    /// scope-bound writes and staged outbox intents, never external I/O.
    /// A JSON serialization error commits the work with an unanswered claim.
    LateTransaction,
}

/// Persisted response replay, not the legacy durable acceptance API.
#[derive(Clone)]
pub struct ReplayPolicy {
    /// Explicit PostgreSQL store used for claim and business scope.
    pub store: Store,
    /// Selected scope flags; all-false is rejected at startup.
    pub scope: ReplayScope,
    /// Claim transaction ownership.
    pub mode: ReplayMode,
    /// Whether a missing Idempotency-Key is a 400 (default recommended true).
    pub required: bool,
    /// Retention; rows remain honored until explicit store cleanup.
    pub ttl: Duration,
}
impl std::fmt::Debug for ReplayPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplayPolicy")
            .field("scope", &self.scope)
            .field("mode", &self.mode)
            .field("required", &self.required)
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}
impl ReplayPolicy {
    pub(crate) fn validate(&self) -> Result<(), Problem> {
        if (!self.scope.tenant && !self.scope.user && !self.scope.endpoint)
            || self.ttl.is_zero()
            || self.ttl > Duration::from_secs(86400 * 30)
        {
            return Err(Problem::invalid("response replay policy"));
        }
        Ok(())
    }
}

/// A prepared endpoint. Preparation registers its entire pipeline before runtime
/// freeze; mounting only installs routes over that same runtime.
pub struct EndpointRegistration<E: Endpoint> {
    pub(super) json_patch: bool,
    pub(crate) endpoint: Arc<E>,
    pub(crate) contract: Arc<EndpointContract>,
    pub(crate) writers: Arc<Vec<ResourceWriter<E::Resource>>>,
    #[cfg(feature = "mysql-replay")]
    pub(super) mysql_replay: Option<RegisteredMySqlReplay>,
    pub(crate) forwarding: Arc<[HttpForwarding]>,
    pub(crate) required_entity: Option<Arc<RequiredEntity<E::Input>>>,
}

type EntityLookup<I> = dyn for<'a> Fn(&'a mut EndpointContext, &'a mut I) -> BoxFuture<'a, Result<bool, Problem>>
    + Send
    + Sync;

pub(crate) struct RequiredEntity<I> {
    pub on_missing: MissingEntity,
    lookup: Box<EntityLookup<I>>,
}

impl<E: Endpoint> EndpointRegistration<E> {
    /// Validates before registration. One endpoint type owns one runtime pipeline;
    /// use distinct newtypes for independent definitions of the same business code.
    pub fn prepare(
        runtime: &mut RuntimeBuilder,
        contract: EndpointContract,
        endpoint: E,
    ) -> Result<Self, Problem> {
        Self::prepare_inner(
            runtime,
            contract,
            endpoint,
            #[cfg(feature = "mysql-replay")]
            None,
        )
    }

    /// Prepares an authenticated endpoint with required MySQL response replay.
    /// Migrate the supplied store first, and leave PostgreSQL `contract.replay` unset.
    #[cfg(feature = "mysql-replay")]
    pub fn prepare_with_mysql_replay(
        runtime: &mut RuntimeBuilder,
        contract: EndpointContract,
        endpoint: E,
        policy: MySqlReplayPolicy,
    ) -> Result<Self, Problem> {
        policy.validate(&contract)?;
        Self::prepare_inner(
            runtime,
            contract,
            endpoint,
            Some(RegisteredMySqlReplay {
                policy,
                retention: None,
            }),
        )
    }

    /// Commits a visible claim before business work. Matching unfinished calls
    /// return 409. Expiry permits execution again, including after a lost answer.
    /// Do not switch modes on an existing operation with retained keys.
    #[cfg(feature = "mysql-replay")]
    pub fn prepare_with_mysql_claims(
        runtime: &mut RuntimeBuilder,
        contract: EndpointContract,
        endpoint: E,
        policy: MySqlReplayPolicy,
        retention: ResponseRetention,
    ) -> Result<Self, Problem> {
        policy.validate(&contract)?;
        Self::prepare_inner(
            runtime,
            contract,
            endpoint,
            Some(RegisteredMySqlReplay {
                policy,
                retention: Some(retention),
            }),
        )
    }

    pub(super) fn replay_required(&self) -> Option<bool> {
        #[cfg(feature = "mysql-replay")]
        if self.mysql_replay.is_some() {
            return Some(true);
        }
        self.contract.replay_required()
    }

    fn prepare_inner(
        runtime: &mut RuntimeBuilder,
        mut contract: EndpointContract,
        endpoint: E,
        #[cfg(feature = "mysql-replay")] mysql_replay: Option<RegisteredMySqlReplay>,
    ) -> Result<Self, Problem> {
        let replay_enabled = contract.replay_required().is_some();
        #[cfg(feature = "mysql-replay")]
        let replay_enabled = replay_enabled || mysql_replay.is_some();
        if contract.missing == MissingResponse::Inherit {
            contract.missing = endpoint.missing_response_default();
        }
        if contract.response_cache.is_none() {
            contract.response_cache = endpoint.response_cache();
        }
        contract.validate(replay_enabled)?;
        let forwarding = endpoint.forwarding();
        let has_postgres_scope = contract.replay.is_some() || contract.deduplication.is_some();
        for declaration in &forwarding {
            declaration.validate(has_postgres_scope)?;
        }
        let writers = endpoint.writers();
        if let Some(policy) = &contract.replay
            && policy.mode == ReplayMode::LateTransaction
            && (!policy.required
                || contract.responses != [super::ResponseKind::Json]
                || !writers.is_empty()
                || !forwarding.is_empty()
                || contract.response_cache.is_some())
        {
            return Err(Problem::invalid(
                "late replay requires a mandatory key and transactional JSON only",
            ));
        }
        if !writers.is_empty() && !contract.responses.contains(&super::ResponseKind::Json) {
            return Err(Problem::invalid(
                "resource writers require a JSON resource alternative",
            ));
        }
        if writers
            .iter()
            .any(|writer| HeaderValue::try_from(writer.media_type).is_err())
        {
            return Err(Problem::invalid("resource writer"));
        }
        if replay_enabled
            && (!writers.is_empty()
                || contract.responses.iter().all(|kind| {
                    matches!(
                        kind,
                        super::ResponseKind::Text | super::ResponseKind::Started
                    )
                }))
        {
            return Err(Problem::invalid("unsupported replay response"));
        }
        if let Some(replay) = &contract.replay
            && match contract.tenancy {
                super::Tenancy::Principal => false,
                super::Tenancy::Disabled => replay.scope.tenant,
                super::Tenancy::Required(_) | super::Tenancy::Optional(_) => !replay.scope.tenant,
            }
        {
            return Err(Problem::invalid("replay tenant scope"));
        }
        runtime
            .handle(|call: NativeCall<E>| async move { execute(call).await })
            .map_err(|_| Problem::invalid("duplicate endpoint type"))?;
        Ok(Self {
            json_patch: false,
            endpoint: Arc::new(endpoint),
            contract: Arc::new(contract),
            writers: Arc::new(writers),
            forwarding: forwarding.into(),
            required_entity: None,
            #[cfg(feature = "mysql-replay")]
            mysql_replay,
        })
    }

    /// Registers one required lookup after resource authorization and before
    /// validation, response replay, caching, or the handler. Return `false`
    /// for absence, `Err` for a lookup failure, or `true` after putting the
    /// loaded data in the bound input. The lookup runs on every request and
    /// owns its storage access; no business transaction has been opened yet.
    pub fn require_entity(
        mut self,
        on_missing: MissingEntity,
        lookup: impl for<'a> Fn(
            &'a mut EndpointContext,
            &'a mut E::Input,
        ) -> BoxFuture<'a, Result<bool, Problem>>
        + Send
        + Sync
        + 'static,
    ) -> Result<Self, Problem> {
        if self.required_entity.is_some()
            || (on_missing == MissingEntity::NoContent
                && !self.contract.method.supports_empty_missing())
        {
            return Err(Problem::invalid("required entity policy"));
        }
        self.required_entity = Some(Arc::new(RequiredEntity {
            on_missing,
            lookup: Box::new(lookup),
        }));
        Ok(self)
    }
}

pub(crate) struct NativeCall<E: Endpoint> {
    pub endpoint: Arc<E>,
    pub contract: Arc<EndpointContract>,
    pub request: axum::extract::Request,
    pub auth: Arc<Verify>,
    pub url_version: Option<String>,
    pub writers: Arc<Vec<ResourceWriter<E::Resource>>>,
    pub required_entity: Option<Arc<RequiredEntity<E::Input>>>,
    #[cfg(feature = "mysql-replay")]
    pub(super) mysql_replay: Option<Arc<RegisteredMySqlReplay>>,
}
impl<E: Endpoint> Request for NativeCall<E> {
    type Reply = Response;
    type Error = Problem;
}

async fn execute<E: Endpoint>(call: NativeCall<E>) -> Result<Response, Problem> {
    let NativeCall {
        endpoint,
        contract,
        request,
        auth,
        url_version,
        writers,
        required_entity,
        #[cfg(feature = "mysql-replay")]
        mysql_replay,
    } = call;
    let (mut parts, body) = request.into_parts();
    let captures = Path::<BTreeMap<String, String>>::from_request_parts(&mut parts, &())
        .await
        .map(|Path(path)| path)
        .map_err(|_| Problem::new(StatusCode::NOT_FOUND))?;
    let request = axum::extract::Request::from_parts(parts, body);
    let mut input = RequestInput::new(request, captures, &contract);
    let selected = contract
        .versioning
        .as_ref()
        .map(|config| config.select(&input, url_version.as_deref()))
        .transpose()?
        .flatten();
    let request_span = tracing::debug_span!(
        "native_http_request",
        endpoint = contract.name.as_str(),
        method = contract.method.as_str(),
        authenticated = field::Empty,
        correlation_id = field::Empty,
    );
    let mut context = EndpointContext {
        principal: None,
        tenant: None,
        api_version: selected.clone(),
        uri: input.uri.clone(),
        headers: input.parameters.headers().clone(),
        response_headers: HeaderMap::new(),
        request_span: request_span.clone(),
        scope: None,
        #[cfg(feature = "mysql-replay")]
        mysql_response: None,
        #[cfg(feature = "mysql-replay")]
        mysql_replay,
        _rate: None,
        lifecycle_started: false,
    };
    async {
        let result = execute_inner(
            endpoint.as_ref(),
            &contract,
            auth.as_ref(),
            &mut input,
            &mut context,
            writers.as_slice(),
            required_entity.as_deref(),
        )
        .await;
        let result = match result {
            Ok(response) if contract.conditional_json => crate::caching::revalidate_json(
                response,
                input
                    .parameters
                    .headers()
                    .get_all(axum::http::header::IF_NONE_MATCH)
                    .iter(),
            )
            .await
            .map_err(|()| Problem::new(StatusCode::INTERNAL_SERVER_ERROR)),
            result => result,
        };
        let mut response = match result {
            Ok(response) => response,
            Err(problem) => problem.into_response(),
        };
        if context.lifecycle_started {
            endpoint.finally(&mut context, response.status()).await;
        }
        if let Some(config) = &contract.versioning {
            config.apply(selected.as_deref(), &mut response)?;
        }
        if let Some(cache) = &contract.response_cache {
            cache.apply(&mut response)?;
        }
        Ok(response)
    }
    .instrument(request_span)
    .await
}

async fn execute_inner<E: Endpoint>(
    endpoint: &E,
    contract: &EndpointContract,
    auth: &Verify,
    input: &mut RequestInput,
    context: &mut EndpointContext,
    writers: &[ResourceWriter<E::Resource>],
    required_entity: Option<&RequiredEntity<E::Input>>,
) -> Result<Response, Problem> {
    context.principal = match auth(input.parameters.headers()).await {
        Ok(principal) => {
            if !contract.anonymous {
                principal
                    .require(Permission::Invoke)
                    .map_err(|_| Problem::new(StatusCode::FORBIDDEN))?;
            }
            Some(principal)
        }
        Err(AuthenticationFailure::InvalidCredentials) if contract.anonymous => None,
        Err(failure) => return Err(failure.problem()),
    };
    context
        .request_span
        .record("authenticated", context.principal.is_some());
    if let Some(policy) = &contract.rate {
        context._rate = Some(policy.admit(context.principal()).await?);
    }
    if let CsrfPolicy::Session(sessions) = &contract.csrf {
        sessions.check_csrf(input.parameters.headers(), context.principal())?;
    }
    context.tenant = contract
        .tenancy
        .select(super::TenantRequest {
            parameters: &input.parameters,
            uri: &input.uri,
            principal: context.principal(),
        })
        .await?;
    context.lifecycle_started = true;
    for parameter in &contract.parameters {
        if !parameter.required {
            continue;
        }
        let present = match parameter.source {
            super::ParameterSource::Query => input.parameters.query.contains_key(&parameter.name),
            super::ParameterSource::Header => input
                .parameters
                .headers()
                .contains_key(parameter.name.as_str()),
            super::ParameterSource::Form => {
                let form = input.form().await?;
                form.values.contains_key(&parameter.name)
                    || form.files(&parameter.name).next().is_some()
            }
            _ => true,
        };
        if !present {
            return Err(Problem::invalid(&parameter.name));
        }
    }
    // Capture exact bytes before application binding can normalize the request.
    let replay_enabled = contract.replay_required().is_some();
    #[cfg(feature = "mysql-replay")]
    let replay_enabled = replay_enabled || context.mysql_replay.is_some();
    let fingerprint = if replay_enabled {
        let method = contract.method.as_str().as_bytes();
        let uri = input.uri.clone();
        let raw = input.capture().await?;
        let mut hash = Sha256::new();
        for bytes in [
            method,
            uri.path().as_bytes(),
            uri.query().unwrap_or("").as_bytes(),
            raw.as_ref(),
        ] {
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
        }
        Some(<[u8; 32]>::from(hash.finalize()))
    } else {
        None
    };
    endpoint.before_bind(input).await?;
    let bound = endpoint.bind(input).await?;
    let mut bound = endpoint
        .transform_input(context, &input.parameters, bound)
        .await?;
    // This check cannot be bypassed by output-cache hits or response replay.
    endpoint.authorize(context, &bound).await?;
    if let Some(required) = required_entity
        && !(required.lookup)(context, &mut bound).await?
    {
        return Ok(required.on_missing.response());
    }
    if let Some(policy) = &contract.replay
        && policy.mode == ReplayMode::LateTransaction
    {
        return late_replay::execute(
            endpoint,
            contract,
            policy,
            context,
            bound,
            fingerprint.ok_or_else(Problem::internal)?,
        )
        .await;
    }
    if let Validation::Reject(problem) = endpoint.validate(context, &bound).await {
        return Err(problem);
    }
    if let Some(policy) = &contract.deduplication {
        let key = policy.key(endpoint, &bound, &input.parameters)?;
        let Some(scope) = policy
            .begin(contract, context, key)
            .await
            .map_err(store_error)?
        else {
            return Ok(policy.duplicate());
        };
        context.scope = Some(scope);
    }
    let cache_slot = contract
        .output_cache
        .as_ref()
        .and_then(|policy| {
            policy
                .key(
                    &format!(
                        "{}@{}",
                        contract.name,
                        context.api_version.as_deref().unwrap_or("neutral")
                    ),
                    input,
                    context.principal(),
                    context.tenant(),
                )
                .map(|key| (policy, key))
        })
        .map(|(policy, key)| policy.store.slot(key, policy))
        .transpose()?
        .flatten();
    let mut cached = match cache_slot.as_ref() {
        Some(slot) => Some(slot.value.lock().await),
        None => None,
    };
    if let (Some(slot), Some(cached)) = (&cache_slot, &cached)
        && slot.fresh()
        && let Some(cached) = cached.as_ref()
    {
        return Ok(cached.response());
    }
    #[cfg(feature = "mysql-replay")]
    if let Some(policy) = context.mysql_replay.take() {
        return policy
            .execute(
                endpoint,
                contract,
                bound,
                context,
                fingerprint.ok_or_else(Problem::internal)?,
            )
            .await;
    }
    let mut response =
        execute_work(endpoint, contract, bound, context, fingerprint, writers).await?;
    if let Some(policy) = &contract.response_cache {
        policy.apply(&mut response)?;
    }
    if let (Some(policy), Some(slot), Some(cached)) =
        (&contract.output_cache, cache_slot.as_ref(), cached.as_mut())
        && slot.valid()
    {
        let (response, stored) = policy.store.capture(response).await?;
        **cached = stored;
        slot.filled(policy.ttl)?;
        return Ok(response);
    }
    Ok(response)
}

struct ReplayState {
    policy: ReplayPolicy,
    claim: ResponseClaim,
    committed: bool,
}
enum ReplayStart {
    Run(Option<ReplayState>),
    Return(Response),
}

fn replay_key(
    contract: &EndpointContract,
    context: &EndpointContext,
    policy: &ReplayPolicy,
) -> Result<Option<ResponseKey>, Problem> {
    let mut keys = context.headers.get_all("idempotency-key").iter();
    let Some(key) = keys.next() else {
        return if policy.required {
            Err(Problem::invalid("Idempotency-Key"))
        } else {
            Ok(None)
        };
    };
    if keys.next().is_some() {
        return Err(Problem::invalid("Idempotency-Key"));
    }
    let key = key
        .to_str()
        .map_err(|_| Problem::invalid("Idempotency-Key"))?;
    let tenant = if policy.scope.tenant {
        if context.principal().is_none() {
            return Err(Problem::new(StatusCode::UNAUTHORIZED));
        }
        Some(context.tenant().ok_or_else(super::tenant::missing)?)
    } else {
        None
    };
    let user = if policy.scope.user {
        Some(
            context
                .principal()
                .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?
                .subject(),
        )
    } else {
        None
    };
    let endpoint_identity = match context.api_version.as_deref() {
        Some(version) => format!(
            "{:x}",
            Sha256::digest(format!("{}\0{version}", contract.name).as_bytes())
        ),
        None => contract.name.clone(),
    };
    let key = ResponseKey::new(
        tenant,
        user,
        policy.scope.endpoint.then_some(endpoint_identity.as_str()),
        key,
    )
    .map_err(|_| Problem::invalid("Idempotency-Key"))?;
    Ok(Some(key))
}

async fn start_replay(
    contract: &EndpointContract,
    context: &mut EndpointContext,
    fingerprint: Option<[u8; 32]>,
) -> Result<ReplayStart, Problem> {
    let Some(policy) = &contract.replay else {
        return Ok(ReplayStart::Run(None));
    };
    let Some(key) = replay_key(contract, context, policy)? else {
        context.scope = Some(policy.store.begin().await.map_err(store_error)?);
        return Ok(ReplayStart::Run(None));
    };
    let mut scope = policy.store.begin().await.map_err(store_error)?;
    let expires =
        Utc::now() + chrono::Duration::from_std(policy.ttl).map_err(|_| Problem::internal())?;
    let duplicate = match http_responses::claim(
        &mut scope,
        &key,
        &fingerprint.ok_or_else(Problem::internal)?,
        expires,
    )
    .await
    .map_err(store_error)?
    {
        ClaimResult::InFlight => Err(Problem::new(StatusCode::CONFLICT)),
        ClaimResult::Mismatch => Err(Problem::new(StatusCode::UNPROCESSABLE_ENTITY)),
        ClaimResult::Replay(response) => replayed(response).map(ReplayStart::Return),
        ClaimResult::Claimed(claim) => {
            if policy.mode == ReplayMode::SeparateClaim {
                scope.commit(Utc::now()).await.map_err(store_error)?;
                scope = begin_claimed_work(&policy.store, &claim, policy.store.begin()).await?;
            }
            context.scope = Some(scope);
            return Ok(ReplayStart::Run(Some(ReplayState {
                policy: policy.clone(),
                claim,
                committed: false,
            })));
        }
        _ => Err(Problem::internal()),
    };
    // Drop only queues rollback. Release the transaction advisory lock before
    // a sequential request on another connection can observe a false conflict.
    scope.rollback().await.map_err(store_error)?;
    duplicate
}

// Only this boundary knows a committed claim has not reached business work.
// Supplying the opening future keeps acquisition failure directly testable.
async fn begin_claimed_work(
    store: &Store,
    claim: &ResponseClaim,
    opening: impl std::future::Future<Output = Result<Scope<'static>, raddle_postgres::Error>>,
) -> Result<Scope<'static>, Problem> {
    match opening.await {
        Ok(scope) => Ok(scope),
        Err(error) => {
            store
                .release_http_response(claim)
                .await
                .map_err(store_error)?;
            Err(store_error(error))
        }
    }
}

#[cfg(feature = "sqlite-replay")]
use super::sqlite_replay::Start;

async fn execute_work<E: Endpoint>(
    endpoint: &E,
    contract: &EndpointContract,
    bound: E::Input,
    context: &mut EndpointContext,
    fingerprint: Option<[u8; 32]>,
    writers: &[ResourceWriter<E::Resource>],
) -> Result<Response, Problem> {
    #[cfg(feature = "sqlite-replay")]
    let sqlite = if let Some(policy) = &contract.sqlite_replay {
        match policy
            .start(
                contract,
                context,
                fingerprint.ok_or_else(Problem::internal)?,
            )
            .await?
        {
            Start::Replay(response) => return replayed(response),
            Start::Claimed(claim) => Some(claim),
        }
    } else {
        None
    };
    let mut replay = match start_replay(contract, context, fingerprint).await? {
        ReplayStart::Return(response) => return Ok(response),
        ReplayStart::Run(replay) => replay,
    };
    let result = async {
        let output = match endpoint.handle(context, bound).await {
            Ok(output) => output,
            Err(error) => {
                #[cfg(feature = "sqlite-replay")]
                if let Some(claim) = sqlite {
                    claim.release().await?;
                }
                return Err(endpoint.map_error(error));
            }
        };
        let rendered = render_output(endpoint, contract, output, context, writers).await?;
        #[cfg(feature = "sqlite-replay")]
        if let Some(claim) = sqlite {
            if rendered.response.status().as_u16() >= 400 {
                claim.release().await?;
                return Ok(rendered.response);
            }
            if !rendered.replayable {
                return Ok(rendered.response);
            }
            let (response, stored) = capture_response(rendered.response).await?;
            claim.record(stored).await?;
            return Ok(response);
        }
        let Some(replay) = replay.as_mut() else {
            if let Some(scope) = context.scope.take() {
                if rendered.response.status().as_u16() < 400 {
                    scope.commit(Utc::now()).await.map_err(store_error)?;
                    endpoint.after_commit(context).await?;
                } else if contract.deduplication.is_some() {
                    scope.rollback().await.map_err(store_error)?;
                }
            }
            return Ok(rendered.response);
        };
        if rendered.response.status().is_client_error()
            || rendered.response.status().is_server_error()
        {
            // A rejected response is a precommit refusal, never a committed write.
            context.scope.take();
            if replay.policy.mode == ReplayMode::SeparateClaim {
                replay
                    .policy
                    .store
                    .release_http_response(&replay.claim)
                    .await
                    .map_err(store_error)?;
            }
            return Ok(rendered.response);
        }
        let (response, stored) = if rendered.replayable {
            let (response, stored) = capture_response(rendered.response).await?;
            (response, Some(stored))
        } else {
            (rendered.response, None)
        };
        let mut scope = context.scope.take().ok_or_else(Problem::internal)?;
        if replay.policy.mode == ReplayMode::SameTransaction
            && let Some(stored) = &stored
        {
            http_responses::complete(&mut scope, &replay.claim, stored)
                .await
                .map_err(store_error)?;
        }
        // Once commit is attempted its outcome can be uncertain (connection loss).
        // Never compensate that claim: retain 409 rather than repeat committed work.
        replay.committed = true;
        if let Err(error) = scope.commit(Utc::now()).await {
            // Scope reports this only after its rollback was confirmed. Unlike
            // connection loss during COMMIT, it is safe to release a separate key.
            if matches!(
                error,
                raddle_postgres::Error::RollbackOnly | raddle_postgres::Error::StaleClaim
            ) {
                replay.committed = false;
            }
            return Err(store_error(error));
        }
        endpoint.after_commit(context).await?;
        if replay.policy.mode == ReplayMode::SeparateClaim
            && let Some(stored) = &stored
        {
            let mut record = replay.policy.store.begin().await.map_err(store_error)?;
            http_responses::complete(&mut record, &replay.claim, stored)
                .await
                .map_err(store_error)?;
            record.commit(Utc::now()).await.map_err(store_error)?;
        }
        if stored.is_none() {
            tracing::warn!(
                endpoint = contract.name,
                "unsupported response retained as unanswered replay claim"
            );
        }
        Ok(response)
    }
    .await;
    if result.is_err() {
        if let Some(scope) = context.scope.take()
            && contract.deduplication.is_some()
        {
            scope.rollback().await.map_err(store_error)?;
        }
        if let Some(replay) = replay
            && !replay.committed
            && replay.policy.mode == ReplayMode::SeparateClaim
        {
            replay
                .policy
                .store
                .release_http_response(&replay.claim)
                .await
                .map_err(store_error)?;
        }
    }
    result
}

#[cfg(feature = "mysql-replay")]
pub(super) async fn run_handler<E: Endpoint>(
    endpoint: &E,
    contract: &EndpointContract,
    bound: E::Input,
    context: &mut EndpointContext,
    writers: &[ResourceWriter<E::Resource>],
) -> Result<Rendered, Problem> {
    let output = endpoint
        .handle(context, bound)
        .await
        .map_err(|error| endpoint.map_error(error))?;
    render_output(endpoint, contract, output, context, writers).await
}

async fn render_output<E: Endpoint>(
    endpoint: &E,
    contract: &EndpointContract,
    mut output: EndpointOutput<E::Resource>,
    context: &mut EndpointContext,
    writers: &[ResourceWriter<E::Resource>],
) -> Result<Rendered, Problem> {
    endpoint.after(context, &mut output).await?;
    if !contract.responses.contains(&output.response.kind()) {
        return Err(Problem::internal().detail("Undeclared endpoint response"));
    }
    for effect in output.effects {
        effect(context).await?;
    }
    let mut rendered = output.response.render(
        &context.headers,
        contract.missing,
        contract.negotiation,
        writers,
    )?;
    rendered
        .response
        .headers_mut()
        .extend(context.response_headers.clone());
    Ok(rendered)
}

pub(super) async fn capture_response(
    response: Response,
) -> Result<(Response, StoredResponse), Problem> {
    let (parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, 1_048_576)
        .await
        .map_err(|_| Problem::internal())?;
    let stored = StoredResponse {
        status: parts.status.as_u16(),
        body: bytes.to_vec(),
        location: parts
            .headers
            .get(header::LOCATION)
            .map(|value| value.to_str().map(str::to_owned))
            .transpose()
            .map_err(|_| Problem::internal())?,
    };
    stored.validate().map_err(store_error)?;
    Ok((Response::from_parts(parts, Body::from(bytes)), stored))
}

pub(super) fn replayed(stored: StoredResponse) -> Result<Response, Problem> {
    let json = !stored.body.is_empty();
    let mut response = Response::new(Body::from(stored.body));
    *response.status_mut() =
        StatusCode::from_u16(stored.status).map_err(|_| Problem::internal())?;
    if json {
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
    }
    if let Some(location) = stored.location {
        response.headers_mut().insert(
            header::LOCATION,
            HeaderValue::try_from(location).map_err(|_| Problem::internal())?,
        );
    }
    Ok(response)
}

fn store_error(_error: raddle_postgres::Error) -> Problem {
    Problem::new(StatusCode::SERVICE_UNAVAILABLE)
}

#[cfg(test)]
#[path = "replay_tests.rs"]
mod replay_tests;
