use std::collections::BTreeMap;
use std::convert::Infallible;
use std::error::Error;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures_util::stream::{self, Stream, TryStreamExt};
use prost::Message;
use raddle::{Request, Runtime, SubscriptionName};
use tokio::time::{Instant, timeout_at};
use tonic::body::Body;
use tonic::server::NamedService;
use tonic::{Code, Response, Status, Streaming};
use tower_service::Service;
use tracing::Instrument as _;

use crate::completion::Completion;
use crate::diagnostics::{Schema, schemas};
#[cfg(feature = "messaging")]
use crate::logical::{LogicalCall, LogicalPolicy};
use crate::server::{Ingress, ResponseFuture, authenticate, canonical, deadline_status, immediate};
use crate::telemetry::{Observation, TraceContext, grpc_code};
use crate::{
    Authenticated, Authenticator, ConfigurationError, ErrorPolicy, MAX_MESSAGE_BYTES, Principal,
    Rejection, RpcContext, RpcEndpoint, TenantSelection,
};

/// Pull-driven protobuf replies for a generated Tonic method.
pub type GrpcStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Protobuf-first bridges from generated Tonic service methods to ordinary
/// `RuntimeBuilder::handle` registrations. Obtain from [`crate::GrpcService::typed`].
#[derive(Clone)]
pub struct TypedGrpc {
    pub(crate) runtime: Runtime,
    auth: Arc<dyn Authenticator>,
    pub(crate) ingress: Ingress,
    pub(crate) errors: Arc<ErrorPolicy>,
}

impl TypedGrpc {
    pub(crate) fn new(
        runtime: Runtime,
        auth: Arc<dyn Authenticator>,
        ingress: Ingress,
        errors: ErrorPolicy,
    ) -> Self {
        Self {
            runtime,
            auth,
            ingress,
            errors: Arc::new(errors),
        }
    }

    /// Protects a generated Tonic service with an explicit allowlist of case-sensitive
    /// protobuf method names and permission aliases. Set the generated server's
    /// `max_decoding_message_size` and `max_encoding_message_size` to
    /// [`MAX_MESSAGE_BYTES`]; Tonic owns framing and pre-decode limits.
    pub fn service<S: NamedService>(
        &self,
        service: S,
        methods: &[(&str, &str)],
    ) -> Result<TypedService<S>, ConfigurationError> {
        self.configure_service(service, methods, None)
    }

    /// Configures a generated service and its local endpoint diagnostics from
    /// the same method allowlist. Supply the `FileDescriptorSet` emitted when
    /// generating this Tonic service, including its original package name.
    /// Methods outside the allowlist are neither routed nor reported.
    pub fn service_with_descriptors<S: NamedService>(
        &self,
        service: S,
        methods: &[(&str, &str)],
        descriptor_set: &[u8],
    ) -> Result<TypedService<S>, ConfigurationError> {
        self.configure_service(service, methods, Some(descriptor_set))
    }

    fn configure_service<S: NamedService>(
        &self,
        service: S,
        methods: &[(&str, &str)],
        descriptor_set: Option<&[u8]>,
    ) -> Result<TypedService<S>, ConfigurationError> {
        if methods.is_empty() || methods.len() > 256 {
            return Err(ConfigurationError::InvalidBudget);
        }
        if S::NAME == <crate::GrpcService as NamedService>::NAME
            || S::NAME.len() > 256
            || !S::NAME.split('.').all(identifier)
        {
            return Err(ConfigurationError::InvalidContract);
        }
        let schemas = descriptor_set
            .map(|data| schemas(S::NAME, data))
            .transpose()?;
        let mut routes = BTreeMap::new();
        for &(method, permission) in methods {
            if method.len() > 128 || !identifier(method) {
                return Err(ConfigurationError::InvalidContract);
            }
            if permission.len() > 128 || SubscriptionName::try_new(permission).is_err() {
                return Err(ConfigurationError::InvalidPrincipal);
            }
            let schema = schemas
                .as_ref()
                .map(|schemas| {
                    schemas
                        .get(method)
                        .ok_or(ConfigurationError::InvalidDescriptor)
                        .and_then(Schema::from_method)
                })
                .transpose()?;
            let route = format!("/{}/{method}", S::NAME);
            let configured = ConfiguredMethod {
                permission: permission.to_owned(),
                schema,
            };
            if routes.insert(route, configured).is_some() {
                return Err(ConfigurationError::InvalidContract);
            }
        }
        Ok(TypedService {
            inner: service,
            grpc: self.clone(),
            routes: Arc::new(routes),
            tenant_selection: None,
            #[cfg(feature = "messaging")]
            logical: Arc::new(BTreeMap::new()),
        })
    }

    /// Explicit pre-dispatch validation for a decoded unary or server-streaming
    /// input. Call this from the generated service shim before invoking the
    /// handler. The validator must be side-effect-free and its rejection must
    /// end the call. A rejection can include bounded public rich details.
    #[allow(clippy::result_large_err)]
    pub fn validate<M: Message>(
        &self,
        request: &tonic::Request<M>,
        check: impl FnOnce(&M, &Principal, &RpcContext) -> Result<(), Rejection>,
    ) -> Result<(), Status> {
        let (principal, context) = verified(request.extensions())?;
        check(request.get_ref(), principal, context).map_err(|rejection| {
            #[cfg(feature = "messaging")]
            if let Some(call) = request.extensions().get::<LogicalCall>() {
                call.refused_before_dispatch();
            }
            rejection.into_status()
        })
    }

    /// Invokes the `Authenticated<M>` handler for a unary protobuf request.
    pub async fn unary<M>(&self, request: tonic::Request<M>) -> Result<Response<M::Reply>, Status>
    where
        M: Message + Request,
        M::Reply: Message,
    {
        let request = authenticated(request)?;
        let principal = request.principal().clone();
        let context = request.context().clone();
        self.invoke_unary(request, &principal, &context)
            .await
            .map(Response::new)
    }

    pub(crate) async fn invoke_unary<M>(
        &self,
        request: Authenticated<M>,
        principal: &Principal,
        context: &RpcContext,
    ) -> Result<M::Reply, Status>
    where
        M: Message + Request,
        M::Reply: Message,
    {
        let reply = self
            .runtime
            .invoke(request)
            .await
            .map_err(|error| self.errors.execution(error, principal, context))?;
        bounded_message(reply)
    }

    /// Invokes the registered handler for one request and pulls its typed output
    /// as HTTP/2 allows. The first source failure ends this RPC.
    pub async fn server_streaming<M, S, T>(
        &self,
        request: tonic::Request<M>,
    ) -> Result<Response<GrpcStream<T>>, Status>
    where
        M: Message + Request<Reply = S>,
        S: Stream<Item = Result<T, M::Error>> + Send + 'static,
        T: Message + 'static,
    {
        let stream = self.start_output(authenticated(request)?).await?;
        Ok(Response::new(Box::pin(stream)))
    }

    /// Runs one registered `Authenticated<GrpcInput<T, R, E>>` aggregation handler.
    /// A successful reply requires the handler to consume the stream through EOF.
    pub async fn client_streaming<T, R, E>(
        &self,
        request: tonic::Request<Streaming<T>>,
    ) -> Result<Response<R>, Status>
    where
        T: Message + 'static,
        R: Message + 'static,
        E: Error + Send + Sync + 'static,
    {
        let (principal, context, source) = authenticated(request)?.into_parts();
        let end = Arc::new(Mutex::new(InputEnd::Open));
        let input = GrpcInput::<T, R, E> {
            source,
            end: Arc::clone(&end),
            reply: PhantomData,
        };
        let result = self
            .runtime
            .invoke(Authenticated::new(
                principal.clone(),
                context.clone(),
                input,
            ))
            .await;
        let end = end.lock().unwrap_or_else(|error| error.into_inner());
        if let InputEnd::Failed(status) = &*end {
            return Err(status.clone());
        }
        let reply = result.map_err(|error| self.errors.execution(error, &principal, &context))?;
        if !matches!(*end, InputEnd::Complete) {
            return Err(Status::failed_precondition(
                "request stream was not fully consumed",
            ));
        }
        Ok(Response::new(bounded_message(reply)?))
    }

    /// Reads one protobuf request, drains that handler's replies in order, then
    /// reads the next. The input half-close ends the call after the last reply.
    pub async fn bidirectional<M, S, T>(
        &self,
        request: tonic::Request<Streaming<M>>,
    ) -> Result<Response<GrpcStream<T>>, Status>
    where
        M: Message + Request<Reply = S>,
        S: Stream<Item = Result<T, M::Error>> + Send + 'static,
        T: Message + 'static,
    {
        let (principal, context, source) = authenticated(request)?.into_parts();
        let grpc = self.clone();
        let stream = stream::try_unfold(source, move |mut source| {
            let (grpc, principal, context) = (grpc.clone(), principal.clone(), context.clone());
            async move {
                let Some(message) = source.message().await.map_err(input_status)? else {
                    return Ok::<_, Status>(None);
                };
                let request = Authenticated::new(principal, context, message);
                let replies = grpc.start_output(request).await?;
                Ok(Some((replies, source)))
            }
        })
        .map_ok(Box::pin)
        .try_flatten();
        Ok(Response::new(Box::pin(stream)))
    }

    async fn start_output<M, S, T>(
        &self,
        request: Authenticated<M>,
    ) -> Result<impl Stream<Item = Result<T, Status>> + use<M, S, T>, Status>
    where
        M: Request<Reply = S>,
        S: Stream<Item = Result<T, M::Error>> + Send + 'static,
        T: Message + 'static,
    {
        let principal = request.principal().clone();
        let context = request.context().clone();
        let errors = Arc::clone(&self.errors);
        let source = self
            .runtime
            .invoke(request)
            .await
            .map_err(|error| errors.execution(error, &principal, &context))?;
        let output = tracing::info_span!("grpc.output");
        let mut source = Box::pin(
            source
                .map_err(move |error| errors.domain(&error, &principal, &context))
                .and_then(|item| std::future::ready(bounded_message(item))),
        );
        Ok(stream::poll_fn(move |cx| {
            output.in_scope(|| source.as_mut().poll_next(cx))
        }))
    }
}

/// An admitted, caller-polled input stream for an ordinary runtime request
/// handler. Inspect each item's result and poll to `None` before returning success.
pub struct GrpcInput<T, R, E> {
    source: Streaming<T>,
    end: Arc<Mutex<InputEnd>>,
    reply: PhantomData<fn() -> (R, E)>,
}

enum InputEnd {
    Open,
    Complete,
    Failed(Status),
}

impl<T, R, E> Stream for GrpcInput<T, R, E> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let shared = Arc::clone(&self.end);
        let mut end = shared.lock().unwrap_or_else(|error| error.into_inner());
        if !matches!(*end, InputEnd::Open) {
            return Poll::Ready(None);
        }
        match Pin::new(&mut self.source).poll_next(cx) {
            Poll::Ready(Some(Err(status))) => {
                let status = input_status(status);
                *end = InputEnd::Failed(status.clone());
                Poll::Ready(Some(Err(status)))
            }
            Poll::Ready(None) => {
                *end = InputEnd::Complete;
                Poll::Ready(None)
            }
            other => other,
        }
    }
}

impl<T, R, E> Request for GrpcInput<T, R, E>
where
    T: 'static,
    R: Send + 'static,
    E: Error + Send + Sync + 'static,
{
    type Reply = R;
    type Error = E;
}

/// Generated Tonic service with authenticated, bounded, whole-stream admission.
/// Add it to `tonic::transport::Server::add_service` like any generated server.
#[derive(Clone)]
pub struct TypedService<S> {
    inner: S,
    grpc: TypedGrpc,
    routes: Arc<BTreeMap<String, ConfiguredMethod>>,
    tenant_selection: Option<TenantSelection>,
    #[cfg(feature = "messaging")]
    logical: Arc<BTreeMap<String, LogicalPolicy>>,
}

struct ConfiguredMethod {
    permission: String,
    schema: Option<Schema>,
}

impl<S> TypedService<S> {
    /// Applies tenant selection to this service's mounted methods. Services
    /// without an explicit policy continue to use the verifier's default tenant.
    pub fn with_tenant_selection(mut self, selection: TenantSelection) -> Self {
        self.tenant_selection = Some(selection);
        self
    }

    /// Payload-free manifest of the exact routes and permissions mounted by
    /// this service. Method names retain their declared protobuf case.
    pub fn methods(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        self.routes
            .iter()
            .map(|(path, method)| (path.as_str(), method.permission.as_str()))
    }
}

impl<S: NamedService> TypedService<S> {
    /// Configured endpoints with protobuf schemas, sorted by canonical path.
    /// A service registered with [`TypedGrpc::service`] has path diagnostics
    /// in [`Self::methods`] but supplies no protobuf endpoint descriptors.
    pub fn endpoint_descriptors(&self) -> impl Iterator<Item = RpcEndpoint<'_>> {
        self.routes.iter().filter_map(|(path, method)| {
            let schema = method.schema.as_ref()?;
            let (_, method_name) = path.rsplit_once('/')?;
            Some(RpcEndpoint {
                service: S::NAME,
                method: method_name,
                path,
                request_type: &schema.request_type,
                response_type: &schema.response_type,
                shape: schema.shape,
                permission: Some(&method.permission),
            })
        })
    }
}

#[cfg(feature = "messaging")]
impl<S: NamedService> TypedService<S> {
    /// Requires a logical idempotency key in initial metadata for one registered
    /// protobuf method. The header name is case-insensitive; key values are not.
    /// The window is 1 ms–7 days, extended when needed to cover admitted work.
    /// A repeat returns `AlreadyExists` without replaying the original reply.
    /// Use with the ordinary typed runtime bridges. `scoped_unary` refuses
    /// keyed calls before submitting to the independently owned host queue.
    pub fn require_idempotency(
        &mut self,
        method: &str,
        header: &str,
        window: std::time::Duration,
        store: crate::LogicalRpcStore,
    ) -> Result<&mut Self, ConfigurationError> {
        if method.len() > 128 || !identifier(method) {
            return Err(ConfigurationError::InvalidContract);
        }
        let route = format!("/{}/{method}", S::NAME);
        if !self.routes.contains_key(&route) || self.logical.contains_key(&route) {
            return Err(ConfigurationError::InvalidContract);
        }
        let policy = LogicalPolicy::new(header, window, store)?;
        Arc::make_mut(&mut self.logical).insert(route, policy);
        Ok(self)
    }
}

impl<S: NamedService> NamedService for TypedService<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<http::Request<Body>> for TypedService<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = ResponseFuture;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let Some(configured) = self
            .routes
            .get(request.uri().path())
            .filter(|_| canonical(&request))
        else {
            return immediate(Status::unimplemented("unknown RPC route"));
        };
        #[cfg(feature = "messaging")]
        let logical = self.logical.get(request.uri().path()).cloned();
        let (mut request, mut call) = match self.grpc.ingress.begin(request, true) {
            Ok(admitted) => admitted,
            Err(status) => return immediate(status),
        };
        let trace = TraceContext::server(request.headers());
        call.context.trace = Some(trace);
        request.extensions_mut().insert(call.context.clone());
        let observation = Observation::start(request.uri().path(), &call.context, trace);
        let permission = configured.permission.clone();
        let auth = Arc::clone(&self.grpc.auth);
        let tenant_selection = self.tenant_selection.clone();
        // Preserve the ready instance across asynchronous credential validation.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let deadline = call.context.deadline();
        Box::pin(async move {
            let span = &observation.span;
            let work = async {
                let mut request = request.map(Body::new);
                let principal = authenticate(
                    auth.as_ref(),
                    request
                        .headers()
                        .get("authorization")
                        .and_then(|value| value.to_str().ok()),
                )
                .await?;
                let principal = match tenant_selection {
                    Some(selection) => selection.select(principal, request.headers())?,
                    None => principal,
                };
                if !principal.allows(&permission) {
                    return Err(Status::permission_denied("RPC permission required"));
                }
                span.record("tenant", principal.tenant());
                #[cfg(feature = "messaging")]
                let claim = if let Some(policy) = logical {
                    let claim = policy
                        .claim(
                            &principal,
                            &call.context,
                            request.uri().path(),
                            request.headers(),
                        )
                        .await?;
                    let evidence = LogicalCall::default();
                    request.extensions_mut().insert(evidence.clone());
                    Some((claim, evidence))
                } else {
                    None
                };
                request.headers_mut().remove("authorization");
                request.extensions_mut().insert(principal);
                let response = match inner.call(request).await {
                    Ok(response) => response,
                    Err(never) => match never {},
                };
                let response = match Status::from_header_map(response.headers())
                    .and_then(|status| codec_status(&status))
                {
                    Some(status) => status.into_http(),
                    None => response,
                };
                #[cfg(feature = "messaging")]
                if let Some((claim, evidence)) = claim
                    && evidence.can_release()
                    && Status::from_header_map(response.headers())
                        .is_some_and(|status| status.code() != Code::Ok)
                {
                    claim.release().await?;
                }
                Ok(response)
            };
            let response = timeout_at(deadline, work.instrument(span.clone())).await;

            if Instant::now() >= deadline {
                observation.finish(Code::DeadlineExceeded);
                return Ok(deadline_status().into_http());
            }
            let response = match response {
                Ok(Ok(response)) => response,
                Ok(Err(status)) => {
                    observation.finish(status.code());
                    return Ok(status.into_http());
                }
                Err(_) => {
                    observation.finish(Code::DeadlineExceeded);
                    return Ok(deadline_status().into_http());
                }
            };
            if let Some(code) = grpc_code(response.headers()) {
                call.cancellation.disarm();
                observation.finish(code);
                return Ok(response);
            }
            Ok(response.map(|body| Completion::wrap(body, call, observation)))
        })
    }
}

pub(crate) fn identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

#[allow(clippy::result_large_err)]
pub(crate) fn authenticated<T>(request: tonic::Request<T>) -> Result<Authenticated<T>, Status> {
    let (_, mut extensions, message) = request.into_parts();
    let principal = extensions
        .remove::<Principal>()
        .ok_or_else(|| Status::unauthenticated("missing verified RPC identity"))?;
    let context = extensions
        .remove::<RpcContext>()
        .ok_or_else(|| Status::internal("missing call context"))?;
    #[cfg(feature = "messaging")]
    if let Some(call) = extensions.get::<LogicalCall>() {
        // The bridge now owns dispatch, including deferred stream polling.
        // A subsequent status says nothing about the effects of this call.
        call.dispatching();
    }
    Ok(Authenticated::new(principal, context, message))
}

#[allow(clippy::result_large_err)]
fn verified(extensions: &http::Extensions) -> Result<(&Principal, &RpcContext), Status> {
    let principal = extensions
        .get::<Principal>()
        .ok_or_else(|| Status::unauthenticated("missing verified RPC identity"))?;
    let context = extensions
        .get::<RpcContext>()
        .ok_or_else(|| Status::internal("missing call context"))?;
    Ok((principal, context))
}

#[allow(clippy::result_large_err)]
pub(crate) fn bounded_message<T: Message>(message: T) -> Result<T, Status> {
    if message.encoded_len() > MAX_MESSAGE_BYTES {
        return Err(Status::resource_exhausted("response size limit exceeded"));
    }
    Ok(message)
}

fn input_status(status: Status) -> Status {
    codec_status(&status).unwrap_or_else(|| match status.code() {
        Code::ResourceExhausted => {
            Status::resource_exhausted("RPC message or metadata limit exceeded")
        }
        Code::Unauthenticated => {
            Status::unauthenticated("bearer credentials require initial metadata")
        }
        Code::InvalidArgument => Status::invalid_argument("invalid RPC request stream"),
        Code::Cancelled => Status::cancelled("RPC input cancelled"),
        Code::Unavailable => Status::unavailable("RPC input interrupted"),
        _ => Status::invalid_argument("invalid RPC request stream"),
    })
}

// Tonic 0.14 exposes these frame/protobuf diagnostics only as Status. Limit
// normalization to its known local messages; preserve application statuses.
fn codec_status(status: &Status) -> Option<Status> {
    let message = status.message();
    match status.code() {
        Code::OutOfRange if message.starts_with("Error, decoded message length too large:") => {
            Some(Status::resource_exhausted(
                "RPC message size limit exceeded",
            ))
        }
        Code::ResourceExhausted if message.starts_with("Error decompressing:") => Some(
            Status::resource_exhausted("RPC message size limit exceeded"),
        ),
        Code::Internal
            if message.starts_with("failed to decode Protobuf message:")
                || message.starts_with("protocol error:")
                || message.starts_with("Error decompressing:")
                || message == "Missing request message."
                || message == "Unexpected EOF decoding stream." =>
        {
            Some(Status::invalid_argument("invalid protobuf request"))
        }
        _ => None,
    }
}
