use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use axum::body::{Body, HttpBody};
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::{Json, Router};
use futures_util::future::BoxFuture;
use raddle::{ExecutionError, Runtime};
use schemars::JsonSchema;
use schemars::generate::Contract as SchemaContract;
use serde_json::{Map, Value, json};

use super::authentication::Verify;
use super::endpoint::NativeCall;
use super::{
    AuthenticationFailure, BodyMode, Endpoint, EndpointContract, EndpointRegistration,
    HttpEndpointDescriptor, HttpMethod, MissingEntity, MissingResponse, Problem, ResponseCache,
    ResponseKind, VersionReader,
};
use crate::{Api, Authenticator, Principal};

type Action = Arc<
    dyn Fn(Request, Option<String>) -> BoxFuture<'static, Result<Response, Problem>> + Send + Sync,
>;
struct Entry {
    json_patch: bool,
    contract: Arc<EndpointContract>,
    operation_id: String,
    version: Option<String>,
    action: Action,
    resource: Option<Arc<str>>,
    forwarding: Arc<[super::HttpForwarding]>,
    replay_mode: Option<super::ReplayMode>,
}

impl Entry {
    fn accepts(&self, media: Option<&str>) -> bool {
        self.contract.accepts.as_deref() == media
            || (self.json_patch && media == Some("application/json"))
    }
}

/// Native registration router and OpenAPI producer; never creates another runtime.
/// All per-request application callbacks run inside the prepared core admission permit.
pub struct NativeApiBuilder {
    runtime: Runtime,
    auth: Arc<Verify>,
    routes: BTreeMap<String, Vec<Entry>>,
    names: BTreeMap<String, Arc<EndpointContract>>,
    operation_ids: BTreeMap<String, (String, HttpMethod)>,
    paths: Map<String, Value>,
    version_paths: BTreeMap<Option<String>, Map<String, Value>>,
    schemas: Map<String, Value>,
    cookie_auth: bool,
    missing_response_default: MissingResponse,
    duplicate_status: StatusCode,
    response_cache: Option<ResponseCache>,
}

impl NativeApiBuilder {
    /// Uses the runtime into which `EndpointRegistration::prepare` registered.
    /// Publishes bearer authentication metadata; use `cookie_sessions` for the
    /// native cookie-only verifier and matching cookie metadata/challenges.
    pub fn new(runtime: Runtime, auth: impl Authenticator) -> Self {
        Self::new_async(runtime, move |headers| {
            let result = auth
                .authenticate(headers)
                .map_err(|_| AuthenticationFailure::InvalidCredentials);
            Box::pin(std::future::ready(result))
        })
    }

    /// Uses an asynchronous application bearer verifier. Verification runs
    /// inside core admission and finishes before policy checks or binding.
    /// Unavailable verifiers return a redacted 503, without a bearer challenge.
    pub fn new_async(
        runtime: Runtime,
        verify: impl for<'a> Fn(
            &'a HeaderMap,
        ) -> BoxFuture<'a, Result<Principal, AuthenticationFailure>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        let mut schemas = Map::new();
        crate::specification::schema::<Problem>("Problem", SchemaContract::Serialize, &mut schemas);
        Self {
            runtime,
            auth: Arc::new(verify),
            routes: BTreeMap::new(),
            names: BTreeMap::new(),
            operation_ids: BTreeMap::new(),
            paths: Map::new(),
            version_paths: BTreeMap::new(),
            schemas,
            cookie_auth: false,
            missing_response_default: MissingResponse::NotFound,
            duplicate_status: StatusCode::CONFLICT,
            response_cache: None,
        }
    }

    /// Uses the actual native cookie-session verifier and publishes cookie security
    /// metadata. A cookie-only 401 does not advertise a nonexistent bearer scheme.
    pub fn cookie_sessions(runtime: Runtime, sessions: super::CookieSessions) -> Self {
        let mut builder = Self::new(runtime, sessions);
        builder.cookie_auth = true;
        builder
    }

    /// Default for opted-in logical duplicates. Explicit endpoint codes win.
    pub fn default_duplicate_status(&mut self, status: StatusCode) -> Result<&mut Self, Problem> {
        if !self.routes.is_empty() {
            return Err(Problem::invalid(
                "set duplicate status before mounting endpoints",
            ));
        }
        super::deduplication::validate_status(status)?;
        self.duplicate_status = status;
        Ok(self)
    }

    /// Sets the application default for a missing GET/QUERY response before
    /// mounting endpoints. Explicit route and endpoint-type policies take
    /// precedence; other methods still default to 404.
    pub fn missing_response_default(
        &mut self,
        policy: MissingResponse,
    ) -> Result<&mut Self, Problem> {
        if !self.routes.is_empty() {
            return Err(Problem::invalid(
                "set missing response default before mounting endpoints",
            ));
        }
        self.missing_response_default = policy;
        Ok(self)
    }

    /// Mounts an explicitly prepared candidate only when the application
    /// includes its declaration. Selection runs once, before router and
    /// OpenAPI registration; excluded candidates never own an HTTP route.
    pub fn endpoint_if<E: Endpoint>(
        &mut self,
        registration: EndpointRegistration<E>,
        include: impl FnOnce(&EndpointContract) -> bool,
    ) -> Result<&mut Self, Problem> {
        if include(&registration.contract) {
            self.endpoint(registration)
        } else {
            Ok(self)
        }
    }

    /// Supplies a private or no-store fallback for routes with no cache policy.
    /// Configure before mounting the first endpoint. Public caching needs an
    /// explicit registration or endpoint-type policy.
    pub fn default_response_cache(&mut self, policy: ResponseCache) -> Result<&mut Self, Problem> {
        if !self.routes.is_empty() || (policy.public && policy.max_age.is_some()) {
            return Err(Problem::invalid("default response cache policy"));
        }
        policy.validate()?;
        self.response_cache = Some(policy);
        Ok(self)
    }

    /// Mounts prepared routes with deterministic duplicate/conflict rejection.
    /// The router and schema are updated together, never partially on failure.
    pub fn endpoint<E: Endpoint>(
        &mut self,
        registration: EndpointRegistration<E>,
    ) -> Result<&mut Self, Problem> {
        let replay_required = registration.replay_required();
        let replay_mode = registration.contract.replay_required().map(|_| {
            registration
                .contract
                .replay
                .as_ref()
                .map_or(super::ReplayMode::SeparateClaim, |p| p.mode)
        });
        #[cfg(feature = "mysql-replay")]
        let replay_mode = replay_mode.or_else(|| {
            registration.mysql_replay.as_ref().map(|p| {
                if p.retention.is_some() {
                    super::ReplayMode::SeparateClaim
                } else {
                    super::ReplayMode::SameTransaction
                }
            })
        });
        let EndpointRegistration {
            json_patch,
            endpoint,
            mut contract,
            writers,
            #[cfg(feature = "mysql-replay")]
            mysql_replay,
            forwarding,
            required_entity,
        } = registration;
        if contract.deduplication.is_some()
            && let Some(policy) = &mut Arc::make_mut(&mut contract).deduplication
        {
            policy.duplicate_status.get_or_insert(self.duplicate_status);
        }
        if contract.missing == MissingResponse::Inherit {
            let missing = if contract.method.supports_empty_missing()
                && self.missing_response_default == MissingResponse::NoContent
            {
                MissingResponse::NoContent
            } else {
                MissingResponse::NotFound
            };
            Arc::make_mut(&mut contract).missing = missing;
        }
        if let Some(cache) = &self.response_cache
            && contract.response_cache.is_none()
            && !contract.conditional_json
        {
            if contract
                .replay
                .as_ref()
                .is_some_and(|policy| policy.mode == super::ReplayMode::LateTransaction)
            {
                return Err(Problem::invalid(
                    "late replay cannot inherit response caching",
                ));
            }
            Arc::make_mut(&mut contract).response_cache = Some(cache.clone());
        }
        #[cfg(feature = "mysql-replay")]
        let mysql_replay = mysql_replay.map(Arc::new);
        let paths = contract.paths()?;
        let url_reader = contract.versioning.as_ref().is_some_and(|config| {
            !config.neutral
                && config
                    .readers
                    .iter()
                    .any(|reader| matches!(reader, VersionReader::UrlSegment))
        });
        let versions: Vec<Option<String>> = match &contract.versioning {
            Some(config) if !config.neutral => config.values().into_iter().map(Some).collect(),
            _ => vec![None],
        };
        let mut pending = Vec::new();
        for path in paths {
            for version in &versions {
                let path = if url_reader {
                    path.replace("{version}", version.as_deref().unwrap_or(""))
                } else {
                    path.clone()
                };
                pending.push((path, version.clone()));
            }
        }
        if self.names.contains_key(&contract.name) {
            return Err(Problem::invalid("duplicate route name"));
        }
        // Validate with Axum's pinned matcher before invoking its panic-on-invalid
        // route API. Optional expansion/catch-all conflicts must be ordinary
        // configuration errors, not partially mounted routes or startup panics.
        let mut matcher = matchit::Router::new();
        for path in self.routes.keys() {
            matcher
                .insert(path, ())
                .map_err(|_| Problem::invalid("route template conflict"))?;
        }
        let mut new_paths = HashSet::new();
        for (path, _) in &pending {
            if !self.routes.contains_key(path) && new_paths.insert(path) {
                matcher
                    .insert(path, ())
                    .map_err(|_| Problem::invalid("route template conflict"))?;
            }
        }
        for (path, version) in &pending {
            for (existing, entries) in &self.routes {
                if existing != path && shape(existing) == shape(path) {
                    return Err(Problem::invalid("conflicting route template"));
                }
                if existing == path
                    && entries.iter().any(|entry| {
                        entry.contract.method == contract.method
                            && (entry.contract.anonymous != contract.anonymous
                                || entry.contract.parameters != contract.parameters
                                || matches!(entry.contract.csrf, super::CsrfPolicy::Session(_))
                                    != matches!(contract.csrf, super::CsrfPolicy::Session(_)))
                    })
                {
                    return Err(Problem::invalid(
                        "shared operation binding/security metadata must agree",
                    ));
                }
                if existing == path
                    && entries.iter().any(|entry| {
                        entry.contract.method == contract.method
                            && (((entry.accepts(contract.accepts.as_deref())
                                || (json_patch && entry.accepts(Some("application/json"))))
                                && (&entry.version == version
                                    || entry.version.is_none()
                                    || version.is_none()))
                                || entry.contract.accepts.is_none() != contract.accepts.is_none())
                    })
                {
                    return Err(Problem::invalid("ambiguous route/method/media/version"));
                }
            }
        }
        let expanded = pending
            .iter()
            .map(|(path, _)| path)
            .collect::<HashSet<_>>()
            .len()
            > 1;
        let pending: Vec<_> = pending
            .into_iter()
            .map(|(path, version)| {
                let id = operation_id(&contract, &path, expanded);
                (path, version, id)
            })
            .collect();
        for (path, _, id) in &pending {
            if matches!(id.as_str(), "openapi" | "openapi-head")
                || self
                    .operation_ids
                    .get(id)
                    .is_some_and(|(owner, method)| owner != path || *method != contract.method)
            {
                return Err(Problem::invalid("duplicate operation ID"));
            }
        }
        let mut schemas = self.schemas.clone();
        let mut operation = operation(
            endpoint.as_ref(),
            &contract,
            self.cookie_auth,
            replay_required,
            &mut schemas,
            writers.as_slice(),
            required_entity.as_ref().map(|required| required.on_missing),
        );
        if json_patch {
            super::json_patch::describe(&mut operation, &contract.name, &mut schemas);
        }
        let runtime = self.runtime.clone();
        let auth = Arc::clone(&self.auth);
        let action_contract = Arc::clone(&contract);
        let cookie_auth = self.cookie_auth;
        let action: Action = Arc::new(move |request, url_version| {
            #[cfg(feature = "mysql-replay")]
            let mysql_replay = mysql_replay.clone();
            let (runtime, auth, contract, endpoint, writers, required_entity) = (
                runtime.clone(),
                Arc::clone(&auth),
                Arc::clone(&action_contract),
                Arc::clone(&endpoint),
                Arc::clone(&writers),
                required_entity.clone(),
            );
            Box::pin(async move {
                let mut response = runtime
                    .invoke(NativeCall {
                        endpoint,
                        contract,
                        request,
                        auth,
                        url_version,
                        writers,
                        required_entity,
                        #[cfg(feature = "mysql-replay")]
                        mysql_replay,
                    })
                    .await
                    .map_err(|error| match error {
                        ExecutionError::Handler(problem) => problem,
                        ExecutionError::Closed | ExecutionError::Unregistered { .. } => {
                            Problem::new(StatusCode::SERVICE_UNAVAILABLE)
                        }
                        _ => Problem::internal(),
                    })?;
                if cookie_auth && response.status() == StatusCode::UNAUTHORIZED {
                    response.headers_mut().remove(header::WWW_AUTHENTICATE);
                }
                Ok(response)
            })
        });
        let resource = contract
            .responses
            .contains(&ResponseKind::Json)
            .then(|| Arc::from(E::Resource::schema_name().as_ref()));
        for (path, version, operation_id) in pending {
            let mut operation = operation.clone();
            operation["x-native-route-template"] = json!(path);
            operation["operationId"] = json!(operation_id);
            // Optional route expansion removes absent path members from metadata.
            if let Some(parameters) = operation["parameters"].as_array_mut() {
                parameters.retain(|parameter| {
                    parameter["in"] != "path"
                        || parameter["name"].as_str().is_some_and(|name| {
                            path.contains(&format!("{{{name}}}"))
                                || path.contains(&format!("{{*{name}}}"))
                        })
                });
                for parameter in parameters.iter_mut() {
                    if parameter["in"] == "path"
                        && parameter["name"]
                            .as_str()
                            .is_some_and(|name| path.contains(&format!("{{*{name}}}")))
                    {
                        parameter["x-catch-all"] = json!(true);
                    }
                }
            }
            if let Some(version) = &version
                && url_reader
            {
                operation["x-api-version"] = json!(version);
            }
            insert_operation(&mut self.paths, &path, contract.method, operation.clone());
            if let Some(version) = &version {
                operation["x-api-versions"] = json!([version]);
                if let Some(parameters) = operation["parameters"].as_array_mut() {
                    for parameter in parameters {
                        if parameter.get("x-api-version-selector") == Some(&Value::Bool(true)) {
                            parameter["schema"]["enum"] = json!([version]);
                        }
                    }
                }
            }
            insert_operation(
                self.version_paths.entry(version.clone()).or_default(),
                &path,
                contract.method,
                operation,
            );
            self.operation_ids
                .insert(operation_id.clone(), (path.clone(), contract.method));
            self.routes.entry(path).or_default().push(Entry {
                json_patch,
                contract: Arc::clone(&contract),
                operation_id,
                version,
                action: Arc::clone(&action),
                resource: resource.clone(),
                forwarding: Arc::clone(&forwarding),
                replay_mode,
            });
        }
        self.names.insert(contract.name.clone(), contract);
        self.schemas = schemas;
        Ok(self)
    }

    /// Describes the successfully mounted native endpoint variants from the
    /// same entries used for dispatch. Does not invoke an endpoint, verifier,
    /// database or transport. Infrastructure routes such as OpenAPI are excluded.
    pub fn endpoint_descriptors(&self) -> impl Iterator<Item = HttpEndpointDescriptor> + '_ {
        self.routes.iter().flat_map(|(path, entries)| {
            entries.iter().map(|entry| {
                HttpEndpointDescriptor::describe(
                    &entry.contract,
                    &entry.operation_id,
                    path,
                    entry.version.as_deref(),
                    entry.resource.as_deref(),
                    &entry.forwarding,
                    entry.replay_mode,
                )
            })
        })
    }

    /// Builds an offline document for one declared application API version.
    /// Pass `None` for the separate neutral and unversioned group. Unknown or
    /// empty groups return `None`. Only selected operations and their reachable
    /// schemas are included; this does not change the aggregate HTTP document.
    #[must_use]
    pub fn specification_for_version(&self, version: Option<&str>) -> Option<Value> {
        let paths = self.version_paths.get(&version.map(str::to_owned))?;
        Some(self.application_specification(paths.clone(), version.unwrap_or("unversioned")))
    }

    pub(super) fn offline_document_names(&self) -> impl Iterator<Item = String> + '_ {
        std::iter::once("all".into()).chain(self.version_paths.keys().map(
            |version| match version {
                Some(version) => format!("version:{version}"),
                None => "unversioned".into(),
            },
        ))
    }

    pub(super) fn offline_specification(
        &self,
        document: &str,
        route: Option<&str>,
    ) -> std::io::Result<Value> {
        let (paths, version) = match document {
            "all" => (Some(&self.paths), "1.0.0"),
            "unversioned" => (self.version_paths.get(&None), "unversioned"),
            name => match name.strip_prefix("version:") {
                Some(version) => (self.version_paths.get(&Some(version.into())), version),
                None => (None, name),
            },
        };
        let mut paths = paths
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::NotFound, "unknown OpenAPI document")
            })?
            .clone();
        if let Some(route) = route {
            let route = route.to_lowercase();
            paths.retain(|path, _| path.to_lowercase().contains(&route));
            if paths.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "no OpenAPI paths match the route filter",
                ));
            }
        }
        Ok(self.application_specification(paths, version))
    }

    fn application_specification(&self, paths: Map<String, Value>, version: &str) -> Value {
        let paths = Value::Object(paths);
        let schemas = crate::specification::referenced_components(&paths, &self.schemas);
        native_specification(paths, Value::Object(schemas), self.cookie_auth, version)
    }

    /// Produces routes and an offline OpenAPI 3.1 document without binding sockets
    /// or connecting to databases. QUERY is carried as an explicit extension.
    pub fn build(mut self) -> Api {
        if self.routes.values().flatten().any(|entry| {
            entry.contract.query_policy == super::BindingPolicy::Lenient
                && entry
                    .contract
                    .parameters
                    .iter()
                    .any(super::Parameter::uses_query_parser)
        }) {
            tracing::warn!(
                target: "raddle_axum::native::query_binding",
                "lenient query binding uses scalar defaults and skips malformed collection elements; configure Strict to reject malformed values"
            );
        }
        let mut router = Router::new();
        for (path, entries) in self.routes {
            let entries = Arc::new(entries);
            router = router.route(
                &path,
                any(move |request: Request| {
                    let entries = Arc::clone(&entries);
                    async move { dispatch(entries, request).await }
                }),
            );
        }
        self.paths.insert("/openapi.json".into(),json!({"get":{"operationId":"openapi","responses":{"200":{"description":"Offline generated contract","content":{"application/json":{"schema":{"type":"object"}}}}}},"head":{"operationId":"openapi-head","responses":{"200":{"description":"Contract headers without a body"}}}}));
        let specification = native_specification(
            Value::Object(self.paths),
            Value::Object(self.schemas),
            self.cookie_auth,
            "1.0.0",
        );
        let spec = specification.clone();
        router = router
            .route(
                "/openapi.json",
                get(move || {
                    let spec = spec.clone();
                    async move { Json(spec) }
                }),
            )
            .fallback(|| async { Problem::new(StatusCode::NOT_FOUND) });
        Api {
            router,
            specification,
            native_routes: self.names,
        }
    }
}

fn operation_id(contract: &EndpointContract, path: &str, expanded: bool) -> String {
    if let Some(id) = &contract.operation_id
        && !expanded
    {
        return id.clone();
    }
    // The path encoding is injective and independent of expansion order.
    let suffix: String = path
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let base = contract.operation_id.as_deref().unwrap_or(&contract.name);
    format!("{base}.{suffix}")
}

fn native_specification(paths: Value, schemas: Value, cookie_auth: bool, version: &str) -> Value {
    let security_schemes = if cookie_auth {
        json!({"sessionCookie":{"type":"apiKey","in":"cookie","name":"raddle-session"}})
    } else {
        json!({"applicationAuth":{"type":"http","scheme":"bearer"}})
    };
    json!({
        "openapi":"3.1.0",
        "info":{"title":"raddle native HTTP contracts","version":version},
        "paths":paths,
        "components":{"schemas":schemas,"securitySchemes":security_schemes}
    })
}

fn insert_operation(
    paths: &mut Map<String, Value>,
    path: &str,
    method: HttpMethod,
    operation: Value,
) {
    let key = if method == HttpMethod::Query {
        "x-http-query-operation".into()
    } else {
        method.as_str().to_ascii_lowercase()
    };
    let path_item = paths
        .entry(path.replace("{*", "{"))
        .or_insert_with(|| json!({}));
    if path_item.get(&key).is_some() {
        merge_operation(&mut path_item[&key], operation);
    } else {
        path_item[&key] = operation;
    }
}

async fn dispatch(entries: Arc<Vec<Entry>>, request: Request) -> Response {
    let head = request.method() == axum::http::Method::HEAD;
    let mut matching: Vec<_> = entries
        .iter()
        .filter(|entry| entry.contract.method.matches(request.method()))
        .collect();
    let result = if matching.is_empty() {
        let mut response = Problem::new(StatusCode::METHOD_NOT_ALLOWED).into_response();
        let mut methods: Vec<_> = entries
            .iter()
            .map(|entry| entry.contract.method.as_str())
            .collect();
        methods.sort_unstable();
        methods.dedup();
        if let Ok(allow) = HeaderValue::try_from(methods.join(", ")) {
            response.headers_mut().insert(header::ALLOW, allow);
        }
        return response;
    } else {
        let media = super::input::media_type(request.headers());
        // Explicit media registrations have precedence over an unspecified fallback.
        let has_media = matching
            .iter()
            .any(|entry| entry.contract.accepts.is_some());
        if has_media {
            matching.retain(|entry| {
                entry.accepts(media)
                    && !entry
                        .contract
                        .accepts
                        .as_deref()
                        .is_some_and(|media| media.contains('*'))
            });
        }
        if matching.is_empty() {
            Err(Problem::new(StatusCode::UNSUPPORTED_MEDIA_TYPE))
        } else {
            let mut selection = None;
            let mut error = None;
            for entry in matching {
                let selected = match &entry.contract.versioning {
                    Some(config) => super::version::select(
                        config,
                        request.uri(),
                        request.headers(),
                        entry.version.as_deref().filter(|_| {
                            config
                                .readers
                                .iter()
                                .any(|reader| matches!(reader, VersionReader::UrlSegment))
                        }),
                    ),
                    None => Ok(None),
                };
                match selected {
                    Ok(version) if entry.version == version => {
                        selection = Some(entry);
                        break;
                    }
                    Ok(_) => {}
                    Err(problem) => error = Some(problem),
                }
            }
            match selection {
                Some(entry) => (entry.action)(request, entry.version.clone()).await,
                None => Err(error.unwrap_or_else(|| Problem::invalid("api version"))),
            }
        }
    };
    let mut response = match result {
        Ok(response) => response,
        Err(problem) => problem.into_response(),
    };
    if head {
        if response.status() != StatusCode::NO_CONTENT
            && !response.headers().contains_key(header::CONTENT_LENGTH)
            && let Some(length) = response.body().size_hint().exact()
            && let Ok(value) = HeaderValue::try_from(length.to_string())
        {
            response.headers_mut().insert(header::CONTENT_LENGTH, value);
        }
        *response.body_mut() = Body::empty();
    }
    response
}

fn declared_form_schema(
    contract: &EndpointContract,
    schemas: &mut Map<String, Value>,
) -> Option<Value> {
    let mut properties = Map::new();
    let mut required = Vec::new();
    for (index, field) in contract
        .parameters
        .iter()
        .filter(|field| field.source == super::ParameterSource::Form)
        .enumerate()
    {
        properties.insert(
            field.name.clone(),
            crate::specification::value_schema(
                field.schema.clone(),
                &format!("Form_{}_{index}", contract.name),
                schemas,
            ),
        );
        if field.required {
            required.push(&field.name);
        }
    }
    (!properties.is_empty()).then(|| {
        let mut schema = json!({"type":"object","properties":properties});
        if !required.is_empty() {
            schema["required"] = json!(required);
        }
        schema
    })
}

fn operation<E: Endpoint>(
    endpoint: &E,
    contract: &EndpointContract,
    cookie_auth: bool,
    replay_required: Option<bool>,
    schemas: &mut Map<String, Value>,
    writers: &[super::ResourceWriter<E::Resource>],
    missing_entity: Option<MissingEntity>,
) -> Value {
    let schema = crate::specification::schema::<E::Resource>(
        &format!("Resource_{}", contract.name),
        SchemaContract::Serialize,
        schemas,
    );
    let body = endpoint.body_schema();
    let unannotated_body = body.as_object().is_some_and(Map::is_empty);
    let body_schema =
        crate::specification::value_schema(body, &format!("Body_{}", contract.name), schemas);
    let mut responses = Map::new();
    for code in [400, 401, 403, 404, 405, 409, 413, 415, 422, 429, 500, 503] {
        responses.insert(code.to_string(),json!({"description":StatusCode::from_u16(code).ok().and_then(|status|status.canonical_reason()).unwrap_or("Problem"),"content":{"application/problem+json":{"schema":{"$ref":"#/components/schemas/Problem"}}}}));
    }
    if !cookie_auth {
        responses["401"]["headers"] = json!({"WWW-Authenticate":{"schema":{"type":"string"}}});
    }
    responses["405"]["headers"] = json!({"Allow":{"schema":{"type":"string"}}});
    for kind in &contract.responses {
        let (code, content) = match kind {
            ResponseKind::Json => ("200", Some(json!({"application/json":{"schema":schema}}))),
            ResponseKind::Text => (
                "200",
                Some(json!({"text/plain":{"schema":{"type":"string"}}})),
            ),
            ResponseKind::Empty => ("204", None),
            ResponseKind::Missing => (
                if contract.missing == MissingResponse::NoContent {
                    "204"
                } else {
                    "404"
                },
                None,
            ),
            ResponseKind::Created => ("201", Some(json!({"application/json":{"schema":schema}}))),
            ResponseKind::Accepted => ("202", Some(json!({"application/json":{"schema":schema}}))),
            ResponseKind::Status | ResponseKind::Started => ("default", None),
        };
        let value = responses
            .entry(code)
            .or_insert_with(|| json!({"description":"Endpoint response"}));
        if let Some(content) = content {
            if !value["content"].is_object() {
                value["content"] = json!({});
            }
            for (media, schema) in content.as_object().into_iter().flatten() {
                value["content"][media] = schema.clone();
            }
        }
        if matches!(kind, ResponseKind::Created | ResponseKind::Accepted) {
            value["headers"] = json!({"Location":{"schema":{"type":"string"}}});
        }
    }
    let mut documented_writers = HashSet::new();
    for (index, writer) in writers.iter().enumerate() {
        if documented_writers.insert(writer.media_type) {
            let schema = endpoint.writer_schema(writer.media_type).map_or_else(
                || json!({"type":"string"}),
                |value| {
                    crate::specification::value_schema(
                        value,
                        &format!("Writer_{}_{index}", contract.name),
                        schemas,
                    )
                },
            );
            responses["200"]["content"][writer.media_type] = json!({"schema":schema});
        }
    }
    if missing_entity == Some(MissingEntity::NoContent) {
        responses
            .entry("204")
            .or_insert_with(|| json!({"description":"Required entity not found"}));
    }
    if matches!(contract.negotiation, super::Negotiation::Strict) {
        responses.insert(
            "406".into(),
            json!({"description":"No configured writer matched Accept"}),
        );
    }
    for (code, metadata) in &contract.response_metadata {
        responses.insert(code.clone(), metadata.clone());
    }
    if contract.conditional_json {
        responses
            .entry("304")
            .or_insert_with(|| json!({"description":"Current JSON representation is unchanged"}));
        for code in ["200", "304"] {
            let response = &mut responses[code];
            response["headers"]["ETag"] = json!({"schema":{"type":"string"}});
            response["headers"]["Cache-Control"] = json!({"schema":{"type":"string"}});
            response["headers"]["Vary"] = json!({"schema":{"type":"string"}});
        }
    }
    if let Some(cache) = &contract.response_cache {
        for response in responses.values_mut() {
            if !response["headers"].is_object() {
                response["headers"] = json!({});
            }
            response["headers"]["Cache-Control"] = json!({"schema":{"type":"string"}});
            if !cache.vary.is_empty() {
                response["headers"]["Vary"] = json!({"schema":{"type":"string"}});
            }
        }
    }
    let mut parameters: Vec<_> = contract
        .parameters
        .iter()
        .filter(|p| p.source != super::ParameterSource::Form)
        .enumerate()
        .map(|(index, p)| {
            let mut metadata = p.metadata();
            metadata["schema"] = crate::specification::value_schema(
                p.schema.clone(),
                &format!("Parameter_{}_{index}", contract.name),
                schemas,
            );
            metadata
        })
        .collect();
    if contract.conditional_json
        && !contract.parameters.iter().any(|parameter| {
            parameter.source == super::ParameterSource::Header
                && parameter.name.eq_ignore_ascii_case("if-none-match")
        })
    {
        parameters.push(json!({"name":"If-None-Match","in":"header","required":false,"schema":{"type":"string"}}));
    }
    if let Some(policy) = &contract.deduplication {
        policy.describe(&mut parameters, &mut responses);
    }
    if let Some(required) = replay_required {
        parameters.push(json!({"name":"Idempotency-Key","in":"header","required":required,"schema":{"type":"string","minLength":1,"maxLength":128}}));
    }
    if matches!(contract.csrf, super::CsrfPolicy::Session(_)) {
        parameters.push(
            json!({"name":"X-CSRF-Token","in":"header","required":true,"schema":{"type":"string"}}),
        );
    }
    if let Some(config) = &contract.versioning
        && !config.neutral
    {
        for reader in &config.readers {
            let (name, location) = match reader {
                VersionReader::Query(name) => (name, "query"),
                VersionReader::Header(name) => (name, "header"),
                _ => continue,
            };
            parameters.push(json!({"name":name,"in":location,"required":false,"x-api-version-selector":true,"schema":{"type":"string","enum":config.values()}}));
        }
        for (_, response) in responses.iter_mut() {
            if !response["headers"].is_object() {
                response["headers"] = json!({});
            }
            for name in ["api-supported-versions", "sunset", "deprecation", "link"] {
                response["headers"][name] = json!({"schema":{"type":"string"}});
            }
        }
    }
    let mut operation = json!({"operationId":contract.name,"x-route-name":contract.name,"parameters":parameters,"responses":responses,"security":if contract.anonymous {json!([])}else if cookie_auth {json!([{"sessionCookie":[]}])}else{json!([{"applicationAuth":[]}])}});
    if let Some(version) = &contract.versioning {
        operation["x-api-versions"] = json!(version.values());
        operation["x-api-version-neutral"] = json!(version.neutral);
    }
    let body = match &contract.body {
        BodyMode::None => None,
        BodyMode::Json { optional, .. } => Some(
            json!({"required":!optional,"content":{contract.accepts.as_deref().unwrap_or("application/json"):{"schema":if *optional {json!({"anyOf":[body_schema,{"type":"null"}]})}else{body_schema.clone()}}}}),
        ),
        BodyMode::Form(_) => {
            let declared = declared_form_schema(contract, schemas);
            let schema = match declared {
                Some(form) if unannotated_body => form,
                Some(form) => json!({"allOf":[body_schema, form]}),
                None => body_schema,
            };
            let mut content = Map::new();
            for media in ["application/x-www-form-urlencoded", "multipart/form-data"] {
                if contract
                    .accepts
                    .as_deref()
                    .is_none_or(|selected| selected == media)
                {
                    content.insert(media.into(), json!({"schema":schema}));
                }
            }
            Some(json!({"required":true,"content":content}))
        }
        BodyMode::Multipart(_) => {
            Some(json!({"required":true,"content":{"multipart/form-data":{"schema":body_schema}}}))
        }
    };
    if let Some(body) = body {
        operation["requestBody"] = body;
    }
    if let Some(cache) = &contract.response_cache {
        operation["x-response-cache"] = json!({"maxAge":cache.max_age.map(|age|age.as_secs()),"public":cache.public,"vary":cache.vary});
    }
    if let Some(policy) = &contract.rate {
        operation["x-rate-policy"] = json!(policy.name);
    }
    if contract.method == HttpMethod::Head
        && let Some(responses) = operation["responses"].as_object_mut()
    {
        for response in responses.values_mut() {
            if let Some(response) = response.as_object_mut() {
                response.remove("content");
            }
        }
    }
    operation
}

fn shape(path: &str) -> String {
    path.split('/')
        .map(|segment| {
            if segment.starts_with("{*") {
                "{*}"
            } else if segment.starts_with('{') {
                "{}"
            } else {
                segment
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn merge_operation(existing: &mut Value, other: Value) {
    // A shared path/method exposes one client method even when its accepted
    // variants have different route names. Choosing the least candidate ID is
    // associative and order-independent; each candidate retains its path suffix.
    if let (Some(current), Some(candidate)) = (
        existing["operationId"].as_str(),
        other["operationId"].as_str(),
    ) && candidate < current
    {
        existing["operationId"] = other["operationId"].clone();
        existing["x-route-name"] = other["x-route-name"].clone();
    }
    if let Some(parameters) = existing["parameters"].as_array_mut() {
        let other = other["parameters"].as_array().cloned().unwrap_or_default();
        for parameter in parameters.iter_mut() {
            if let Some(next) = other
                .iter()
                .find(|next| next["in"] == parameter["in"] && next["name"] == parameter["name"])
            {
                parameter["required"] =
                    json!(parameter["required"] == true && next["required"] == true);
                if parameter["schema"] != next["schema"] {
                    parameter["schema"] = json!({"anyOf":[parameter["schema"],next["schema"]]});
                }
            } else {
                parameter["required"] = json!(false);
            }
        }
        for mut parameter in other {
            if !parameters.iter().any(|current| {
                current["in"] == parameter["in"] && current["name"] == parameter["name"]
            }) {
                parameter["required"] = json!(false);
                parameters.push(parameter);
            }
        }
    }
    if let Some(responses) = other["responses"].as_object() {
        for (status, response) in responses {
            if existing["responses"][status].is_null() {
                existing["responses"][status] = response.clone();
            } else {
                merge_representation(&mut existing["responses"][status], response);
                if response["x-duplicate-request"] == true {
                    existing["responses"][status]["x-duplicate-request"] = json!(true);
                }
            }
        }
    }
    if other["requestBody"].is_object() {
        if existing["requestBody"].is_null() {
            existing["requestBody"] = other["requestBody"].clone();
        } else {
            existing["requestBody"]["required"] = json!(
                existing["requestBody"]["required"] == true
                    && other["requestBody"]["required"] == true
            );
            merge_representation(&mut existing["requestBody"], &other["requestBody"]);
        }
    }
    if let Some(versions) = existing["x-api-versions"].as_array().cloned() {
        let mut versions = versions;
        for version in other["x-api-versions"].as_array().into_iter().flatten() {
            if !versions.contains(version) {
                versions.push(version.clone());
            }
        }
        existing["x-api-versions"] = json!(versions);
    }
}

fn merge_representation(existing: &mut Value, other: &Value) {
    if let Some(content) = other["content"].as_object() {
        if !existing["content"].is_object() {
            existing["content"] = json!({});
        }
        for (media, representation) in content {
            if existing["content"][media].is_null() {
                existing["content"][media] = representation.clone();
            } else if existing["content"][media]["schema"] != representation["schema"] {
                let old = existing["content"][media]["schema"].clone();
                existing["content"][media]["schema"] =
                    json!({"anyOf":[old,representation["schema"]]});
            }
        }
    }
    if let Some(headers) = other["headers"].as_object() {
        if !existing["headers"].is_object() {
            existing["headers"] = json!({});
        }
        for (name, metadata) in headers {
            existing["headers"][name] = metadata.clone();
        }
    }
}
