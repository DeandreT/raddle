use axum::http::{HeaderName, StatusCode};
use axum::response::{IntoResponse, Response};
use raddle_postgres::{Scope, Store};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use super::{
    Endpoint, EndpointContext, EndpointContract, ParameterSource, Parameters, Problem, Tenancy,
};

/// Exactly one logical intent source, with no fallback between sources.
#[derive(Clone, Debug)]
pub enum DeduplicationKey {
    /// One request header, conventionally `Idempotency-Key`.
    Header(HeaderName),
    /// A declared path capture.
    Route(String),
    /// A member of the bound DTO, selected by [`Endpoint::deduplication_key`].
    Input,
}

/// Refusal only. Clone an application policy to override the window per operation.
#[derive(Clone)]
pub struct DeduplicationPolicy {
    /// Provision with `Store::enable_logical_deduplication` before serving.
    pub store: Store,
    /// Logical intent, scoped by authorized tenant, subject, operation and version.
    pub key: DeduplicationKey,
    /// Require a nonblank key, otherwise run unkeyed requests normally.
    pub required: bool,
    /// None inherits the application's duplicate status (default 409).
    pub duplicate_status: Option<StatusCode>,
    /// Seconds from claim time, default 24 hours. Explicit cleanup frees the key.
    pub window_seconds: u32,
}

impl std::fmt::Debug for DeduplicationPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeduplicationPolicy")
            .field("key", &self.key)
            .field("required", &self.required)
            .field("duplicate_status", &self.duplicate_status)
            .field("window_seconds", &self.window_seconds)
            .finish_non_exhaustive()
    }
}

pub(super) fn validate_status(code: StatusCode) -> Result<(), Problem> {
    if code.is_success() || code.is_client_error() || code.is_server_error() {
        Ok(())
    } else {
        Err(Problem::invalid("duplicate status"))
    }
}

impl DeduplicationPolicy {
    /// Require `Idempotency-Key`, returning 409 for repeats unless overridden.
    pub fn new(store: Store) -> Self {
        Self {
            store,
            key: DeduplicationKey::Header(HeaderName::from_static("idempotency-key")),
            required: true,
            duplicate_status: None,
            window_seconds: 86400,
        }
    }

    pub(super) fn validate(&self, contract: &EndpointContract) -> Result<(), Problem> {
        if contract.anonymous
            || !matches!(contract.tenancy, Tenancy::Principal | Tenancy::Required(_))
            || contract.replay_required().is_some()
            || contract.output_cache.is_some()
            || contract.conditional_json
            || self.window_seconds == 0
        {
            return Err(Problem::invalid("logical deduplication policy"));
        }
        match &self.key {
            DeduplicationKey::Header(name)
                if matches!(name.as_str(), "authorization" | "cookie")
                    || (matches!(contract.csrf, super::CsrfPolicy::Session(_))
                        && name.as_str() == "x-csrf-token")
                    || contract.versioning.as_ref().is_some_and(|config| {
                        !config.neutral
                            && config.readers.iter().any(|reader| match reader {
                                super::VersionReader::Header(header) => {
                                    header.eq_ignore_ascii_case(name.as_str())
                                }
                                super::VersionReader::MediaType(_) => {
                                    name.as_str() == "content-type"
                                }
                                _ => false,
                            })
                    })
                    || contract.parameters.iter().any(|p| {
                        p.source == ParameterSource::Header
                            && p.name.eq_ignore_ascii_case(name.as_str())
                    }) =>
            {
                return Err(Problem::invalid("deduplication header"));
            }
            DeduplicationKey::Route(name)
                if !contract
                    .parameters
                    .iter()
                    .any(|p| p.source == ParameterSource::Path && &p.name == name) =>
            {
                return Err(Problem::invalid("deduplication route"));
            }
            _ => {}
        }
        validate_status(self.status())
    }

    pub(super) fn key<E: Endpoint>(
        &self,
        endpoint: &E,
        input: &E::Input,
        params: &Parameters,
    ) -> Result<Option<String>, Problem> {
        let key = match &self.key {
            DeduplicationKey::Header(name) => {
                let headers = params.headers().get_all(name);
                let mut values = headers.iter();
                let first = values.next();
                if values.next().is_some() {
                    return Err(Problem::invalid(name.as_str()));
                }
                first
                    .map(|v| {
                        v.to_str()
                            .map(str::to_owned)
                            .map_err(|_| Problem::invalid(name.as_str()))
                    })
                    .transpose()?
            }
            DeduplicationKey::Route(name) => params.path(name)?,
            DeduplicationKey::Input => endpoint.deduplication_key(input)?,
        }
        .filter(|id| !id.trim().is_empty());
        if self.required && key.is_none() {
            return Err(Problem::invalid("deduplication key"));
        }
        Ok(key)
    }

    pub(super) async fn begin(
        &self,
        contract: &EndpointContract,
        context: &mut EndpointContext,
        key: Option<String>,
    ) -> Result<Option<Scope<'static>>, raddle_postgres::Error> {
        let Some(key) = key else {
            return self.store.begin().await.map(Some);
        };
        let tenant = context
            .tenant()
            .ok_or(raddle_postgres::Error::Invalid("missing tenant"))?;
        let user = context
            .principal()
            .ok_or(raddle_postgres::Error::Invalid("missing principal"))?;
        let mut digest = Sha256::new();
        for field in [
            tenant,
            user.subject(),
            &contract.name,
            context.api_version.as_deref().unwrap_or_default(),
            &key,
        ] {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field.as_bytes());
        }
        self.store
            .begin_http_claim(
                &format!("{:x}", digest.finalize()),
                chrono::TimeDelta::seconds(i64::from(self.window_seconds)),
            )
            .await
    }

    fn status(&self) -> StatusCode {
        self.duplicate_status.unwrap_or(StatusCode::CONFLICT)
    }

    pub(super) fn duplicate(&self) -> Response {
        let code = self.status();
        if code.is_success() {
            code.into_response()
        } else {
            Problem::new(code)
                .detail("This request has already been handled")
                .into_response()
        }
    }

    pub(super) fn describe(&self, parameters: &mut Vec<Value>, responses: &mut Map<String, Value>) {
        if let DeduplicationKey::Header(name) = &self.key {
            parameters.push(json!({"in":"header","name":name.as_str(),"required":self.required,
                "schema":{"type":"string"},"description":"Logical intent key; repeats do not replay responses"}));
        }
        let status = self.status();
        let response = responses
            .entry(status.as_str())
            .or_insert_with(|| json!({"description":"Duplicate request"}));
        response["x-duplicate-request"] = json!(true);
        if !status.is_success() {
            response["content"]["application/problem+json"] =
                json!({"schema":{"$ref":"#/components/schemas/Problem"}});
        }
    }
}
