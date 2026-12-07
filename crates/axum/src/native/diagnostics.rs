use serde::Serialize;

use super::{BodyMode, CsrfPolicy, EndpointContract, ReplayMode};

/// Offline metadata for one mounted native HTTP route variant.
///
/// The combination of registration name, route and version identifies a
/// variant. The resource is the declared JSON schema name; no outgoing
/// messages are inferred from the handler or its dynamic effects.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub struct HttpEndpointDescriptor {
    /// Stable registration name.
    pub name: String,
    /// Route as declared before prefixes and expansions.
    pub declared_route: String,
    /// Mounted route template.
    pub route: String,
    /// Uppercase wire verb.
    pub method: &'static str,
    /// Accepted API version, if the variant is versioned.
    pub version: Option<String>,
    /// Exact request media type when configured.
    pub accepts: Option<String>,
    /// Built-in body reader.
    pub body_reader: &'static str,
    /// Declared JSON resource schema name, when applicable.
    pub resource: Option<String>,
    /// Native permission enforcement is required.
    pub requires_invoke_permission: bool,
    /// Native session CSRF protection is active.
    pub session_csrf: bool,
    /// Name of the configured rate policy.
    pub rate_policy: Option<String>,
    /// The native execution can serve a cached output.
    pub output_cache: bool,
    /// Persisted response replay and business transaction capability.
    pub replay: Option<HttpReplayCapability>,
}

/// Transaction arrangement selected by the endpoint's replay policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HttpReplayCapability {
    /// A separate committed claim precedes the scoped business transaction.
    SeparateClaim,
    /// Claim, business work and response use the same transaction.
    SameTransaction,
}

impl HttpEndpointDescriptor {
    pub(crate) fn describe(
        contract: &EndpointContract,
        route: &str,
        version: Option<&str>,
        resource: Option<&str>,
    ) -> Self {
        Self {
            name: contract.name.clone(),
            declared_route: contract.path.clone(),
            route: route.to_owned(),
            method: contract.method.as_str(),
            version: version.map(str::to_owned),
            accepts: contract.accepts.clone(),
            body_reader: match contract.body {
                BodyMode::None => "none",
                BodyMode::Json { .. } => "json",
                BodyMode::Form(_) => "form",
                BodyMode::Multipart(_) => "multipart_stream",
            },
            resource: resource.map(str::to_owned),
            requires_invoke_permission: !contract.anonymous,
            session_csrf: matches!(contract.csrf, CsrfPolicy::Session(_)),
            rate_policy: contract.rate.as_ref().map(|policy| policy.name.clone()),
            output_cache: contract.output_cache.is_some(),
            replay: contract.replay.as_ref().map(|policy| match policy.mode {
                ReplayMode::SeparateClaim => HttpReplayCapability::SeparateClaim,
                ReplayMode::SameTransaction => HttpReplayCapability::SameTransaction,
            }),
        }
    }
}
