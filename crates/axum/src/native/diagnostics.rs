use raddle::SubscriptionName;
use raddle::wire::WireMessage;
use serde::Serialize;

use super::{BodyMode, CsrfPolicy, EndpointContract, Problem, ReplayMode};

/// Offline metadata for one mounted native HTTP route variant.
///
/// The combination of registration name, route and version identifies a
/// variant. The resource is the declared JSON schema name. Forwarding is
/// explicitly declared by the prepared endpoint.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub struct HttpEndpointDescriptor {
    /// Stable registration name.
    pub name: String,
    /// Generated OpenAPI operation identity, shared across header versions.
    pub operation_id: String,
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
    /// Declared forwarding in registration order; erased effects are not inferred.
    pub forwarding: Vec<HttpForwarding>,
}

/// One explicitly declared message operation of a native HTTP endpoint.
///
/// Describes intent; it does not establish delivery, enlist a transaction, or
/// assert that a conditional branch executed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct HttpForwarding {
    contract: &'static str,
    version: u32,
    mode: HttpForwardingMode,
    phase: HttpForwardingPhase,
}

impl HttpForwarding {
    /// Gets the stable contract and version from the actual Rust wire type.
    pub fn of<M: WireMessage>(mode: HttpForwardingMode, phase: HttpForwardingPhase) -> Self {
        Self {
            contract: M::NAME,
            version: M::VERSION,
            mode,
            phase,
        }
    }

    /// Stable name and exact version of the forwarded wire contract.
    pub fn contract(&self) -> (&'static str, u32) {
        (self.contract, self.version)
    }

    /// Operation explicitly declared by the mounted endpoint.
    pub fn mode(&self) -> HttpForwardingMode {
        self.mode
    }

    /// Phase in which the mounted endpoint declares this operation.
    pub fn phase(&self) -> HttpForwardingPhase {
        self.phase
    }

    pub(crate) fn validate(&self, has_transaction: bool) -> Result<(), Problem> {
        if self.version == 0 || self.contract.parse::<SubscriptionName>().is_err() {
            return Err(Problem::invalid("forwarding contract"));
        }
        if self.phase == HttpForwardingPhase::AfterCommit && !has_transaction {
            return Err(Problem::invalid(
                "after-commit forwarding requires a transaction",
            ));
        }
        Ok(())
    }
}

/// Messaging operation declared by the endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HttpForwardingMode {
    /// Execute an application request and await the reply.
    Invoke,
    /// Send a message to a selected route.
    Send,
    /// Publish a message to configured subscribers.
    Publish,
}

/// Where the endpoint performs a declared message operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HttpForwardingPhase {
    /// Inside the primary handler.
    Handler,
    /// Inside a secondary effect, after the primary result.
    Effect,
    /// Inside the hook after the enrolled commit.
    AfterCommit,
}

/// Transaction arrangement selected by the endpoint's replay policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HttpReplayCapability {
    /// A separate committed claim precedes business work.
    SeparateClaim,
    /// Claim, business work and response use the same transaction.
    SameTransaction,
    /// Business writes precede unique-key arbitration in the same transaction.
    LateTransaction,
}

impl HttpEndpointDescriptor {
    pub(crate) fn describe(
        contract: &EndpointContract,
        operation_id: &str,
        route: &str,
        version: Option<&str>,
        resource: Option<&str>,
        forwarding: &[HttpForwarding],
        replay_mode: Option<ReplayMode>,
    ) -> Self {
        Self {
            name: contract.name.clone(),
            operation_id: operation_id.to_owned(),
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
            replay: match replay_mode {
                Some(ReplayMode::SameTransaction) => Some(HttpReplayCapability::SameTransaction),
                Some(ReplayMode::LateTransaction) => Some(HttpReplayCapability::LateTransaction),
                Some(ReplayMode::SeparateClaim) => Some(HttpReplayCapability::SeparateClaim),
                None => None,
            },
            forwarding: forwarding.to_vec(),
        }
    }
}
