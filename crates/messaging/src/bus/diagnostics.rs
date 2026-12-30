//! Offline snapshots of the application bus configuration.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use raddle_policies::{Plan, PolicySet};
use serde::Serialize;

use super::{BusBuilder, BusError, Endpoint, MessageBus};
use crate::QueueMode;
use crate::routing::{
    ExplainedRoute, Key, MessageRole, RoutingConfig, RoutingError, SourceOptions,
};

mod configured;
pub use configured::BusConfiguration;

/// Stable qualified wire contract and its exact schema version.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ContractIdentity {
    /// Fully qualified wire name.
    pub name: String,
    /// Exact wire version.
    pub version: u32,
}

impl From<&Key> for ContractIdentity {
    fn from((name, version): &Key) -> Self {
        Self {
            name: name.clone(),
            version: *version,
        }
    }
}

/// The result of freezing an invalid candidate. No bus was created.
#[derive(Debug, thiserror::Error, Serialize)]
#[error("routing candidate rejected: {reason}")]
pub struct RejectedRouting {
    /// A safe startup refusal code, independent of error display or payloads.
    pub reason: &'static str,
    /// Contracts considered by the rejected build, in wire-identity order.
    pub candidates: Vec<ContractIdentity>,
}

impl BusBuilder {
    /// Runs the same freeze operation as [`Self::build_routed`], retaining
    /// candidate identities if it fails. The returned report is already
    /// frozen; serializing it does not re-run routing sources or predicates.
    pub fn build_routed_inspected(
        self,
        config: RoutingConfig,
    ) -> Result<MessageBus, RejectedRouting> {
        let candidates: BTreeSet<_> = self
            .routes
            .keys()
            .chain(config.messages.keys())
            .map(ContractIdentity::from)
            .collect();
        self.build_routed(config).map_err(|error| {
            let reason = match error {
                BusError::Routing(RoutingError::Callback) => "source_callback_failed",
                BusError::Routing(RoutingError::Invalid("source returned an unknown endpoint")) => {
                    "unknown_endpoint"
                }
                BusError::Routing(RoutingError::Invalid(
                    "receiving target has no concrete handler",
                )) => "missing_handler",
                BusError::Routing(RoutingError::Invalid("late unbound receiving target")) => {
                    "unbound_receiver"
                }
                _ => "invalid_routing",
            };
            RejectedRouting {
                reason,
                candidates: candidates.into_iter().collect(),
            }
        })
    }
}

/// Routing stage without application-supplied description text.
#[derive(Debug, Serialize)]
pub struct SourceDecision {
    source: String,
    skipped: bool,
    options: SourceOptions,
    contributions: usize,
    blocking: usize,
}

/// A registered contract, its concrete receivers and frozen publication plan.
#[derive(Debug, Serialize)]
pub struct ContractDescription {
    /// Exact wire identity.
    pub identity: ContractIdentity,
    /// Declared use, if registered through native routing metadata.
    pub declared_role: Option<MessageRole>,
    /// Receivers whose registration is visible to this bus.
    pub handlers: Vec<String>,
    /// Evaluated, stopped and skipped stages in order.
    pub sources: Vec<SourceDecision>,
    /// Routes actually used for publication.
    pub routes: Vec<ExplainedRoute>,
    /// Configured invocation route aliases.
    pub invocation: Vec<String>,
}

/// One configured endpoint alias and its available capabilities.
#[derive(Debug, Serialize)]
pub struct EndpointDescription {
    /// Application alias, not a connection address.
    pub alias: String,
    /// Receiving, durable admission or remote publication mode.
    pub mode: &'static str,
    /// Rules for registered policy-managed handlers, if this endpoint owns them.
    pub policy: Option<PolicyQueueDescription>,
}

/// Which immutable policies the registered queue will consider.
#[derive(Clone, Debug, Serialize)]
pub struct PolicyQueueDescription {
    capacity: usize,
    attempt_timeout: Duration,
    handlers: Vec<PolicyHandlerDescription>,
}

#[derive(Clone, Debug, Serialize)]
struct PolicyHandlerDescription {
    identity: ContractIdentity,
    rules: Vec<AppliedRule>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    terminal_filters: Vec<&'static str>,
}

#[derive(Clone, Debug, Serialize)]
struct AppliedRule {
    scope: &'static str,
    plan: Plan,
}

impl PolicyQueueDescription {
    pub(crate) fn new<'a>(
        capacity: usize,
        attempt_timeout: Duration,
        endpoint: &str,
        handlers: impl Iterator<Item = &'a Key>,
        policies: &PolicySet,
    ) -> Self {
        Self {
            capacity,
            attempt_timeout,
            handlers: handlers
                .map(|key| PolicyHandlerDescription {
                    identity: key.into(),
                    rules: policies
                        .handling_rules(endpoint, &key.0)
                        .map(|(scope, rule)| AppliedRule {
                            scope,
                            plan: rule.plan.clone(),
                        })
                        .collect(),
                    terminal_filters: policies
                        .terminal_filters(&key.0)
                        .map(|(scope, _)| scope)
                        .collect(),
                })
                .collect(),
        }
    }
}

/// An immutable metadata-only view of the configured message bus.
#[derive(Debug, Serialize)]
pub struct BusDescription {
    /// All registered contracts in wire-identity order, including publish-only.
    pub contracts: Vec<ContractDescription>,
    /// Configured endpoints in alias order.
    pub endpoints: Vec<EndpointDescription>,
    /// Default invocation timeout; per-handler overrides are separate.
    pub default_timeout: Duration,
    /// Whether the bus has an enabled remote invocation adapter.
    pub remote_invocation: bool,
}

/// A contract selector did not choose exactly one registered entry.
#[derive(Debug, thiserror::Error, Serialize)]
#[serde(tag = "status", content = "candidates", rename_all = "snake_case")]
pub enum ContractLookupError {
    /// No registered entry has the requested name and version.
    #[error("no registered contract matches")]
    Unknown,
    /// The short or versionless name matches more than one entry.
    #[error("contract name is ambiguous")]
    Ambiguous(Vec<ContractIdentity>),
}

impl BusDescription {
    /// Finds a fully qualified name or a final dotted segment, optionally with
    /// `@version`. A short name never chooses arbitrarily among matches.
    pub fn lookup(&self, query: &str) -> Result<&ContractDescription, ContractLookupError> {
        let (name, version) = match query.rsplit_once('@') {
            Some((name, version)) => (
                name,
                Some(
                    version
                        .parse::<u32>()
                        .map_err(|_| ContractLookupError::Unknown)?,
                ),
            ),
            None => (query, None),
        };
        let mut matches = self.contracts.iter().filter(|entry| {
            let identity = &entry.identity;
            (identity.name == name
                || (!name.contains('.') && identity.name.rsplit('.').next() == Some(name)))
                && version.is_none_or(|version| identity.version == version)
        });
        let first = matches.next().ok_or(ContractLookupError::Unknown)?;
        let Some(second) = matches.next() else {
            return Ok(first);
        };
        Err(ContractLookupError::Ambiguous(
            [first, second]
                .into_iter()
                .chain(matches)
                .map(|entry| entry.identity.clone())
                .collect(),
        ))
    }
}

mod handlers;
pub use handlers::{
    HandlerEvidence, HandlerExplanation, HandlerLookupError, HandlerMatch, HandlerRegistration,
    MatchedEndpoint,
};

impl MessageBus {
    /// Describes the actual frozen bus without contacting providers or calling
    /// routing sources, policy filters or handlers. Provider connection settings
    /// and free-form source description text are omitted.
    pub fn describe(&self) -> BusDescription {
        let mut handlers = BTreeMap::<Key, BTreeSet<String>>::new();
        let local = self.0.handlers.keys().map(|(alias, key)| (alias, key));
        for (alias, key) in local.chain(self.0.selected_durable.iter()) {
            handlers
                .entry(key.clone())
                .or_default()
                .insert(alias.clone());
        }
        let endpoints = self
            .0
            .endpoints
            .iter()
            .map(|(alias, endpoint)| {
                let (mode, policy) = match endpoint {
                    Endpoint::Local(queue) => (
                        match queue.mode() {
                            QueueMode::Inline => "inline",
                            QueueMode::Buffered => "buffered",
                        },
                        None,
                    ),
                    Endpoint::Durable(_) => ("postgres_durable", None),
                    Endpoint::Remote(_) => ("remote", None),
                    Endpoint::Policy(queue) => {
                        for handler in &queue.diagnostics.handlers {
                            let identity = &handler.identity;
                            handlers
                                .entry((identity.name.clone(), identity.version))
                                .or_default()
                                .insert(alias.clone());
                        }
                        ("volatile_policy", Some(queue.diagnostics.as_ref().clone()))
                    }
                };
                EndpointDescription {
                    alias: alias.clone(),
                    mode,
                    policy,
                }
            })
            .collect();
        let keys: BTreeSet<_> = self
            .routing_plans()
            .map(|plan| (plan.contract.clone(), plan.version))
            .chain(handlers.keys().cloned())
            .collect();
        let contracts = keys
            .iter()
            .map(|key| {
                let plan = self.0.resolver.explain(key);
                ContractDescription {
                    identity: key.into(),
                    declared_role: self.0.resolver.declared_role(key),
                    handlers: handlers
                        .remove(key)
                        .unwrap_or_default()
                        .into_iter()
                        .collect(),
                    sources: plan
                        .steps
                        .into_iter()
                        .map(|step| SourceDecision {
                            source: step.source,
                            skipped: step.skipped,
                            options: step.options,
                            contributions: step.contributions,
                            blocking: step.blocking,
                        })
                        .collect(),
                    routes: plan.routes,
                    invocation: plan.invocation,
                }
            })
            .collect();
        BusDescription {
            contracts,
            endpoints,
            default_timeout: self.0.timeout,
            remote_invocation: self.0.allow_remote && self.0.remote.is_some(),
        }
    }
}
