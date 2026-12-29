use serde::Serialize;

use super::{BusDescription, ContractIdentity, MessageRole, PolicyQueueDescription};

/// The most specific alias match available across the entire snapshot.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HandlerMatch {
    /// The complete alias matched.
    Exact,
    /// The last dotted component matched.
    Short,
    /// The query appeared within the alias.
    Contains,
}

/// What the frozen bus can establish about an endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HandlerEvidence {
    /// One or more receiving registrations are visible.
    Registered,
    /// PostgreSQL custody is configured; a separate worker may own the handler.
    AdmissionOnly,
    /// The endpoint exists without a visible receiving registration.
    EndpointOnly,
}

/// An exact receiving registration, independent of publication routes.
#[derive(Debug, Serialize)]
pub struct HandlerRegistration<'a> {
    /// Wire name and version accepted at this endpoint.
    pub identity: &'a ContractIdentity,
    /// Declared routing metadata, if present.
    pub declared_role: Option<MessageRole>,
}

/// One matched alias and its visible registrations in wire-identity order.
#[derive(Debug, Serialize)]
pub struct MatchedEndpoint<'a> {
    /// Complete configured endpoint alias.
    pub alias: &'a str,
    /// Frozen dispatch or admission mode.
    pub mode: &'static str,
    /// Scope of the visible registration evidence.
    pub evidence: HandlerEvidence,
    /// Concrete contracts, excluding publication-only routes.
    pub handlers: Vec<HandlerRegistration<'a>>,
    /// Frozen queue settings and plans keyed by handler identity.
    pub policy: Option<&'a PolicyQueueDescription>,
}

/// All matching endpoints at the winning precedence, ordered by alias.
#[derive(Debug, Serialize)]
pub struct HandlerExplanation<'a> {
    /// How the alias query matched.
    pub match_kind: HandlerMatch,
    /// Every match, including aliases with no visible handler.
    pub matches: Vec<MatchedEndpoint<'a>>,
}

/// The alias query did not identify a configured endpoint.
#[derive(Debug, thiserror::Error, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum HandlerLookupError {
    /// No alias matched, or the query was empty.
    #[error("no configured handler endpoint matches")]
    Unknown,
}

impl BusDescription {
    /// Searches configured aliases case-sensitively, preferring full names,
    /// then final dotted components, then substrings. Only the frozen bus's
    /// receiving registrations count; a route alone cannot prove a handler.
    pub fn explain_handlers(
        &self,
        query: &str,
    ) -> Result<HandlerExplanation<'_>, HandlerLookupError> {
        if query.is_empty() {
            return Err(HandlerLookupError::Unknown);
        }
        let classify = |alias: &str| {
            if alias == query {
                Some(HandlerMatch::Exact)
            } else if alias.rsplit('.').next() == Some(query) {
                Some(HandlerMatch::Short)
            } else {
                alias.contains(query).then_some(HandlerMatch::Contains)
            }
        };
        let match_kind = self
            .endpoints
            .iter()
            .filter_map(|endpoint| classify(&endpoint.alias))
            .min()
            .ok_or(HandlerLookupError::Unknown)?;
        let mut matches = Vec::new();
        for endpoint in &self.endpoints {
            if classify(&endpoint.alias) != Some(match_kind) {
                continue;
            }
            let mut handlers: Vec<_> = self
                .contracts
                .iter()
                .filter(|contract| contract.handlers.contains(&endpoint.alias))
                .map(|contract| HandlerRegistration {
                    identity: &contract.identity,
                    declared_role: contract.declared_role,
                })
                .collect();
            handlers.sort_unstable_by_key(|handler| handler.identity);
            let evidence = if !handlers.is_empty() {
                HandlerEvidence::Registered
            } else if endpoint.mode == "postgres_durable" {
                HandlerEvidence::AdmissionOnly
            } else {
                HandlerEvidence::EndpointOnly
            };
            matches.push(MatchedEndpoint {
                alias: &endpoint.alias,
                mode: endpoint.mode,
                evidence,
                handlers,
                policy: endpoint.policy.as_ref(),
            });
        }
        matches.sort_unstable_by_key(|endpoint| endpoint.alias);
        Ok(HandlerExplanation {
            match_kind,
            matches,
        })
    }
}
