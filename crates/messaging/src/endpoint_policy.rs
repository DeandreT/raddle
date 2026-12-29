//! Once-only configuration of frozen application bus endpoints.

use std::{sync::Arc, time::Duration};

use crate::{
    BusBuilder, BusError,
    bus::{Endpoint, validate_timeout},
};

/// The configured role of an application bus endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EndpointKind {
    /// Volatile inline, buffered or policy-managed local execution.
    Local,
    /// Durable receiving custody.
    Listener,
    /// Direct confirmed transport publication.
    Sender,
}

/// Information available to a bootstrap policy.
#[derive(Clone, Copy, Debug)]
pub struct EndpointDescription<'a> {
    /// Stable configured endpoint alias.
    pub name: &'a str,
    /// Runtime endpoint role.
    pub kind: EndpointKind,
    /// Whether native handler selection created this endpoint.
    pub convention_created: bool,
}

/// Selects an application endpoint for a once-only policy.
#[derive(Clone, Copy, Debug)]
pub enum EndpointSelection {
    /// All application endpoints.
    All,
    /// All application endpoints of the specified kind.
    Kind(EndpointKind),
    /// Endpoints generated during native handler selection.
    Convention,
}

/// A bounded deadline for one endpoint admission/dispatch.
#[derive(Clone, Copy, Debug)]
pub struct EndpointDeadline(pub(crate) Duration);

impl EndpointDeadline {
    /// Validates a deadline between one millisecond and one hour.
    pub fn new(timeout: Duration) -> Result<Self, BusError> {
        validate_timeout(timeout)?;
        Ok(Self(timeout))
    }
}

#[derive(Clone, Default)]
pub(crate) struct EndpointConfiguration {
    pub(crate) system: bool,
    pub(crate) convention_created: bool,
    pub(crate) deadline: Option<EndpointDeadline>,
    pub(crate) external_system: Option<raddle::SubscriptionName>,
}

type ChooseDeadline = dyn Fn(EndpointDescription<'_>) -> Option<EndpointDeadline> + Send + Sync;

#[derive(Clone)]
pub(crate) struct Policy {
    selection: EndpointSelection,
    apply: Arc<ChooseDeadline>,
}

impl BusBuilder {
    /// Adds an ordered bootstrap default. Later matching defaults win; explicit
    /// endpoint settings take precedence. System endpoints bypass every policy.
    pub fn endpoint_policy(
        &mut self,
        selection: EndpointSelection,
        apply: impl Fn(EndpointDescription<'_>) -> Option<EndpointDeadline> + Send + Sync + 'static,
    ) -> Result<(), BusError> {
        if self.endpoint_policies.len() >= 32 {
            return Err(BusError::Invalid("endpoint policy capacity exceeded"));
        }
        self.endpoint_policies.push(Policy {
            selection,
            apply: Arc::new(apply),
        });
        Ok(())
    }

    /// Assigns an explicit per-endpoint deadline, overriding startup defaults.
    pub fn endpoint_deadline(
        &mut self,
        name: &str,
        deadline: EndpointDeadline,
    ) -> Result<(), BusError> {
        let config = self
            .endpoint_configuration
            .get_mut(name)
            .ok_or(BusError::Invalid("unknown endpoint"))?;
        config.deadline = Some(deadline);
        Ok(())
    }

    /// Excludes an already registered system endpoint from application defaults.
    pub fn system_endpoint(&mut self, name: &str) -> Result<(), BusError> {
        let config = self
            .endpoint_configuration
            .get_mut(name)
            .ok_or(BusError::Invalid("unknown endpoint"))?;
        config.system = true;
        Ok(())
    }

    pub(crate) fn freeze_endpoint_policies(&mut self) {
        let policies = std::mem::take(&mut self.endpoint_policies);
        if policies.is_empty() {
            return;
        }
        for (name, config) in &mut self.endpoint_configuration {
            if config.system {
                continue;
            }
            let kind = match self.endpoints[name] {
                Endpoint::Local(_) | Endpoint::Policy(_) => EndpointKind::Local,
                Endpoint::Durable(_) => EndpointKind::Listener,
                Endpoint::Remote(_) => EndpointKind::Sender,
            };
            let description = EndpointDescription {
                name,
                kind,
                convention_created: config.convention_created,
            };
            let mut default = None;
            for policy in &policies {
                let selected = match policy.selection {
                    EndpointSelection::All => true,
                    EndpointSelection::Kind(selected) => selected == kind,
                    EndpointSelection::Convention => config.convention_created,
                };
                if selected && let Some(deadline) = (policy.apply)(description) {
                    default = Some(deadline);
                }
            }
            config.deadline = config.deadline.or(default);
        }
    }
}
