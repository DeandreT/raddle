//! Join real mounted HTTP triggers to verified native model roles offline.

use raddle_axum::native::{
    HttpEndpointDescriptor, HttpForwardingMode, HttpForwardingPhase, NativeApiBuilder,
};
use serde::Serialize;

use super::{Role, SliceReport, Snapshot};

/// One mounted HTTP variant joined to its registered native model role.
#[derive(Serialize)]
pub struct HttpTrigger<'a> {
    /// Stable ID used by the model and its specification bindings.
    pub slice: &'a str,
    /// Exact mounted route, method, response resource, and declared operations.
    pub endpoint: HttpEndpointDescriptor,
    /// Verified runtime role, including any distinct typed read model.
    pub registered: Snapshot<'a>,
}

/// Looks up one explicitly named endpoint and joins its mounted variants to a
/// checked command or query registration. Only an exact handler-phase Invoke
/// declaration for the role's input matches. Effects remain in the endpoint
/// metadata; they cannot create a trigger or become its response resource.
/// This reads prepared metadata without invoking a handler or opening I/O.
pub fn describe<'a>(
    api: &NativeApiBuilder,
    endpoint_name: &str,
    slice: &SliceReport<'a>,
) -> Vec<HttpTrigger<'a>> {
    let Some(registered) = &slice.registered else {
        return Vec::new();
    };
    let input = match registered.role {
        Role::Command { input } | Role::Query { input, .. } => input,
        Role::EventSubscriber { .. } => return Vec::new(),
    };
    let mut triggers: Vec<_> = api
        .endpoint_descriptors()
        .filter(|endpoint| {
            endpoint.name == endpoint_name
                && endpoint.forwarding.iter().any(|operation| {
                    operation.contract() == (input.name, input.version)
                        && operation.mode() == HttpForwardingMode::Invoke
                        && operation.phase() == HttpForwardingPhase::Handler
                })
        })
        .map(|endpoint| HttpTrigger {
            slice: slice.slice,
            endpoint,
            registered: Snapshot {
                module: registered.module,
                role: registered.role,
            },
        })
        .collect();
    triggers.sort_by(|left, right| {
        let left = &left.endpoint;
        let right = &right.endpoint;
        (&left.route, left.method, &left.version, &left.accepts).cmp(&(
            &right.route,
            right.method,
            &right.version,
            &right.accepts,
        ))
    });
    triggers
}
