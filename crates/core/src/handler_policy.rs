//! Ordered asynchronous application policies for native handler registration.

use std::any::TypeId;
use std::collections::HashSet;

use futures_util::future::BoxFuture;

use crate::{ExecutionContext, SubscriptionName};

/// The exact registered message and optional event subscription being executed.
#[derive(Clone, Copy)]
pub struct HandlerInvocation<'a> {
    /// Rust type name for diagnostics; it is not a wire identity.
    pub message: &'static str,
    /// An event subscriber's registered name, absent for requests.
    pub subscription: Option<&'a SubscriptionName>,
}

/// Cross-handler policy hooks. Typed `Pipeline` layers still own message
/// replacement and short-circuiting for an individual handler.
///
/// Hooks execute within normal admission. Entry order is global, family,
/// handler; exit order is reversed for a completed handler result. Dropping
/// an invocation cancels its remaining hooks and handler.
pub trait HandlerPolicy: Send + Sync {
    /// Runs before the next policy or the typed handler.
    fn enter<'a>(
        &'a self,
        _handler: HandlerInvocation<'a>,
        _context: ExecutionContext,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    /// Observes the typed handler's completed success or failure.
    fn exit<'a>(
        &'a self,
        _handler: HandlerInvocation<'a>,
        _context: ExecutionContext,
        _succeeded: bool,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

/// Explicit finite membership for a family policy. Match Rust types exactly.
#[derive(Default)]
pub struct PolicyFamily(HashSet<TypeId>);

impl PolicyFamily {
    /// Includes the given concrete request or event type.
    pub fn include<M: 'static>(mut self) -> Self {
        self.0.insert(TypeId::of::<M>());
        self
    }
}

pub(crate) enum PolicyScope {
    Global,
    Family(PolicyFamily),
    Request(TypeId),
    Subscriber(SubscriptionName),
}

struct Registration {
    name: SubscriptionName,
    scope: PolicyScope,
    policy: Box<dyn HandlerPolicy>,
}

#[derive(Default)]
pub(crate) struct HandlerPolicies {
    registrations: Vec<Registration>,
    pub(crate) system_requests: HashSet<TypeId>,
    pub(crate) system_subscribers: HashSet<SubscriptionName>,
}

impl HandlerPolicies {
    pub(crate) fn register(
        &mut self,
        name: SubscriptionName,
        scope: PolicyScope,
        policy: impl HandlerPolicy + 'static,
    ) -> Result<(), crate::RegistrationError> {
        if self.registrations.iter().any(|entry| entry.name == name) {
            return Err(crate::RegistrationError::DuplicatePolicy { name });
        }
        self.registrations.push(Registration {
            name,
            scope,
            policy: Box::new(policy),
        });
        Ok(())
    }

    pub(crate) fn freeze(mut self) -> Self {
        self.registrations.sort_by_key(|entry| match &entry.scope {
            PolicyScope::Global => 0,
            PolicyScope::Family(_) => 1,
            PolicyScope::Request(_) | PolicyScope::Subscriber(_) => 2,
        });
        self
    }

    pub(crate) async fn run<F, T, E>(
        &self,
        message: TypeId,
        handler: HandlerInvocation<'_>,
        context: ExecutionContext,
        action: F,
    ) -> Result<T, E>
    where
        F: Future<Output = Result<T, E>>,
    {
        if handler.subscription.map_or_else(
            || self.system_requests.contains(&message),
            |name| self.system_subscribers.contains(name),
        ) {
            return action.await;
        }
        let selected = self
            .registrations
            .iter()
            .filter(|entry| match &entry.scope {
                PolicyScope::Global => true,
                PolicyScope::Family(family) => family.0.contains(&message),
                PolicyScope::Request(request) => {
                    handler.subscription.is_none() && *request == message
                }
                PolicyScope::Subscriber(name) => handler.subscription == Some(name),
            });
        for entry in selected.clone() {
            entry.policy.enter(handler, context).await;
        }
        let result = action.await;
        for entry in selected.rev() {
            entry.policy.exit(handler, context, result.is_ok()).await;
        }
        result
    }
}
