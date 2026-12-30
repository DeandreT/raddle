//! Explicit, trusted tenant routing for ordinary one-way Standard queues.

use std::collections::BTreeMap;
use std::sync::Arc;

use aws_sdk_sqs::Client;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use uuid::Uuid;

use crate::{
    Error, Publisher, Queue, QueueName, ReceiveSettings, Receiver, Route, Timing, Topology,
};

/// A preprovisioned Standard queue resolved with its own named client.
/// Authenticate the client and authorize its tenant at configuration time.
#[derive(Clone)]
pub struct StandardBinding {
    tenant: String,
    client_name: String,
    client: Client,
    queue: Queue,
    timing: Timing,
}

impl StandardBinding {
    /// Resolve once, before publication. No caller-supplied queue URL or global cache.
    pub async fn resolve(
        tenant: &str,
        client_name: &str,
        client: Client,
        name: &QueueName,
        timing: Timing,
    ) -> Result<Self, Error> {
        if name.is_fifo()
            || [tenant, client_name]
                .iter()
                .any(|s| s.is_empty() || s.len() > 128)
        {
            return Err(Error::Configuration);
        }
        let queue = Topology::new(client.clone(), timing)
            .resolve(name, None)
            .await?;
        Ok(Self {
            tenant: tenant.into(),
            client_name: client_name.into(),
            client,
            queue,
            timing,
        })
    }

    /// Trusted inbound tenant for the application's authenticated origin.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Stable configured client identity, independent of received metadata.
    pub fn client_name(&self) -> &str {
        &self.client_name
    }

    /// Create a receiver on this binding. Native fallback IDs include the client,
    /// tenant and resolved queue. Canonical envelopes retain their original IDs.
    pub fn receiver(&self, mut settings: ReceiveSettings) -> Result<Receiver, Error> {
        if settings.identity_scope.is_some() {
            return Err(Error::Configuration);
        }
        settings.identity_scope = Some(binding_scope(
            &self.client_name,
            &self.tenant,
            self.queue.url(),
        ));
        Receiver::new(self.client.clone(), self.queue.clone(), settings)
    }
}

fn binding_scope(client: &str, tenant: &str, url: &str) -> String {
    let broker = Uuid::new_v5(&Uuid::NAMESPACE_URL, client.as_bytes());
    let tenant = Uuid::new_v5(&broker, tenant.as_bytes());
    Uuid::new_v5(&tenant, url.as_bytes()).to_string()
}

/// Policy for an unknown trusted selector. Rust deliberately treats both `None`
/// and `Some("")` as unmatched; this makes no assumption about CLR null lookup.
#[derive(Clone, Debug)]
pub enum UnmatchedTenant {
    /// Reject before sending.
    Required,
    /// Use this explicitly configured binding's tenant key.
    Default(String),
    /// Skip without delivery. The confirmed transport reports `Unroutable`.
    Ignore,
}

/// Side-effect-free selection. Ignored is distinct from broker acceptance.
pub enum TenantSelection<'a> {
    /// The configured tenant and client selected for this alias.
    Bound(&'a StandardBinding),
    /// No matching tenant and ignore policy; no request will be made.
    Ignored,
}

/// One alias with independent per-tenant Standard queue bindings.
///
/// Register this transport for that alias alone. [`Self::select`] exposes
/// [`TenantSelection::Ignored`] without I/O. Since `Transport` success promises
/// broker acceptance, a `MessageBus` send instead returns
/// `BusError::Transport(TransportError::Unroutable)` for that decision.
/// Invalid aliases and one-way RPC attempts are rejected, never redirected.
#[derive(Clone)]
pub struct StandardPublisher {
    alias: String,
    routes: Arc<BTreeMap<String, (StandardBinding, Publisher)>>,
    unmatched: UnmatchedTenant,
}

impl StandardPublisher {
    /// Configure a canonical one-way route. Duplicate tenants are ambiguous.
    pub fn new(
        alias: &str,
        bindings: impl IntoIterator<Item = StandardBinding>,
        unmatched: UnmatchedTenant,
    ) -> Result<Self, Error> {
        let mut routes = BTreeMap::new();
        for b in bindings {
            let publisher = Publisher::new(
                b.client.clone(),
                BTreeMap::from([(alias.to_owned(), Route::new(b.queue.clone()))]),
                b.timing,
            )?;
            if routes.insert(b.tenant.clone(), (b, publisher)).is_some() {
                return Err(Error::Configuration);
            }
        }
        if routes.is_empty()
            || matches!(&unmatched, UnmatchedTenant::Default(key) if !routes.contains_key(key))
        {
            return Err(Error::Configuration);
        }
        Ok(Self {
            alias: alias.into(),
            routes: Arc::new(routes),
            unmatched,
        })
    }

    /// Inspect the same trusted routing decision used by preflight and send.
    pub fn select(
        &self,
        alias: &str,
        tenant: Option<&str>,
    ) -> Result<TenantSelection<'_>, TransportError> {
        if alias != self.alias {
            return Err(TransportError::Rejected);
        }
        if let Some((binding, _)) = tenant.and_then(|t| self.routes.get(t)) {
            return Ok(TenantSelection::Bound(binding));
        }
        match &self.unmatched {
            UnmatchedTenant::Required => Err(TransportError::Rejected),
            UnmatchedTenant::Ignore => Ok(TenantSelection::Ignored),
            UnmatchedTenant::Default(key) => Ok(TenantSelection::Bound(&self.routes[key].0)),
        }
    }

    fn publisher(&self, alias: &str, tenant: Option<&str>) -> Result<&Publisher, TransportError> {
        match self.select(alias, tenant)? {
            TenantSelection::Bound(binding) => Ok(&self.routes[binding.tenant()].1),
            TenantSelection::Ignored => Err(TransportError::Unroutable),
        }
    }
}

impl Transport for StandardPublisher {
    fn preflight_publish(&self, alias: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        self.publisher(alias, tenant).map(|_| ())
    }

    fn preflight_dispatch(&self, alias: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if alias != self.alias
            || [
                "raddle-reply-to",
                "raddle-request-token",
                "raddle-reply-mode",
            ]
            .iter()
            .any(|key| envelope.headers().contains_key(*key))
        {
            return Err(TransportError::Rejected);
        }
        envelope
            .require_legacy_dispatch()
            .map_err(|_| TransportError::Rejected)
    }

    async fn publish(&self, alias: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.publish_scoped(alias, None, envelope).await
    }

    async fn publish_scoped(
        &self,
        alias: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.preflight_dispatch(alias, envelope)?;
        let publisher = self.publisher(alias, tenant)?;
        publisher.publish(alias, envelope).await
    }
}

#[cfg(test)]
mod tests {
    use super::binding_scope;

    #[test]
    fn fallback_scope_separates_client_tenant_and_queue() {
        let a = binding_scope("east", "a", "https://example.org/1/orders");
        assert_eq!(
            a,
            binding_scope("east", "a", "https://example.org/1/orders")
        );
        assert_ne!(
            a,
            binding_scope("west", "a", "https://example.org/1/orders")
        );
        assert_ne!(
            a,
            binding_scope("east", "b", "https://example.org/1/orders")
        );
        assert_ne!(
            a,
            binding_scope("east", "a", "https://example.org/2/orders")
        );
    }
}
