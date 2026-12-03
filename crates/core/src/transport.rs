//! Backend contracts preserve acknowledged-delivery semantics without hiding protocols.

use std::future::Future;

use crate::wire::Envelope;

/// A transport send failure classification; no payload or credential is included.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum TransportError {
    /// Safe to retry; a send may already have been accepted.
    #[error("transport outcome is transient or uncertain")]
    Transient,
    /// The destination or message is permanently invalid.
    #[error("transport refused the destination or message")]
    Rejected,
}

/// A confirmed publisher. Success means broker acceptance, not consumer completion.
pub trait Transport: Send + Sync {
    /// Checks whether this exact envelope's native dispatch metadata can be
    /// preserved and projected at the configured destination. This is a
    /// side-effect-free admission check, not a broker send or custody promise.
    /// Absent an implementation, dispatch-bearing envelopes are refused.
    fn preflight_dispatch(
        &self,
        _destination: &str,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        envelope
            .require_legacy_dispatch()
            .map_err(|_| TransportError::Rejected)
    }

    /// Checks whether the configured destination can safely publish under the
    /// independently established tenant. Must be side-effect-free: no I/O,
    /// custody, or reservation. `None` means no trusted tenant was supplied.
    /// Tenant-neutral transports may use the default acceptance.
    fn preflight_publish(
        &self,
        _destination: &str,
        _tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        Ok(())
    }

    /// Publishes with the tenant from authenticated ingress or durable custody.
    /// Credential-bound transports must recheck it here before publication.
    /// The default preserves the ordinary publish behavior for neutral transports.
    fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> impl Future<Output = Result<(), TransportError>> + Send {
        async move {
            self.preflight_publish(destination, tenant)?;
            self.publish(destination, envelope).await
        }
    }

    /// Publishes to an application-configured endpoint alias, never an untrusted URI.
    fn publish(
        &self,
        destination: &str,
        envelope: &Envelope,
    ) -> impl Future<Output = Result<(), TransportError>> + Send;
}
