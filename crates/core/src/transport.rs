//! Backend contracts preserve acknowledged-delivery semantics without hiding protocols.

use std::future::Future;
use std::time::SystemTime;

use crate::wire::Envelope;

mod receive_idempotency;
pub use receive_idempotency::{
    ReceiveEndpointMode, ReceiveGuard, ReceiveIdempotency, ReceiveIdempotencyError,
    ReceiveSettlement,
};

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
    /// The transport confirmed that no route exists for this send.
    #[error("transport found no route")]
    Unroutable,
    /// The transport refused the envelope because it exceeds its size limit.
    #[error("transport message size limit exceeded")]
    Oversized,
}

/// A confirmed publisher. Success means broker acceptance, not consumer completion.
pub trait Transport: Send + Sync {
    /// Whether the adapter can project an absolute deadline to native
    /// per-message expiration.
    fn supports_expiration(&self) -> bool {
        false
    }

    /// Confirms publication with native expiry, or skips an already expired
    /// send. Adapters without native expiry refuse this operation.
    fn publish_expiring(
        &self,
        _destination: &str,
        _envelope: &Envelope,
        _expires_at: SystemTime,
    ) -> impl Future<Output = Result<(), TransportError>> + Send {
        std::future::ready(Err(TransportError::Rejected))
    }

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

    /// Checks whether the configured destination accepts the independently
    /// established tenant. This check performs no I/O or reservation.
    fn preflight_publish(
        &self,
        _destination: &str,
        _tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        Ok(())
    }

    /// Publishes using the tenant from trusted ingress or durable custody.
    /// `None` means no trusted tenant was supplied.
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
