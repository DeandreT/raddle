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

/// A concrete logical topic, separate from an endpoint alias or broker address.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Topic(crate::SubscriptionName);

impl Topic {
    /// Validates a lowercase name of at most 128 ASCII bytes with nonempty
    /// dot-separated segments. Binding wildcards are not topic names.
    pub fn try_new(name: &str) -> Result<Self, TopicError> {
        let name = crate::SubscriptionName::try_new(name).map_err(|_| TopicError::InvalidTopic)?;
        if name.as_str().split('.').any(str::is_empty) {
            return Err(TopicError::InvalidTopic);
        }
        Ok(Self(name))
    }

    /// The logical name to project within a configured topic endpoint.
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

/// A topic publication refused before broker I/O.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum TopicError {
    /// This endpoint has no configured topic publication capability.
    #[error("endpoint does not support topic publication")]
    Unsupported,
    /// The topic is not a concrete destination accepted by the endpoint.
    #[error("invalid topic for endpoint")]
    InvalidTopic,
    /// The endpoint cannot honor the supplied per-message delivery overrides.
    #[error("endpoint does not support the requested topic delivery overrides")]
    UnsupportedDeliveryOverrides,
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

    /// Whether an expiring scoped send can distinguish confirmation from a
    /// skipped send. Ordinary `publish_expiring` permits silent expiry.
    fn supports_confirmed_expiration(&self) -> bool {
        false
    }

    /// Honor the trusted tenant and absolute deadline. Only an actual
    /// confirmation may return success, including when expiry races the send.
    fn publish_scoped_expiring_confirmed(
        &self,
        _destination: &str,
        _tenant: &str,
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

    /// Checks the request publisher's per-alias codec for explicit native RPC.
    /// `None` means legacy framing. Transports without selectable body codecs
    /// have no additional check. Wrappers should delegate to their publisher.
    /// This must not encode, reserve capacity or perform I/O.
    fn preflight_rpc_codec(
        &self,
        _destination: &str,
        _request: &Envelope,
        _selected_media: Option<&str>,
    ) -> Result<(), TransportError> {
        Ok(())
    }

    /// Checks the alias, concrete topic and requested overrides without I/O.
    /// Topic support is independent of ordinary named publication.
    fn preflight_topic(
        &self,
        _destination: &str,
        _topic: &Topic,
        _envelope: &Envelope,
        _expires_at: Option<SystemTime>,
    ) -> Result<(), TopicError> {
        Err(TopicError::Unsupported)
    }

    /// Confirms publication to a topic within the configured alias's transport
    /// scope, using the independently trusted tenant. If an absolute expiration
    /// is supported, an already expired delivery is skipped. There is no
    /// fallback to ordinary publication when the topic or override is unsupported.
    fn publish_topic(
        &self,
        _destination: &str,
        _topic: &Topic,
        _tenant: &str,
        _envelope: &Envelope,
        _expires_at: Option<SystemTime>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send {
        std::future::ready(Err(TransportError::Rejected))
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
