//! Explicit whole-envelope offload on the standard Raddle TCP transport.

use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::SubscriptionName;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use raddle_tcp::{Consumer, Delivery, Peer};
use serde::{Deserialize, Serialize};

use crate::{Error, Put, Store, Tenant, Token};

const CONTENT_TYPE: &str = "application/vnd.raddle.envelope+json";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Carrier {
    token: Token,
}

impl WireMessage for Carrier {
    const NAME: &'static str = "raddle.claim-check.tcp";
    const VERSION: u32 = 1;
}

/// Whole-envelope offload settings on the sending endpoint.
#[derive(Clone, Copy)]
pub struct Settings {
    /// Offload when the canonical envelope encoding exceeds this many bytes.
    /// Set below the normal TCP frame budget, allowing for framing overhead.
    pub threshold: usize,
    /// Maximum canonical envelope size/headers before offloading.
    pub original_limits: EnvelopeLimits,
    /// Retention measured from the original creation time. Cover outbox delays,
    /// transport retries, and the application's dead-letter replay window.
    pub retention: Duration,
}

/// One explicitly configured Raddle TCP route with automatic whole-body offload.
/// The generic `Transport` method refuses it because that boundary has no trusted origin.
pub struct Publisher<S> {
    sender: raddle_tcp::Publisher,
    endpoint: String,
    storage: Arc<S>,
    tenant: Tenant,
    settings: Settings,
    retention: TimeDelta,
}

impl<S: Store> Publisher<S> {
    /// Wraps the normal native TCP publisher for one exact configured endpoint.
    pub fn new(
        sender: raddle_tcp::Publisher,
        endpoint: impl Into<String>,
        storage: Arc<S>,
        tenant: Tenant,
        settings: Settings,
    ) -> Result<Self, Error> {
        let endpoint = endpoint.into();
        let retention = TimeDelta::from_std(settings.retention).map_err(|_| Error::Invalid)?;
        if SubscriptionName::try_new(&endpoint).is_err()
            || settings.threshold == 0
            || settings.threshold > settings.original_limits.max_bytes
            || settings.original_limits.max_bytes > 64 * 1024 * 1024
            || retention < TimeDelta::seconds(1)
            || retention > TimeDelta::days(3650)
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            sender,
            endpoint,
            storage,
            tenant,
            settings,
            retention,
        })
    }
    /// Publishes for a tenant extracted from the application's authenticated
    /// origin. `Tenant` validates spelling only; callers must authenticate and
    /// authorize before calling. An alias, envelope or header supplies no scope.
    pub async fn publish_scoped(
        &self,
        tenant: &Tenant,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        if tenant != &self.tenant
            || destination != self.endpoint
            || envelope.contract() == Carrier::NAME
        {
            return Err(TransportError::Rejected);
        }
        envelope
            .validate(self.settings.original_limits)
            .map_err(|_| TransportError::Rejected)?;
        let bytes = envelope.to_vec().map_err(|_| TransportError::Rejected)?;
        if bytes.len() <= self.settings.threshold {
            return self.sender.publish(destination, envelope).await;
        }
        let retain_until = envelope
            .created_at()
            .checked_add_signed(self.retention)
            .filter(|expires| expires.timestamp_millis() > Utc::now().timestamp_millis())
            .ok_or(TransportError::Rejected)?;
        let token = self
            .storage
            .put(
                &self.tenant,
                Put {
                    id: envelope.id(),
                    bytes: &bytes,
                    content_type: CONTENT_TYPE,
                    retain_until,
                },
            )
            .await
            .map_err(send_error)?;
        let persisted_expiry = token.expiry_ms().map_err(send_error)?;
        if persisted_expiry != retain_until.timestamp_millis() {
            return Err(TransportError::Rejected);
        }
        let carrier =
            Envelope::with_identity(envelope.id(), envelope.created_at(), &Carrier { token })
                .map_err(|_| TransportError::Rejected)?;
        if persisted_expiry <= Utc::now().timestamp_millis() {
            return Err(TransportError::Rejected);
        }
        // The TCP attempt may have reached custody even if we never observe
        // its reply. Never compensate by deleting a possibly referenced object.
        self.sender.publish(destination, &carrier).await
    }
}

impl<S: Store> Transport for Publisher<S> {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }
}

fn send_error(error: Error) -> TransportError {
    match error {
        Error::Invalid | Error::Token | Error::Corrupt | Error::Rejected | Error::Expired => {
            TransportError::Rejected
        }
        Error::Missing | Error::Uncertain => TransportError::Transient,
    }
}

/// Receives canonical carriers on a native TCP listener and restores them before
/// calling the actual custody consumer. Tenant authority is supplied at setup.
pub struct Rehydrate<S, C> {
    storage: Arc<S>,
    tenant: Tenant,
    limits: EnvelopeLimits,
    consumer: C,
}

impl<S, C> Rehydrate<S, C> {
    /// Requires an independently authorized tenant for the listener.
    /// Native TCP itself does not authenticate network peers.
    pub fn new(storage: Arc<S>, tenant: Tenant, limits: EnvelopeLimits, consumer: C) -> Self {
        Self {
            storage,
            tenant,
            limits,
            consumer,
        }
    }
}

impl<S: Store + 'static, C: Consumer> Consumer for Rehydrate<S, C> {
    async fn accept(&self, peer: Peer, received: Envelope) -> Delivery {
        if received.contract() != Carrier::NAME {
            return self.consumer.accept(peer, received).await;
        }
        let Ok(Carrier { token }) = received.decode::<Carrier>() else {
            return Delivery::Rejected;
        };
        let payload = match self.storage.load(&self.tenant, &token).await {
            Ok(payload) => payload,
            Err(Error::Missing | Error::Uncertain) => return Delivery::Retry,
            Err(_) => return Delivery::Rejected,
        };
        if payload.content_type != CONTENT_TYPE {
            return Delivery::Rejected;
        }
        let Ok(envelope) = Envelope::from_slice(&payload.bytes, self.limits) else {
            return Delivery::Rejected;
        };
        if envelope.id() != received.id()
            || envelope.created_at() != received.created_at()
            || envelope.contract() == Carrier::NAME
        {
            return Delivery::Rejected;
        }
        self.consumer.accept(peer, envelope).await
    }
}
