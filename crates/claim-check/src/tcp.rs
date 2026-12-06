//! Explicit property and whole-envelope offload on the standard Raddle TCP transport.

mod properties;

use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::SubscriptionName;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use raddle_tcp::{Consumer, Delivery, Peer};
use serde::{Deserialize, Serialize};

use crate::{Error, Put, Store, Tenant, Token};

pub use properties::{Field, FieldFormat, Properties};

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
    threshold: Option<usize>,
    properties: Properties,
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
            threshold: Some(settings.threshold),
            properties: Properties::default(),
            retention,
        })
    }

    /// Installs explicit property rules. Whole-envelope threshold is applied
    /// after the configured fields are offloaded.
    pub fn with_properties(mut self, properties: Properties) -> Self {
        self.properties = properties;
        self
    }

    /// Leaves whole-envelope offload disabled; only selected properties are offloaded.
    pub fn without_threshold(mut self) -> Self {
        self.threshold = None;
        self
    }

    fn retains_until(&self, envelope: &Envelope) -> Result<chrono::DateTime<Utc>, TransportError> {
        envelope
            .created_at()
            .checked_add_signed(self.retention)
            .filter(|expires| expires.timestamp_millis() > Utc::now().timestamp_millis())
            .ok_or(TransportError::Rejected)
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
        if tenant != &self.tenant || destination != self.endpoint || is_carrier(envelope) {
            return Err(TransportError::Rejected);
        }
        envelope
            .validate(self.settings.original_limits)
            .map_err(|_| TransportError::Rejected)?;
        let original = envelope.to_vec().map_err(|_| TransportError::Rejected)?;
        let selected =
            properties::prepare(&self.properties, envelope, &original).map_err(send_error)?;
        let projected = if let Some(fields) = selected {
            let retain_until = self.retains_until(envelope)?;
            let carrier = fields
                .put(&*self.storage, &self.tenant, retain_until)
                .await
                .map_err(send_error)?;
            let wire = Envelope::with_identity(envelope.id(), envelope.created_at(), &carrier)
                .map_err(|_| TransportError::Rejected)?;
            Some((wire, retain_until))
        } else {
            None
        };
        let (wire, bytes, property_retention) = match &projected {
            Some((wire, retention)) => (
                wire,
                wire.to_vec().map_err(|_| TransportError::Rejected)?,
                Some(*retention),
            ),
            None => (envelope, original, None),
        };
        if self
            .threshold
            .is_none_or(|threshold| bytes.len() <= threshold)
        {
            if property_retention
                .is_some_and(|expiry| expiry.timestamp_millis() <= Utc::now().timestamp_millis())
            {
                return Err(TransportError::Rejected);
            }
            return self.sender.publish(destination, wire).await;
        }
        let retain_until = self.retains_until(envelope)?;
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

fn is_carrier(envelope: &Envelope) -> bool {
    matches!(
        envelope.contract(),
        Carrier::NAME | properties::Carrier::NAME
    )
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
    properties: Properties,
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
            properties: Properties::default(),
        }
    }

    /// Accepts property carriers only for these application-configured contracts.
    pub fn with_properties(mut self, properties: Properties) -> Self {
        self.properties = properties;
        self
    }

    async fn restore(&self, mut envelope: Envelope) -> Result<Envelope, Error>
    where
        S: Store,
    {
        let (id, created_at) = (envelope.id(), envelope.created_at());
        if envelope.contract() == Carrier::NAME {
            let Carrier { token } = envelope.decode::<Carrier>().map_err(|_| Error::Token)?;
            let payload = self.storage.load(&self.tenant, &token).await?;
            if payload.content_type != CONTENT_TYPE || token.reference_id()? != id {
                return Err(Error::Rejected);
            }
            envelope =
                Envelope::from_slice(&payload.bytes, self.limits).map_err(|_| Error::Corrupt)?;
        }
        if envelope.contract() == properties::Carrier::NAME {
            let carrier = envelope
                .decode::<properties::Carrier>()
                .map_err(|_| Error::Token)?;
            envelope = properties::restore(
                carrier,
                &self.properties,
                &*self.storage,
                &self.tenant,
                self.limits,
            )
            .await?;
        }
        if envelope.id() != id || envelope.created_at() != created_at || is_carrier(&envelope) {
            return Err(Error::Rejected);
        }
        Ok(envelope)
    }
}

impl<S: Store + 'static, C: Consumer> Consumer for Rehydrate<S, C> {
    async fn accept(&self, peer: Peer, received: Envelope) -> Delivery {
        match self.restore(received).await {
            Ok(envelope) => self.consumer.accept(peer, envelope).await,
            Err(Error::Missing | Error::Uncertain) => Delivery::Retry,
            Err(_) => Delivery::Rejected,
        }
    }
}
