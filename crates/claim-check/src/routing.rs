//! Whole-envelope claim checks for durable broker custody.
//!
//! A sender publishes the prepared envelope through its ordinary transport.
//! The receiver persists the carrier before acknowledging broker custody.
//! Rehydrate in the registered worker, so retry and dead-letter replay retain
//! the original store key and do not depend on current endpoint policy.

use std::{
    collections::{BTreeMap, btree_map::Entry},
    future::Future,
    pin::Pin,
    time::Duration,
};

use chrono::{TimeDelta, Utc};
use raddle::{
    SubscriptionName,
    wire::{Codecs, Envelope, EnvelopeLimits, WireMessage},
};
use serde::{Deserialize, Serialize};

use crate::{Error, Payload, Put, Store, Tenant, Token};

const MIME: &str = "application/vnd.raddle.envelope+json";
const MAX_ENVELOPE: usize = 64 * 1024 * 1024;

/// The actual durable inbox envelope body used when offloading. Register this
/// wire type for the job and restore from its enclosing original envelope.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutedCarrier {
    store: String,
    token: Token,
}

impl WireMessage for RoutedCarrier {
    const NAME: &'static str = "raddle.claim-check.routed";
    const VERSION: u32 = 1;
}

impl RoutedCarrier {
    /// The persisted routing hint, not tenant authorization or proof of a valid token.
    pub fn store_key(&self) -> &str {
        &self.store
    }
}

/// Selects the payload store and retention for new publications from an endpoint.
pub struct EnvelopeRoute {
    store: SubscriptionName,
    threshold: usize,
    limits: EnvelopeLimits,
    retention: TimeDelta,
}

impl EnvelopeRoute {
    /// Validates a new endpoint route. The threshold is measured on canonical
    /// envelope bytes. Retention is measured from the original creation time.
    pub fn new(
        store: SubscriptionName,
        threshold: usize,
        limits: EnvelopeLimits,
        retention: Duration,
    ) -> Result<Self, Error> {
        let retention = TimeDelta::from_std(retention).map_err(|_| Error::Invalid)?;
        if threshold == 0
            || threshold > limits.max_bytes
            || limits.max_bytes > MAX_ENVELOPE
            || retention < TimeDelta::seconds(1)
            || retention > TimeDelta::days(3650)
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            store,
            threshold,
            limits,
            retention,
        })
    }
}

type Operation<'a, T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>;

trait PayloadStore: Send + Sync {
    fn write<'a>(&'a self, tenant: &'a Tenant, put: Put<'a>) -> Operation<'a, Token>;
    fn read<'a>(&'a self, tenant: &'a Tenant, token: &'a Token) -> Operation<'a, Payload>;
}

impl<S: Store> PayloadStore for S {
    fn write<'a>(&'a self, tenant: &'a Tenant, put: Put<'a>) -> Operation<'a, Token> {
        Box::pin(Store::put(self, tenant, put))
    }

    fn read<'a>(&'a self, tenant: &'a Tenant, token: &'a Token) -> Operation<'a, Payload> {
        Box::pin(Store::load(self, tenant, token))
    }
}

/// Application-authorized payload stores of one trusted tenant. Keep the old
/// key and its original store authority registered for as long as durable
/// carriers can retry or replay. The carrier never supplies tenant authority.
pub struct ClaimRoutes {
    tenant: Tenant,
    stores: BTreeMap<SubscriptionName, Box<dyn PayloadStore>>,
}

impl ClaimRoutes {
    /// Opens an empty local table of allowed store routes, without I/O.
    pub fn new(tenant: Tenant) -> Self {
        Self {
            tenant,
            stores: BTreeMap::new(),
        }
    }

    /// Installs a store by stable key. Duplicate registration retains the old binding.
    pub fn register<S: Store + 'static>(
        &mut self,
        key: SubscriptionName,
        store: S,
    ) -> Result<(), Error> {
        match self.stores.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(Box::new(store));
                Ok(())
            }
            Entry::Occupied(_) => Err(Error::Invalid),
        }
    }

    /// Prepares a new envelope or carrier for ordinary confirmed publication.
    /// Retrying the same original on the same route writes the same immutable
    /// object; do not remove it after an uncertain transport confirmation.
    pub async fn prepare(
        &self,
        route: &EnvelopeRoute,
        original: &Envelope,
    ) -> Result<Envelope, Error> {
        if original.contract() == RoutedCarrier::NAME {
            return Err(Error::Invalid);
        }
        let store = self.stores.get(&route.store).ok_or(Error::Invalid)?;
        original
            .validate(route.limits)
            .map_err(|_| Error::Invalid)?;
        let bytes = original.to_vec().map_err(|_| Error::Invalid)?;
        if bytes.len() <= route.threshold {
            return Ok(original.clone());
        }
        let retain_until = original
            .created_at()
            .checked_add_signed(route.retention)
            .filter(|deadline| deadline.timestamp_millis() > Utc::now().timestamp_millis())
            .ok_or(Error::Expired)?;
        let token = store
            .write(
                &self.tenant,
                Put {
                    id: original.id(),
                    bytes: &bytes,
                    content_type: MIME,
                    retain_until,
                },
            )
            .await?;
        if token.expiry_ms()? != retain_until.timestamp_millis()
            || token.reference_id()? != original.id()
        {
            return Err(Error::Token);
        }
        if retain_until.timestamp_millis() <= Utc::now().timestamp_millis() {
            return Err(Error::Expired);
        }
        let carrier = RoutedCarrier {
            store: route.store.as_str().into(),
            token,
        };
        Envelope::with_identity(original.id(), original.created_at(), &carrier)
            .map_err(|_| Error::Invalid)
    }

    /// Authenticates a durable carrier with the store selected when it was
    /// published. No endpoint configuration, tenant from the envelope, or
    /// fallback store is consulted. A missing configured store is retryable.
    pub async fn restore(
        &self,
        carrier: &Envelope,
        limits: EnvelopeLimits,
    ) -> Result<Envelope, Error> {
        if limits.max_bytes > MAX_ENVELOPE {
            return Err(Error::Invalid);
        }
        if carrier.contract() != RoutedCarrier::NAME {
            carrier.validate(limits).map_err(|_| Error::Invalid)?;
            return Ok(carrier.clone());
        }
        let decoded = Codecs::default()
            .decode::<RoutedCarrier>(carrier)
            .map_err(|_| Error::Token)?;
        let key = SubscriptionName::try_new(&decoded.store).map_err(|_| Error::Token)?;
        let store = self.stores.get(&key).ok_or(Error::Missing)?;
        let payload = store.read(&self.tenant, &decoded.token).await?;
        if payload.content_type != MIME || decoded.token.reference_id()? != carrier.id() {
            return Err(Error::Corrupt);
        }
        let original = Envelope::from_slice(&payload.bytes, limits).map_err(|_| Error::Corrupt)?;
        if original.id() != carrier.id()
            || original.created_at() != carrier.created_at()
            || original.contract() == RoutedCarrier::NAME
        {
            return Err(Error::Corrupt);
        }
        Ok(original)
    }
}
