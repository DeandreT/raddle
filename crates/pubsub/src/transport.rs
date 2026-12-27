use std::collections::BTreeMap;
use std::sync::Arc;

use raddle::SubscriptionName;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;

use crate::{PublishError, Publisher};

/// Confirmed publication through fixed application aliases and tenant-bound topics.
///
/// `MessageBus` supplies the verified tenant, and `OutboxWorker` supplies the
/// persisted tenant. No destination or credential is read from an envelope.
#[derive(Clone)]
pub struct PubsubTransport {
    routes: Arc<BTreeMap<String, Publisher>>,
}

impl PubsubTransport {
    /// Freezes up to 256 distinct destination aliases, each with a configured
    /// topic and credential. Performs no broker calls.
    pub fn new(
        routes: impl IntoIterator<Item = (String, Publisher)>,
    ) -> Result<Self, PublishError> {
        let mut configured = BTreeMap::new();
        for (alias, publisher) in routes {
            if configured.len() >= 256 || SubscriptionName::try_new(&alias).is_err() {
                return Err(PublishError::Invalid);
            }
            if configured.insert(alias, publisher).is_some() {
                return Err(PublishError::Invalid);
            }
        }
        if configured.is_empty() {
            return Err(PublishError::Invalid);
        }
        Ok(Self {
            routes: Arc::new(configured),
        })
    }

    pub(crate) fn binding(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<&Publisher, TransportError> {
        self.routes
            .get(destination)
            .filter(|publisher| tenant == Some(publisher.tenant()))
            .ok_or(TransportError::Rejected)
    }
}

impl Transport for PubsubTransport {
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        self.binding(destination, tenant).map(|_| ())
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        let publisher = self.binding(destination, tenant)?;
        publisher
            .publish(publisher.tenant(), envelope, None)
            .await
            .map(|_| ())
            .map_err(publish_transport_error)
    }
}

pub(crate) fn publish_transport_error(error: PublishError) -> TransportError {
    match error {
        PublishError::Invalid | PublishError::WrongTenant | PublishError::Rejected(_) => {
            TransportError::Rejected
        }
        PublishError::Unconfirmed(_) | PublishError::InvalidReceipt => TransportError::Transient,
    }
}
