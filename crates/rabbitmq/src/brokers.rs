use std::collections::{BTreeMap, BTreeSet};
use std::time::SystemTime;

use raddle::SubscriptionName;
use raddle::transport::{Topic, TopicError, Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};

use crate::{Connection, Error, Publisher, Route, Topology};

/// Frozen application names for shared connections. The application owns shutdown.
pub struct BrokerRegistry {
    connections: BTreeMap<String, Connection>,
}

/// Broker selection for one endpoint, independent of other endpoints in the registry.
pub enum BrokerScope<'a> {
    /// Always use this broker, including for tenant-scoped sends.
    Named(&'a str),
    /// Match exact trusted tenant IDs to registered broker names.
    Tenants {
        /// Unique tenant IDs. Multiple tenants can explicitly share a broker.
        bindings: &'a [(&'a str, &'a str)],
        /// Use this broker for missing or unknown tenants only. `None` rejects them.
        default: Option<&'a str>,
    },
}

impl BrokerRegistry {
    /// Rejects empty registries and invalid or duplicate logical names.
    pub fn new<'a>(
        brokers: impl IntoIterator<Item = (&'a str, &'a Connection)>,
    ) -> Result<Self, Error> {
        let mut connections = BTreeMap::new();
        for (name, connection) in brokers {
            SubscriptionName::try_new(name).map_err(|_| Error::Invalid("invalid broker name"))?;
            if connections
                .insert(name.to_owned(), connection.clone())
                .is_some()
            {
                return Err(Error::Invalid("duplicate broker name"));
            }
        }
        if connections.is_empty() {
            return Err(Error::Invalid("empty broker registry"));
        }
        Ok(Self { connections })
    }

    /// Opens one confirmed channel per selected broker for the same topic route.
    /// Declare the topology separately on each broker. The result owns its bindings.
    pub async fn topic_publisher(
        &self,
        scope: BrokerScope<'_>,
        topology: &Topology,
        route: Route,
    ) -> Result<BrokerPublisher, Error> {
        let bindings = bindings(scope)?;
        let names: BTreeSet<_> = bindings
            .tenants
            .values()
            .chain(bindings.default.iter())
            .collect();
        if names
            .iter()
            .any(|name| !self.connections.contains_key(*name))
        {
            return Err(Error::Invalid("unknown broker name"));
        }
        let mut publishers = BTreeMap::new();
        for name in names {
            let publisher = self.connections[name]
                .topic_publisher(topology, route.clone())
                .await?;
            publishers.insert(name.clone(), publisher);
        }
        Ok(BrokerPublisher {
            alias: route.alias,
            publishers,
            bindings,
            selector: None,
        })
    }
}

struct Bindings {
    tenants: BTreeMap<String, String>,
    default: Option<String>,
}

impl Bindings {
    fn broker(&self, tenant: Option<&str>) -> Result<&str, TransportError> {
        tenant
            .and_then(|id| self.tenants.get(id))
            .or(self.default.as_ref())
            .map(String::as_str)
            .ok_or(TransportError::Rejected)
    }
}

fn bindings(scope: BrokerScope<'_>) -> Result<Bindings, Error> {
    let mut tenants = BTreeMap::new();
    let default = match scope {
        BrokerScope::Named(name) => Some(name),
        BrokerScope::Tenants { bindings, default } => {
            if bindings.is_empty() {
                return Err(Error::Invalid("empty tenant bindings"));
            }
            for &(tenant, name) in bindings {
                if tenant.is_empty() || tenant.len() > 128 {
                    return Err(Error::Invalid("invalid tenant"));
                }
                if tenants.insert(tenant.to_owned(), name.to_owned()).is_some() {
                    return Err(Error::Invalid("duplicate tenant"));
                }
            }
            default
        }
    };
    Ok(Bindings {
        tenants,
        default: default.map(str::to_owned),
    })
}

type Selector = dyn Fn(&Envelope) -> Result<Topic, TransportError> + Send + Sync;

/// A confirmed topic endpoint. Only the trusted scope selects the connection.
pub struct BrokerPublisher {
    alias: String,
    publishers: BTreeMap<String, Publisher>,
    bindings: Bindings,
    selector: Option<Box<Selector>>,
}

impl BrokerPublisher {
    /// Use a deterministic, side-effect-free key selector for ordinary sends of `M`.
    /// Other contracts are rejected. Explicit topic sends retain their supplied key.
    #[must_use]
    pub fn with_topic<M: WireMessage>(mut self, select: fn(&M) -> Topic) -> Self {
        self.selector = Some(Box::new(move |envelope| {
            let message = envelope
                .decode::<M>()
                .map_err(|_| TransportError::Rejected)?;
            Ok(select(&message))
        }));
        self
    }

    fn resolve(&self, alias: &str, tenant: Option<&str>) -> Result<&Publisher, TransportError> {
        if alias != self.alias {
            return Err(TransportError::Rejected);
        }
        self.publishers
            .get(self.bindings.broker(tenant)?)
            .ok_or(TransportError::Rejected)
    }
}

impl Transport for BrokerPublisher {
    fn preflight_publish(&self, alias: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        self.resolve(alias, tenant).map(|_| ())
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
        let publisher = self.resolve(alias, tenant)?;
        if let Some(select) = &self.selector {
            let topic = select(envelope)?;
            // Selection is complete; the underlying single-broker publisher ignores tenant.
            publisher
                .publish_topic(alias, &topic, tenant.unwrap_or_default(), envelope, None)
                .await
        } else {
            publisher.publish(alias, envelope).await
        }
    }

    fn preflight_topic(
        &self,
        alias: &str,
        topic: &Topic,
        envelope: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> Result<(), TopicError> {
        // Every publisher was built with the same topology and route.
        self.publishers
            .values()
            .next()
            .ok_or(TopicError::Unsupported)?
            .preflight_topic(alias, topic, envelope, expires_at)
    }

    async fn publish_topic(
        &self,
        alias: &str,
        topic: &Topic,
        tenant: &str,
        envelope: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> Result<(), TransportError> {
        self.resolve(alias, Some(tenant))?
            .publish_topic(alias, topic, tenant, envelope, expires_at)
            .await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn tenant_bindings_are_exact_and_endpoint_scoped() {
        let scope = |bindings| BrokerScope::Tenants {
            bindings,
            default: Some("shared"),
        };
        assert!(bindings(scope(&[])).is_err());
        assert!(bindings(scope(&[("", "east")])).is_err());
        assert!(bindings(scope(&[("a", "east"), ("a", "west")])).is_err());
        let map = bindings(scope(&[("A", "east"), ("a", "west")])).unwrap();
        assert_eq!(map.broker(Some("A")), Ok("east"));
        assert_eq!(map.broker(Some("a")), Ok("west"));
        assert_eq!(map.broker(Some("east")), Ok("shared"));
        assert_eq!(map.broker(None), Ok("shared"));
        let global = bindings(BrokerScope::Named("east")).unwrap();
        assert_eq!(global.broker(Some("a")), Ok("east"));
        let required = bindings(BrokerScope::Tenants {
            bindings: &[("A", "east")],
            default: None,
        })
        .unwrap();
        assert_eq!(required.broker(Some("a")), Err(TransportError::Rejected));
        assert_eq!(required.broker(None), Err(TransportError::Rejected));
    }
}
