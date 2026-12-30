use std::collections::BTreeMap;

use raddle::SubscriptionName;

use crate::{Connection, Error, TransportHealth};

const PROTOCOL: &str = "rabbitmq";

/// One explicitly enrolled connection. No broker address or credentials are exposed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct NamedTransportHealth<'a> {
    /// Application-selected logical name.
    pub name: &'a str,
    /// Transport protocol, independent of the connection's TLS setting.
    pub protocol: &'static str,
    /// Current connection state, not queue availability or sender admission.
    pub status: TransportHealth,
}

/// Optional RabbitMQ health checks. An empty set samples nothing. No connection
/// is discovered, opened or probed; the application owns connection shutdown.
#[derive(Default)]
pub struct TransportChecks {
    connections: BTreeMap<String, Connection>,
}

impl TransportChecks {
    /// Retains a shared handle under a unique, validated logical name.
    pub fn enroll(&mut self, name: &str, connection: &Connection) -> Result<(), Error> {
        SubscriptionName::try_new(name).map_err(|_| Error::Invalid("invalid transport name"))?;
        if self.connections.contains_key(name) {
            return Err(Error::Invalid("duplicate transport name"));
        }
        self.connections.insert(name.to_owned(), connection.clone());
        Ok(())
    }

    /// Samples just the requested connection, or none for an unknown name.
    pub fn by_name(&self, name: &str) -> Option<NamedTransportHealth<'_>> {
        let (name, connection) = self.connections.get_key_value(name)?;
        Some(sample(name, connection))
    }

    /// Samples enrolled `rabbitmq` connections in name order. Other protocols
    /// match nothing, even when a connection has that logical name.
    pub fn by_protocol(&self, protocol: &str) -> Vec<NamedTransportHealth<'_>> {
        if protocol != PROTOCOL {
            return Vec::new();
        }
        self.connections
            .iter()
            .map(|(name, connection)| sample(name, connection))
            .collect()
    }
}

fn sample<'a>(name: &'a str, connection: &Connection) -> NamedTransportHealth<'a> {
    NamedTransportHealth {
        name,
        protocol: PROTOCOL,
        status: connection.health(),
    }
}
