use std::collections::BTreeMap;

use raddle::SubscriptionName;

use crate::{Connection, Error};

/// Fixed named broker bindings for application configuration. Topic paths and
/// envelope metadata cannot retarget a configured connection.
pub struct Clients(BTreeMap<String, Connection>);

impl Clients {
    /// Registers up to 256 names for existing, independently configured connections.
    pub fn new(clients: Vec<(String, Connection)>) -> Result<Self, Error> {
        if clients.is_empty() || clients.len() > 256 {
            return Err(Error::Invalid("named connection count"));
        }
        let mut bindings = BTreeMap::new();
        for (name, connection) in clients {
            SubscriptionName::try_new(&name)
                .map_err(|_| Error::Invalid("invalid connection name"))?;
            if bindings.insert(name, connection).is_some() {
                return Err(Error::Invalid("duplicate connection name"));
            }
        }
        Ok(Self(bindings))
    }

    /// Selects an explicitly configured broker. There is no implicit fallback.
    pub fn get(&self, name: &str) -> Result<&Connection, Error> {
        self.0
            .get(name)
            .ok_or(Error::Invalid("unknown connection name"))
    }
}
