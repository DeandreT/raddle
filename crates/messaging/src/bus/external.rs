use raddle::SubscriptionName;

use super::{BusBuilder, BusError, Endpoint, MessageBus};

impl BusBuilder {
    fn require_publisher(&self, alias: &str) -> Result<(), BusError> {
        #[cfg(feature = "testkit")]
        if self.publication_stub.is_some() {
            return Err(BusError::Invalid(
                "publication stub is not an external publisher",
            ));
        }
        match self.endpoints.get(alias) {
            Some(Endpoint::Remote(publisher)) if !publisher.discards() => Ok(()),
            _ => Err(BusError::Invalid("expected a registered remote publisher")),
        }
    }

    /// Names the external system for an existing outbound alias. This is
    /// diagnostic metadata only: it creates no routes and performs no I/O.
    pub fn external_system(&mut self, alias: &str, system: &str) -> Result<(), BusError> {
        self.require_publisher(alias)?;
        let system = SubscriptionName::try_new(system)
            .map_err(|_| BusError::Invalid("invalid external system name"))?;
        let config = self
            .endpoint_configuration
            .get_mut(alias)
            .ok_or(BusError::Invalid("unknown endpoint"))?;
        if config.external_system.is_some() {
            return Err(BusError::Invalid("external system already named"));
        }
        config.external_system = Some(system);
        Ok(())
    }
}

impl MessageBus {
    /// Reads an explicitly named remote publisher. `Ok(None)` means the
    /// publisher is unnamed. Missing, local, discard and stub aliases fail.
    pub fn publisher_system(&self, alias: &str) -> Result<Option<&str>, BusError> {
        self.0.require_publisher(alias)?;
        Ok(self.0.endpoint_configuration[alias]
            .external_system
            .as_ref()
            .map(SubscriptionName::as_str))
    }
}
