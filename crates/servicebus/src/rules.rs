//! AMQP rule management on an explicitly selected, existing subscription.

pub use azservicebus::administration::{
    CorrelationRuleFilter, FalseRuleFilter, RuleAction, RuleFilter, RuleProperties, SqlRuleAction,
    SqlRuleFilter, TrueRuleFilter,
};
pub use azservicebus::rule_manager::service_bus_rule_manager::CreateRuleFilter;

use azservicebus::ServiceBusRuleManager;

use crate::connection::SharedClient;
use crate::{Connection, Error};

/// Manages only rules on the subscription selected at construction.
pub struct RuleManager {
    inner: ServiceBusRuleManager,
    _connection: SharedClient,
}

impl RuleManager {
    pub(crate) async fn open(
        connection: &Connection,
        topic: &str,
        subscription: &str,
    ) -> Result<Self, Error> {
        crate::connection::validate_entity(topic)?;
        crate::connection::validate_entity(subscription)?;
        if subscription.contains('/') {
            return Err(Error::Invalid("subscription must be a single name"));
        }
        let mut guard = connection.client.lock().await;
        let client = guard.as_mut().ok_or(Error::Closed)?;
        let inner = Box::pin(client.create_rule_manager(topic, subscription))
            .await
            .map_err(|_| Error::Service)?;
        Ok(Self {
            inner,
            _connection: connection.client.clone(),
        })
    }

    /// Creates a rule with a provider-native filter and optional SQL action.
    /// Broker permissions, filter support, and existence are checked by the service.
    pub async fn create(
        &mut self,
        name: &str,
        filter: impl Into<CreateRuleFilter>,
    ) -> Result<(), Error> {
        validate_rule(name)?;
        Box::pin(self.inner.create_rule(name, filter))
            .await
            .map_err(|_| Error::Service)
    }

    /// Requests removal of the explicitly named rule, including `$Default`.
    pub async fn remove(&mut self, name: &str) -> Result<(), Error> {
        validate_rule(name)?;
        Box::pin(self.inner.delete_rule(name))
            .await
            .map_err(|_| Error::Service)
    }

    /// Lists one page of at most `limit` rules, with `limit` in `1..=100`.
    pub async fn list_page(
        &mut self,
        offset: u32,
        limit: u8,
    ) -> Result<Vec<RuleProperties>, Error> {
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid("rule page size must be 1..=100"));
        }
        let offset = i32::try_from(offset).map_err(|_| Error::Invalid("rule offset too large"))?;
        let rules = Box::pin(self.inner.get_rules_page(offset, i32::from(limit)))
            .await
            .map_err(|_| Error::Service)?;
        if rules.len() > usize::from(limit) {
            return Err(Error::Service);
        }
        Ok(rules)
    }

    /// Closes the subscription's management links.
    pub async fn close(self) -> Result<(), Error> {
        Box::pin(self.inner.dispose())
            .await
            .map_err(|_| Error::Service)
    }
}

fn validate_rule(name: &str) -> Result<(), Error> {
    if name.trim().is_empty()
        || name.encode_utf16().count() > 50
        || name.chars().any(char::is_control)
    {
        return Err(Error::Invalid("invalid rule name"));
    }
    Ok(())
}
