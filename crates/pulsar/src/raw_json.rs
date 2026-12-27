use std::collections::{BTreeMap, BTreeSet};

use chrono::DateTime;
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata, WireError, WireMessage};
use uuid::{Uuid, uuid};

use crate::{HeldMessage, ReplayMessageId};

// Stable namespace of the pinned Pulsar foreign-message fallback.
const NAMESPACE: Uuid = uuid!("8f3c2b1e-5d4a-4c6b-9e7f-1a2b3c4d5e6f");

/// Projects foreign JSON into an application-selected canonical contract.
/// The configured cluster and tenant are never read from message properties.
pub struct RawJson {
    cluster: String,
    tenant: Option<String>,
    properties: BTreeSet<String>,
}

impl RawJson {
    /// Configures the identity scope and exact application property allowlist.
    /// Use stable labels across restarts and a new label for a replaced cluster.
    /// Identity, routing, authorization, and delivery-policy properties cannot
    /// be allowlisted.
    pub fn new(
        cluster: &str,
        tenant: Option<&str>,
        properties: impl IntoIterator<Item = String>,
    ) -> Result<Self, WireError> {
        if std::iter::once(cluster).chain(tenant).any(|label| {
            label.is_empty() || label.len() > 1024 || label.chars().any(char::is_control)
        }) {
            return Err(WireError::Invalid("Pulsar identity scope"));
        }
        let mut allowed = BTreeSet::new();
        let max_properties = EnvelopeLimits::default().max_headers;
        for property in properties.into_iter().take(max_properties + 1) {
            if property.is_empty()
                || property.len() > 64
                || !property
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
                || reserved(&property)
                || !allowed.insert(property)
            {
                return Err(WireError::Invalid("Pulsar property allowlist"));
            }
        }
        if allowed.len() > max_properties {
            return Err(WireError::Invalid("Pulsar property allowlist"));
        }
        Ok(Self {
            cluster: cluster.to_owned(),
            tenant: tenant.map(str::to_owned),
            properties: allowed,
        })
    }

    /// Converts the held delivery without settling it. Without an explicitly
    /// trusted ID, the stable fallback includes the actual subscription, topic
    /// and native position. The partition key and identity-like properties
    /// are never promoted to dispatch metadata.
    pub fn decode<T: WireMessage>(
        &self,
        delivery: &HeldMessage<'_>,
        trusted_id: Option<Uuid>,
    ) -> Result<Envelope, WireError> {
        let native = delivery.native()?;
        let body: T = serde_json::from_slice(native.payload)?;
        let id = trusted_id.unwrap_or_else(|| {
            self.id_for(
                delivery.subscription(),
                delivery.topic(),
                delivery.message_id(),
            )
        });
        let timestamp = i64::try_from(delivery.publish_time_millis())
            .ok()
            .and_then(DateTime::from_timestamp_millis)
            .ok_or(WireError::Invalid("Pulsar publish time"))?;
        let mut headers = BTreeMap::new();
        for property in native.properties {
            if self.properties.contains(&property.key)
                && headers
                    .insert(property.key.clone(), property.value.clone())
                    .is_some()
            {
                return Err(WireError::Invalid("duplicate Pulsar property"));
            }
        }
        Envelope::from_parts(
            EnvelopeMetadata {
                id,
                contract: T::NAME.to_owned(),
                version: T::VERSION,
                created_at: timestamp,
                correlation_id: None,
                causation_id: None,
                headers,
            },
            serde_json::to_value(body)?,
            EnvelopeLimits::default(),
        )
    }

    fn id_for(&self, subscription: &str, topic: &str, position: ReplayMessageId) -> Uuid {
        let labels = [
            self.cluster.as_str(),
            self.tenant.as_deref().unwrap_or_default(),
            subscription,
            topic,
        ];
        let mut name = Vec::new();
        for label in labels {
            name.extend((label.len() as u32).to_be_bytes());
            name.extend(label.as_bytes());
        }
        name.extend(position.ledger_id.to_be_bytes());
        name.extend(position.entry_id.to_be_bytes());
        name.extend(position.partition.unwrap_or(u32::MAX).to_be_bytes());
        name.extend(position.batch_index.unwrap_or(u32::MAX).to_be_bytes());
        Uuid::new_v5(&NAMESPACE, &name)
    }
}

fn reserved(name: &str) -> bool {
    let name: String = name.chars().filter(|&character| character != '-').collect();
    name.starts_with("raddle")
        || name.starts_with("wolverine")
        || matches!(
            name.as_str(),
            "id" | "messageid"
                | "tenant"
                | "tenantid"
                | "correlationid"
                | "causationid"
                | "saga"
                | "sagaid"
                | "groupid"
                | "authorization"
                | "trustedsource"
                | "protocolversion"
                | "attempts"
                | "reconsumetimes"
        )
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn name_based_ids_match_the_pinned_pulsar_coordinates() {
        let mapper = RawJson::new("pulsar", None, []).unwrap();
        let topic = "persistent://public/default/orders";
        let position = ReplayMessageId {
            ledger_id: 10,
            entry_id: 42,
            partition: None,
            batch_index: None,
        };
        let calculate = |position| mapper.id_for("orders-subscription", topic, position);
        assert_eq!(
            calculate(position),
            uuid!("85aa2676-5cde-5116-85ed-17a55301f70f")
        );
        assert_eq!(
            calculate(ReplayMessageId {
                partition: Some(3),
                batch_index: Some(5),
                ..position
            }),
            uuid!("6e240567-60e6-5978-a755-30ac8540a485")
        );
    }
}
