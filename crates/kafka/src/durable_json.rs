use raddle::KafkaRecordCoordinates;
use raddle::wire::WireError;
use raddle_messaging::{BusError, ReceivingEndpoint};
use rdkafka::message::Message;
use uuid::Uuid;

use crate::{Error, ForeignScope, ListenerError, RawJson, Received, Receiver, Topic};

/// A strict foreign JSON mapper bound to one receiver and PostgreSQL inbox.
/// Rebind on reconnect with the same logical cluster name and subscription.
pub struct DurableJsonListener {
    topic: Topic,
    endpoint: ReceivingEndpoint,
    owner: Uuid,
    scope: ForeignScope,
    mapper: RawJson,
}

impl DurableJsonListener {
    /// Uses the endpoint's trusted tenant and the receiver's resolved group.
    /// Give independent clusters or recreated logs distinct stable names.
    pub fn new(
        receiver: &Receiver,
        cluster: &str,
        topic: Topic,
        endpoint: ReceivingEndpoint,
        mapper: RawJson,
    ) -> Result<Self, BusError> {
        let tenant = endpoint.durable_tenant()?;
        if receiver.live_tail {
            return Err(BusError::Invalid("durable JSON requires a stable group"));
        }
        let scope = ForeignScope::new(cluster, tenant, &receiver.group)
            .map_err(|_| BusError::Invalid("invalid Kafka foreign identity scope"))?;
        Ok(Self {
            topic,
            endpoint,
            owner: receiver.owner,
            scope,
            mapper,
        })
    }

    /// Checks local assignment immediately before inbox admission. The caller
    /// still owns offset settlement; a retained duplicate need not run again.
    pub async fn dispatch_current(&self, record: &Received) -> Result<(), ListenerError> {
        let message = record.message();
        if message.topic() != self.topic.as_str() {
            return Err(ListenerError::Topic);
        }
        if record.owner != self.owner {
            return Err(ListenerError::Record(Error::Stale));
        }
        record.validate().map_err(ListenerError::Record)?;
        let coordinates =
            KafkaRecordCoordinates::try_new(message.topic(), message.partition(), message.offset())
                .map_err(ListenerError::Decode)?;
        let envelope = self
            .mapper
            .decode_durable(record, &self.scope)
            .map_err(ListenerError::Mapping)?
            .ok_or(ListenerError::Decode(WireError::Invalid(
                "Kafka JSON record has no payload",
            )))?;
        record.check_assignment().map_err(ListenerError::Record)?;
        self.endpoint
            .dispatch_kafka(envelope, coordinates)
            .await
            .map_err(ListenerError::Dispatch)
    }
}
