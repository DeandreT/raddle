use crate::wire::WireError;

/// The position reported by the Kafka consumer for one input record.
///
/// These values describe a delivery. They convey no source, tenant or routing
/// authority, and are not part of the application's wire envelope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KafkaRecordCoordinates {
    topic: String,
    partition: i32,
    offset: i64,
}

impl KafkaRecordCoordinates {
    /// Builds coordinates supplied by a Kafka ingress adapter.
    pub fn try_new(
        topic: impl Into<String>,
        partition: i32,
        offset: i64,
    ) -> Result<Self, WireError> {
        let topic = topic.into();
        if topic.is_empty() || topic.len() > 249 || partition < 0 || offset < 0 {
            return Err(WireError::Invalid("invalid Kafka record coordinates"));
        }
        Ok(Self {
            topic,
            partition,
            offset,
        })
    }

    /// Broker topic name.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Broker partition ID.
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Record offset within its partition.
    pub fn offset(&self) -> i64 {
        self.offset
    }
}
