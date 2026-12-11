//! Ordinary Wolverine 6.62 Pulsar payloads and envelope properties.

use std::sync::Arc;

use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::metadata::{DuplicateHeaderPolicy, WireTimestampMode};
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineError, WolverineMetadata,
};

use crate::{HeldMessage, Publisher};

/// An explicitly bound Wolverine envelope codec for a Pulsar application route.
#[derive(Clone)]
pub struct WolverinePulsarCodec(Arc<WolverineEndpointBinding>);

impl WolverinePulsarCodec {
    /// Use the configured application aliases, serializations and wire limits.
    pub fn new(binding: Arc<WolverineEndpointBinding>) -> Self {
        Self(binding)
    }

    /// Decode a held delivery without settling it or using properties as routing authority.
    pub fn decode(&self, delivery: &HeldMessage<'_>) -> Result<WolverineDecoded, WolverineError> {
        let message = delivery.native().map_err(|_| WolverineError::Limits)?;
        let metadata = WolverineMetadata::from_wire_headers(
            message
                .properties
                .iter()
                .map(|entry| (entry.key.as_str(), entry.value.as_str())),
            WireTimestampMode::Broker,
            DuplicateHeaderPolicy::RejectReserved,
            self.0.limits(),
        )?;
        self.0
            .decode_wire_parts(metadata, None, message.payload, None, None)
    }
}

/// A confirmed publisher for an explicitly configured Wolverine Pulsar topic.
pub struct WolverinePublisher {
    publisher: Arc<Publisher>,
    codec: WolverinePulsarCodec,
}

impl WolverinePublisher {
    /// Bind encoding to the ordinary publisher's fixed destination.
    pub fn new(publisher: Arc<Publisher>, codec: WolverinePulsarCodec) -> Self {
        Self { publisher, codec }
    }
}

impl Transport for WolverinePublisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        let mut metadata = WolverineMetadata {
            id: Some(envelope.id()),
            sent_at: Some(envelope.created_at()),
            correlation_id: envelope.correlation_id().map(|id| id.to_string()),
            parent_id: envelope.causation_id().map(|id| id.to_string()),
            accepted_content_types: vec!["application/json".into()],
            ..WolverineMetadata::default()
        };
        let (wire_type, media, body) = self
            .codec
            .0
            .encode_wire_parts(envelope, &metadata, None)
            .map_err(|_| TransportError::Rejected)?;
        metadata.message_type = Some(wire_type);
        metadata.content_type = Some(media);
        let properties = metadata
            .to_broker_headers(true)
            .map_err(|_| TransportError::Rejected)?
            .into_iter()
            .collect();
        self.publisher
            .publish_native(destination, &body, None, &properties)
            .await
    }
}
