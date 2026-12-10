//! Wire projection for the ordinary Wolverine 6.62 Service Bus queue profile.

use azservicebus::{ServiceBusMessage, ServiceBusReceivedMessage};
use fe2o3_amqp_types::primitives::SimpleValue;
use raddle::wire::Envelope;
use raddle_serialization::wolverine::{
    DuplicateHeaderPolicy, WireTimestampMode, WolverineDecoded, WolverineEndpointBinding,
    WolverineError, WolverineMetadata,
};

use crate::publisher::MAX_BODY_BYTES;
use crate::receiver::parse_native_uuid;

const JSON: &str = "application/json";

pub(crate) fn encode(
    envelope: &Envelope,
    binding: &WolverineEndpointBinding,
) -> Result<ServiceBusMessage, WolverineError> {
    if envelope.dispatch().is_some() || envelope.headers().contains_key("session-id") {
        return Err(WolverineError::Unsupported);
    }
    let meta = WolverineMetadata {
        sent_at: Some(envelope.created_at()),
        accepted_content_types: vec![JSON.to_owned()],
        ..WolverineMetadata::default()
    };
    let (alias, media, body) = binding.encode_wire_parts(envelope, &meta, Some(JSON))?;
    if body.len() > MAX_BODY_BYTES {
        return Err(WolverineError::Limits);
    }

    let mut message = ServiceBusMessage::new(body);
    message
        .set_message_id(envelope.id().to_string())
        .map_err(|_| WolverineError::Malformed)?;
    message.set_correlation_id(envelope.correlation_id().map(|id| id.to_string()));
    message.set_subject(Some(alias));
    message.set_content_type(Some(media));
    let application_properties = message.application_properties_mut().get_or_insert_default();
    for (key, value) in meta.to_broker_headers(true)? {
        application_properties.insert(key, value.into());
    }
    Ok(message)
}

pub(crate) fn decode(
    message: &ServiceBusReceivedMessage,
    binding: &WolverineEndpointBinding,
    body: &[u8],
) -> Result<WolverineDecoded, WolverineError> {
    if body.len() > MAX_BODY_BYTES {
        return Err(WolverineError::Limits);
    }
    let is_ping = message.subject() == Some("ping");
    if !is_ping && (message.session_id().is_some() || message.content_type() != Some(JSON)) {
        return Err(WolverineError::Unsupported);
    }
    let application_properties = message
        .application_properties()
        .into_iter()
        .flat_map(|p| p.iter());
    let headers = application_properties.filter_map(|(key, value)| match value {
        SimpleValue::String(value) => Some((key.as_str(), value.as_str())),
        _ => None,
    });
    let mut meta = WolverineMetadata::from_wire_headers(
        headers,
        WireTimestampMode::Broker,
        DuplicateHeaderPolicy::RejectReserved,
        binding.limits(),
    )?;
    meta.id = message.message_id().as_deref().and_then(parse_native_uuid);
    meta.message_type = message.subject().map(str::to_owned);
    meta.content_type = message.content_type().map(str::to_owned);
    meta.correlation_id = message.correlation_id().map(std::borrow::Cow::into_owned);
    meta.group_id = None;
    binding.decode_wire_parts(meta, message.content_type(), body, None, None)
}
