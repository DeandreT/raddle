//! Wire projection for the ordinary Wolverine 6.62 Service Bus queue profile.

use azservicebus::{ServiceBusMessage, ServiceBusReceivedMessage};
use fe2o3_amqp_types::messaging::MessageAnnotations;
use fe2o3_amqp_types::messaging::annotations::AnnotationKey;
use fe2o3_amqp_types::primitives::SimpleValue;
use raddle::grouping::GroupId;
use raddle::wire::Envelope;
use raddle_serialization::wolverine::{
    DuplicateHeaderPolicy, PING_MESSAGE_TYPE, WireTimestampMode, WolverineDecoded,
    WolverineEndpointBinding, WolverineError, WolverineMetadata,
};

use crate::publisher::MAX_BODY_BYTES;
use crate::receiver::{parse_native_uuid, valid_session_id};

#[derive(Clone, Copy)]
pub(crate) enum Scope {
    Queue,
    Session,
    Other,
}

// Source::Queue accepts hierarchical paths. Do not treat a subscription
// address spelled as a queue path as a primary queue.
pub(crate) fn ordinary_path(path: &str) -> bool {
    !path
        .split('/')
        .skip(1)
        .any(|part| part.eq_ignore_ascii_case("subscriptions"))
}

const JSON: &str = "application/json";
const PING_MEDIA: &str = "wolverine/ping";

fn routing_marker(key: &str) -> bool {
    [
        "session-id",
        "group-id",
        "partition-key",
        "x-opt-partition-key",
        "x-opt-via-partition-key",
    ]
    .iter()
    .any(|marker| key.eq_ignore_ascii_case(marker))
}

pub(crate) fn encode(
    envelope: &Envelope,
    binding: &WolverineEndpointBinding,
    group: Option<&GroupId>,
) -> Result<ServiceBusMessage, WolverineError> {
    if envelope.dispatch().is_some()
        || envelope.headers().contains_key("session-id")
        || (group.is_some() && envelope.headers().keys().any(|key| routing_marker(key)))
    {
        return Err(WolverineError::Unsupported);
    }
    let meta = WolverineMetadata {
        sent_at: Some(envelope.created_at()),
        parent_id: envelope.causation_id().map(|id| id.to_string()),
        accepted_content_types: vec![JSON.to_owned()],
        ..WolverineMetadata::default()
    };
    let (alias, media, body) = binding.encode_wire_parts(envelope, &meta, Some(JSON))?;
    if body.len() > MAX_BODY_BYTES {
        return Err(WolverineError::Limits);
    }

    let mut message = ServiceBusMessage::new(body);
    if let Some(group) = group {
        message
            .set_session_id(Some(group.as_str().to_owned()))
            .map_err(|_| WolverineError::Malformed)?;
    }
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
    scope: Scope,
    body: &[u8],
) -> Result<WolverineDecoded, WolverineError> {
    if body.len() > MAX_BODY_BYTES {
        return Err(WolverineError::Limits);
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
    // Inspect presence, including non-string annotations, without asking the
    // SDK to cast an untrusted partition annotation to a string.
    let partitioned = message
        .raw_amqp_message()
        .message_annotations
        .as_ref()
        .is_some_and(has_partition_marker);
    decode_ordinary(
        binding,
        meta,
        scope,
        message.session_id(),
        partitioned,
        body,
    )
}

fn has_partition_marker(annotations: &MessageAnnotations) -> bool {
    ["x-opt-partition-key", "x-opt-via-partition-key"]
        .into_iter()
        .any(|key| annotations.get(&key as &dyn AnnotationKey).is_some())
}

fn decode_ordinary(
    binding: &WolverineEndpointBinding,
    mut meta: WolverineMetadata,
    scope: Scope,
    group: Option<&str>,
    partitioned: bool,
    body: &[u8],
) -> Result<WolverineDecoded, WolverineError> {
    match (meta.message_type.as_deref(), meta.content_type.as_deref()) {
        (Some(PING_MESSAGE_TYPE), Some(PING_MEDIA)) => {}
        // The shared binding recognizes either ping subject before inspecting
        // media. Do not let an incomplete ASB control shape bypass this boundary.
        (Some(PING_MESSAGE_TYPE | "ping"), _) => return Err(WolverineError::Unsupported),
        (_, Some(media)) if !matches!(scope, Scope::Session) => {
            if let Some(id) = group {
                if !matches!(scope, Scope::Queue) || partitioned {
                    return Err(WolverineError::Unsupported);
                }
                if !valid_session_id(id) {
                    return Err(WolverineError::Malformed);
                }
            }
            // Select the JSON essence; the binding normalizes the original
            // native ContentType and remains responsible for decoding the body.
            let essence = media.split_once(';').map_or(media, |(essence, _)| essence);
            if !essence.trim().eq_ignore_ascii_case(JSON) {
                return Err(WolverineError::Unsupported);
            }
        }
        _ => return Err(WolverineError::Unsupported),
    }
    // Loose application properties do not grant native grouping or routing
    // authority on the ordinary, non-session profile.
    meta.group_id = None;
    meta.partition_key = None;
    meta.foreign_headers.retain(|key, _| !routing_marker(key));
    let mut decoded = binding.decode_wire_parts(meta, None, body, None, None)?;
    // The shared binding can project foreign groups into Dispatch by default.
    // Restore only the native value, after canonical envelope construction.
    if let WolverineDecoded::Message(application) = &mut decoded {
        application.metadata.group_id = group.map(str::to_owned);
    }
    Ok(decoded)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use raddle::wire::WireMessage;
    use raddle_serialization::wolverine::{
        ReplyUriAllowlist, WolverineAliasRegistry, WolverineControlKind, WolverineLimits,
    };
    use raddle_serialization::{EndpointCodecs, Limits, Registry};
    use serde::{Deserialize, Serialize};
    use uuid::Uuid;

    use super::*;

    #[derive(Debug, PartialEq, Deserialize, Serialize)]
    struct Reading {
        sequence: u32,
    }

    impl WireMessage for Reading {
        const NAME: &'static str = "test.servicebus-reading";
        const VERSION: u32 = 1;
    }

    const BODY: &[u8] = br#"{"sequence":42}"#;
    const READING_TYPE: &str = "interop.put-reading.V1";

    fn binding() -> WolverineEndpointBinding {
        let mut registry = Registry::default();
        registry.json::<Reading>().unwrap();
        let mut aliases = WolverineAliasRegistry::default();
        aliases
            .register_identity::<Reading>("interop.put-reading", 1)
            .unwrap();
        WolverineEndpointBinding::new(
            Arc::new(aliases),
            Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default()).unwrap()),
            WolverineLimits::default(),
            Arc::new(ReplyUriAllowlist::new()),
        )
        .unwrap()
    }

    #[test]
    fn ordinary_projection_uses_only_typed_trace_fields() {
        let binding = binding();
        let plain = Envelope::encode(&Reading { sequence: 42 })
            .unwrap()
            .with_header("parent-id".into(), "untrusted".into())
            .unwrap()
            .with_header("correlation-id".into(), "untrusted".into())
            .unwrap();
        let message = encode(&plain, &binding, None).unwrap();
        assert!(message.correlation_id().is_none());
        assert!(
            !message
                .application_properties()
                .unwrap()
                .contains_key("parent-id")
        );
        let correlation = Uuid::from_u128(2);
        let parent = Uuid::from_u128(3);
        let traced = plain.correlated(correlation, parent).unwrap();
        let message = encode(&traced, &binding, None).unwrap();
        assert_eq!(message.message_id().unwrap(), traced.id().to_string());
        assert_eq!(message.correlation_id().unwrap(), correlation.to_string());
        let properties = message.application_properties().unwrap();
        assert_eq!(
            properties.get("parent-id"),
            Some(&SimpleValue::String(parent.to_string()))
        );
        assert!(!properties.contains_key("correlation-id"));
        let session = traced
            .with_header("session-id".into(), "group".into())
            .unwrap();
        assert!(matches!(
            encode(&session, &binding, None),
            Err(WolverineError::Unsupported)
        ));
    }

    fn reading(media: Option<&str>) -> WolverineMetadata {
        WolverineMetadata {
            id: Some(Uuid::from_u128(1)),
            sent_at: Some(chrono::DateTime::UNIX_EPOCH),
            message_type: Some(READING_TYPE.to_owned()),
            content_type: media.map(str::to_owned),
            correlation_id: Some("foreign-correlation".to_owned()),
            ..WolverineMetadata::default()
        }
    }

    #[test]
    fn loose_group_and_partition_are_not_native_dispatch() {
        let binding = binding();
        let mut meta = reading(Some(JSON));
        let loose = WolverineMetadata::from_wire_headers(
            [("group-id", "loose-group"), ("partition-key", "route-hint")],
            WireTimestampMode::Broker,
            DuplicateHeaderPolicy::RejectReserved,
            binding.limits(),
        )
        .unwrap();
        assert!(loose.group_id.is_some() && loose.partition_key.is_some());
        meta.group_id = loose.group_id;
        meta.partition_key = loose.partition_key;
        let WolverineDecoded::Message(decoded) =
            decode_ordinary(&binding, meta, Scope::Queue, None, false, BODY).unwrap()
        else {
            panic!("ordinary reading must decode as application data");
        };
        assert!(decoded.envelope.dispatch().is_none());
        assert_eq!(decoded.envelope.id(), Uuid::from_u128(1));
        assert_eq!(
            decoded.metadata.correlation_id.as_deref(),
            Some("foreign-correlation")
        );
        assert!(decoded.envelope.correlation_id().is_none());
        assert_eq!(
            decoded.envelope.decode::<Reading>().unwrap(),
            Reading { sequence: 42 }
        );
    }

    #[test]
    fn native_media_must_have_json_essence() {
        let binding = binding();
        for media in [JSON, "application/json; charset=utf-8", "Application/JSON"] {
            let WolverineDecoded::Message(decoded) = decode_ordinary(
                &binding,
                reading(Some(media)),
                Scope::Queue,
                None,
                false,
                BODY,
            )
            .unwrap() else {
                panic!("JSON reading must decode as application data");
            };
            assert_eq!(decoded.metadata.content_type.as_deref(), Some(JSON));
        }
        for media in [None, Some("text/plain"), Some("application/other+json")] {
            assert!(matches!(
                decode_ordinary(&binding, reading(media), Scope::Queue, None, false, BODY),
                Err(WolverineError::Unsupported)
            ));
        }
    }

    #[test]
    fn only_stock_ping_is_a_session_control() {
        let binding = binding();
        let mut ping = reading(Some(PING_MEDIA));
        ping.message_type = Some(PING_MESSAGE_TYPE.to_owned());
        assert!(matches!(
            decode_ordinary(
                &binding,
                ping.clone(),
                Scope::Session,
                Some("north"),
                false,
                b""
            ),
            Ok(WolverineDecoded::Control {
                kind: WolverineControlKind::Ping,
                ..
            })
        ));
        ping.content_type = Some(JSON.to_owned());
        assert!(matches!(
            decode_ordinary(&binding, ping, Scope::Queue, None, false, BODY),
            Err(WolverineError::Unsupported)
        ));
        assert!(matches!(
            decode_ordinary(
                &binding,
                reading(Some(PING_MEDIA)),
                Scope::Session,
                Some("north"),
                false,
                b""
            ),
            Err(WolverineError::Unsupported)
        ));
        assert!(matches!(
            decode_ordinary(
                &binding,
                reading(Some(JSON)),
                Scope::Session,
                Some("north"),
                false,
                BODY
            ),
            Err(WolverineError::Unsupported)
        ));
    }

    #[test]
    fn native_group_is_sidecar_only_even_when_dispatch_and_headers_are_enabled() {
        let binding = binding()
            .with_allowlisted_native_header("session-id")
            .unwrap();
        let mut meta = reading(Some(JSON));
        meta.group_id = Some("spoof".into());
        meta.partition_key = Some("other".into());
        meta.foreign_headers
            .insert("session-id".into(), "other".into());
        let WolverineDecoded::Message(decoded) =
            decode_ordinary(&binding, meta, Scope::Queue, Some("north"), false, BODY).unwrap()
        else {
            panic!("expected application data")
        };
        assert_eq!(decoded.metadata.group_id.as_deref(), Some("north"));
        assert!(decoded.metadata.partition_key.is_none());
        assert!(decoded.envelope.dispatch().is_none());
        assert!(decoded.envelope.headers().is_empty());
        assert_eq!(decoded.envelope.id(), Uuid::from_u128(1));
        assert_eq!(decoded.envelope.decode::<Reading>().unwrap().sequence, 42);
        let ordinary = encode(&decoded.envelope, &binding, None).unwrap();
        assert!(ordinary.session_id().is_none());
        let trusted = GroupId::new("south");
        let mapped = encode(&decoded.envelope, &binding, Some(&trusted)).unwrap();
        assert_eq!(mapped.session_id(), Some("south"));
        assert!(mapped.partition_key().is_none());
        assert!(
            !mapped
                .application_properties()
                .unwrap()
                .contains_key("group-id")
        );
        for key in ["session-id", "group-id", "partition-key"] {
            let marked = decoded
                .envelope
                .clone()
                .with_header(key.into(), "north".into())
                .unwrap();
            assert!(encode(&marked, &binding, Some(&trusted)).is_err());
        }
        let dispatched = decoded
            .envelope
            .with_dispatch(raddle::grouping::Dispatch::resolved(
                Some(GroupId::new("south")),
                None,
            ))
            .unwrap();
        assert!(encode(&dispatched, &binding, Some(&trusted)).is_err());
    }

    #[test]
    fn raw_partition_markers_refuse_grouped_json_even_with_malformed_values() {
        use fe2o3_amqp_types::primitives::{Symbol, Value};
        let binding = binding();
        for name in ["x-opt-partition-key", "x-opt-via-partition-key"] {
            for value in [Value::Null, Value::Uint(42), Value::String("north".into())] {
                let annotations = MessageAnnotations::builder()
                    .insert(Symbol::from(name), value)
                    .build();
                assert!(matches!(
                    decode_ordinary(
                        &binding,
                        reading(Some(JSON)),
                        Scope::Queue,
                        Some("north"),
                        has_partition_marker(&annotations),
                        BODY
                    ),
                    Err(WolverineError::Unsupported)
                ));
            }
        }
    }

    #[test]
    fn native_group_requires_primary_ordinary_queue_without_partition_markers() {
        assert!(ordinary_path("orders/europe"));
        assert!(!ordinary_path("orders/Subscriptions/europe"));
        let binding = binding();
        let decode = |scope, group: Option<&str>, partitioned| {
            decode_ordinary(
                &binding,
                reading(Some(JSON)),
                scope,
                group,
                partitioned,
                BODY,
            )
        };
        for group in [None, Some("north")] {
            assert!(decode(Scope::Session, group, false).is_err());
        }
        assert!(decode(Scope::Other, None, false).is_ok());
        assert!(decode(Scope::Other, Some("north"), false).is_err());
        assert!(decode(Scope::Queue, Some("north"), true).is_err());
        assert!(decode(Scope::Queue, Some(""), false).is_err());
        assert!(decode(Scope::Queue, Some(&"🦀".repeat(65)), false).is_err());
        assert!(decode(Scope::Queue, Some(&"🦀".repeat(64)), false).is_ok());
    }
}
