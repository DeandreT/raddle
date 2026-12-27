//! Wolverine V6.62.0 CloudEvents 1.0 structured JSON mapper (`CloudEventsMapper.cs`
//! `1983b526`) and SignalR coalesced batch framing (`ReceiveCoalescedMessages`).
//!
//! Unlike generic [`crate::cloudevents`], this module implements Wolverine's
//! exact attribute mapping (`topic`, `tenantid`, `traceid`, `traceparent`,
//! `datacontenttype = "application/json; charset=utf-8"`), exact
//! `IsExtensionAttribute` filtering, optional non-GUID `cloudevents_stable_id`
//! derivation, and SignalR `{"wolverineBatch":true,"items":[...]}` framing.

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use super::alias::{WolverineEndpointBinding, normalize_media_type};
use super::identity::cloudevents_stable_id;
use super::metadata::{PROTOCOL_VERSION_KEY, WolverineMetadata, is_reserved_binary_header};
use super::timestamp::{TimestampWireFormat, format_timestamp, parse_rfc3339_utc};
use super::{WolverineDecoded, WolverineError, WolverineLimits};

/// CloudEvents specification version emitted and required by Wolverine.
pub const CLOUDEVENTS_SPEC_VERSION: &str = "1.0";

/// Default structured JSON `datacontenttype` emitted by Wolverine's
/// `CloudEventsMapper.cs`.
pub const CLOUDEVENTS_JSON_CONTENT_TYPE: &str = "application/json; charset=utf-8";

/// Structured CloudEvents HTTP media type (`/_wolverine/invoke` control path).
pub const CLOUDEVENTS_STRUCTURED_MEDIA: &str = "application/cloudevents+json";

/// Exact 15 CloudEvents standard and Wolverine-mapped attribute names excluded
/// from generic extension attributes (`CloudEventsMapper.cs` `1983b526`).
pub const CLOUDEVENTS_RESERVED_NAMES: [&str; 15] = [
    "id",
    "source",
    "specversion",
    "type",
    "datacontenttype",
    "dataschema",
    "subject",
    "time",
    "data",
    "data_base64",
    "topic",
    "tenantid",
    "traceid",
    "tracestate",
    "traceparent",
];

/// Returns `true` if `name` is permitted as a CloudEvents extension attribute
/// matching `CloudEventsMapper.IsExtensionAttribute(string key)`:
/// - non-empty and contains no uppercase characters
/// - not in [`CLOUDEVENTS_RESERVED_NAMES`]
/// - not one of the 24 binary [`super::metadata::RESERVED_BINARY_HEADERS`]
/// - not `"sent-at"` or `"wolverine-protocol-version"`
pub fn is_extension_attribute(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && !name.chars().any(char::is_uppercase)
        && !name.chars().any(char::is_control)
        && !CLOUDEVENTS_RESERVED_NAMES.contains(&name)
        && !is_reserved_binary_header(name)
        && name != "sent-at"
        && name != PROTOCOL_VERSION_KEY
}

/// Configuration options for [`WolverineCloudEventsMapper`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineCloudEventsOptions {
    /// Default CloudEvents `source` URI-reference used on outgoing events when
    /// `WolverineMetadata.source` is absent.
    pub default_source: String,
    /// When `true`, non-GUID incoming CloudEvents `id` strings are mapped via
    /// [`super::identity::cloudevents_stable_id`]; when `false` (default),
    /// incoming `id` must be a valid non-nil UUID.
    pub allow_non_guid_id: bool,
}

impl Default for WolverineCloudEventsOptions {
    fn default() -> Self {
        Self {
            default_source: "/raddle".to_owned(),
            allow_non_guid_id: false,
        }
    }
}

impl WolverineCloudEventsOptions {
    /// Validates that `default_source` is non-empty and free of control bytes.
    pub fn validate(&self) -> Result<(), WolverineError> {
        if self.default_source.is_empty()
            || self.default_source.len() > 2_048
            || self.default_source.chars().any(char::is_control)
        {
            return Err(WolverineError::Configuration);
        }
        Ok(())
    }
}

/// Structured JSON CloudEvents 1.0 mapper matching Wolverine's
/// `CloudEventsMapper.cs` (`1983b526`).
pub struct WolverineCloudEventsMapper {
    binding: Arc<WolverineEndpointBinding>,
    options: WolverineCloudEventsOptions,
}

impl WolverineCloudEventsMapper {
    /// Builds a Wolverine CloudEvents mapper over an explicit endpoint binding.
    pub fn new(
        binding: Arc<WolverineEndpointBinding>,
        options: WolverineCloudEventsOptions,
    ) -> Result<Self, WolverineError> {
        options.validate()?;
        Ok(Self { binding, options })
    }

    /// Encodes a validated canonical envelope and sidecar metadata as one
    /// structured CloudEvents 1.0 JSON payload (`application/cloudevents+json`).
    pub fn encode_structured(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
    ) -> Result<Vec<u8>, WolverineError> {
        let (wire_type, _media, body_bytes) =
            self.binding
                .encode_wire_parts(envelope, meta, Some("application/json"))?;
        let codec_limits = self.binding.codecs().limits();
        let data_value = crate::codecs::json_value(&body_bytes, codec_limits)?;

        let source = meta
            .source
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.options.default_source);
        if source.len() > 2_048 || source.chars().any(char::is_control) {
            return Err(WolverineError::Malformed);
        }

        let mut object = Map::new();
        object.insert(
            "specversion".to_owned(),
            Value::String(CLOUDEVENTS_SPEC_VERSION.to_owned()),
        );
        object.insert("id".to_owned(), Value::String(envelope.id().to_string()));
        object.insert("type".to_owned(), Value::String(wire_type));
        object.insert("source".to_owned(), Value::String(source.to_owned()));
        object.insert(
            "time".to_owned(),
            Value::String(format_timestamp(
                envelope.created_at(),
                TimestampWireFormat::Rfc3339RoundTrip,
            )),
        );
        object.insert(
            "datacontenttype".to_owned(),
            Value::String(CLOUDEVENTS_JSON_CONTENT_TYPE.to_owned()),
        );
        if let Some(topic) = meta.topic_name.as_deref().filter(|s| !s.is_empty()) {
            object.insert("topic".to_owned(), Value::String(topic.to_owned()));
        }
        if let Some(tenant) = meta.tenant_id.as_deref().filter(|s| !s.is_empty()) {
            object.insert("tenantid".to_owned(), Value::String(tenant.to_owned()));
        }
        if let Some(trace_id) = meta.correlation_id.as_deref().filter(|s| !s.is_empty()) {
            object.insert("traceid".to_owned(), Value::String(trace_id.to_owned()));
        }
        if let Some(parent_id) = meta.parent_id.as_deref().filter(|s| !s.is_empty()) {
            object.insert(
                "traceparent".to_owned(),
                Value::String(parent_id.to_owned()),
            );
        }
        for (key, value) in &meta.foreign_headers {
            if is_extension_attribute(key) {
                object.insert(key.clone(), Value::String(value.clone()));
            }
        }
        object.insert("data".to_owned(), data_value);

        let bytes =
            serde_json::to_vec(&Value::Object(object)).map_err(|_| WolverineError::Projection)?;
        codec_limits.encoded(&bytes)?;
        Ok(bytes)
    }

    /// Decodes a structured CloudEvents 1.0 JSON payload into a
    /// [`WolverineDecoded`] disposition.
    pub fn decode_structured(
        &self,
        bytes: &[u8],
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        let codec_limits = self.binding.codecs().limits();
        let wolverine_limits = self.binding.limits();
        let value = crate::codecs::json_value(bytes, codec_limits)?;
        let Value::Object(map) = value else {
            return Err(WolverineError::Malformed);
        };

        let spec = required_str(&map, "specversion")?;
        if spec != CLOUDEVENTS_SPEC_VERSION {
            return Err(WolverineError::Unsupported);
        }
        let wire_type = required_str(&map, "type")?.to_owned();
        let raw_id = required_str(&map, "id")?;
        let source = optional_str(&map, "source")?;

        let id = match Uuid::parse_str(raw_id) {
            Ok(parsed) if !parsed.is_nil() => parsed,
            Ok(_) => return Err(WolverineError::Malformed),
            Err(_) if self.options.allow_non_guid_id => cloudevents_stable_id(source, Some(raw_id)),
            Err(_) => return Err(WolverineError::Malformed),
        };

        let sent_at = match optional_str(&map, "time")? {
            Some(raw_time) => Some(parse_rfc3339_utc(raw_time)?),
            None => None,
        };

        let content_type = match optional_str(&map, "datacontenttype")? {
            Some(raw_ct) => Some(normalize_media_type(raw_ct)?),
            None => Some("application/json".to_owned()),
        };

        let mut meta = WolverineMetadata {
            id: Some(id),
            message_type: Some(wire_type),
            content_type: content_type.clone(),
            sent_at,
            source: source.map(str::to_owned),
            topic_name: optional_str(&map, "topic")?.map(str::to_owned),
            tenant_id: optional_str(&map, "tenantid")?.map(str::to_owned),
            correlation_id: optional_str(&map, "traceid")?.map(str::to_owned),
            parent_id: optional_str(&map, "traceparent")?.map(str::to_owned),
            ..WolverineMetadata::default()
        };

        // Validate optional standard attributes if present.
        let _ = optional_str(&map, "subject")?;
        let _ = optional_str(&map, "dataschema")?;
        let _ = optional_str(&map, "tracestate")?;

        for (key, val) in &map {
            if CLOUDEVENTS_RESERVED_NAMES.contains(&key.as_str()) {
                continue;
            }
            if !is_extension_attribute(key) {
                return Err(WolverineError::Reserved);
            }
            let text = match val {
                Value::String(s) => s.clone(),
                Value::Bool(b) => b.to_string(),
                Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        i.to_string()
                    } else if let Some(u) = n.as_u64() {
                        u.to_string()
                    } else {
                        return Err(WolverineError::Malformed);
                    }
                }
                _ => return Err(WolverineError::Malformed),
            };
            if key.len() > wolverine_limits.max_foreign_header_key_bytes
                || text.len() > wolverine_limits.max_foreign_header_value_bytes
            {
                return Err(WolverineError::Limits);
            }
            if meta.foreign_headers.len() >= wolverine_limits.max_foreign_headers {
                return Err(WolverineError::Limits);
            }
            meta.foreign_headers.insert(key.clone(), text);
        }

        let payload_bytes = match (map.get("data"), map.get("data_base64")) {
            (Some(_), Some(_)) | (None, None) => return Err(WolverineError::Malformed),
            (Some(data), None) => {
                serde_json::to_vec(data).map_err(|_| WolverineError::Malformed)?
            }
            (None, Some(Value::String(b64))) => STANDARD
                .decode(b64)
                .map_err(|_| WolverineError::Malformed)?,
            (None, Some(_)) => return Err(WolverineError::Malformed),
        };

        self.binding.decode_wire_parts(
            meta,
            content_type.as_deref(),
            &payload_bytes,
            None,
            fallback_sent_at,
        )
    }
}

/// SignalR coalesced batch wrapper emitted by `WolverineFx.SignalR`
/// (`ReceiveCoalescedMessages`: `{"wolverineBatch":true,"items":["..."]}`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoalescedSignalRBatch {
    /// Serialized CloudEvents JSON item strings contained in the batch.
    pub items: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCoalescedBatch {
    #[serde(rename = "wolverineBatch")]
    wolverine_batch: bool,
    items: Vec<String>,
}

impl CoalescedSignalRBatch {
    /// Encodes `items` into Wolverine's SignalR coalesced wrapper JSON
    /// (`{"wolverineBatch":true,"items":[...]}`).
    pub fn encode(&self, limits: WolverineLimits) -> Result<String, WolverineError> {
        limits.validate()?;
        if self.items.is_empty() || self.items.len() > limits.max_coalesced_items {
            return Err(WolverineError::Limits);
        }
        if self.items.iter().any(String::is_empty) {
            return Err(WolverineError::Malformed);
        }
        let raw = serde_json::to_string(&RawCoalescedBatch {
            wolverine_batch: true,
            items: self.items.clone(),
        })
        .map_err(|_| WolverineError::Projection)?;
        if raw.len() > limits.max_coalesced_frame_bytes {
            return Err(WolverineError::Limits);
        }
        Ok(raw)
    }

    /// Strictly decodes a SignalR coalesced wrapper JSON frame, requiring
    /// `wolverineBatch: true`, rejecting duplicate or unknown fields, and
    /// enforcing item count and total frame byte bounds.
    ///
    /// An empty `items: []` array is accepted as a valid no-op per Wolverine's
    /// S2 coalesced batch contract; empty string elements (`""`) are rejected.
    pub fn decode(raw: &str, limits: WolverineLimits) -> Result<Self, WolverineError> {
        limits.validate()?;
        if raw.len() > limits.max_coalesced_frame_bytes {
            return Err(WolverineError::Limits);
        }
        // Reject duplicate JSON members before typed deserialization.
        let _ = crate::strict_json::parse(raw.as_bytes())?;
        let parsed: RawCoalescedBatch =
            serde_json::from_str(raw).map_err(|_| WolverineError::Malformed)?;
        if !parsed.wolverine_batch {
            return Err(WolverineError::Malformed);
        }
        if parsed.items.len() > limits.max_coalesced_items {
            return Err(WolverineError::Limits);
        }
        if parsed.items.iter().any(String::is_empty) {
            return Err(WolverineError::Malformed);
        }
        Ok(Self {
            items: parsed.items,
        })
    }
}

fn required_str<'a>(map: &'a Map<String, Value>, key: &str) -> Result<&'a str, WolverineError> {
    map.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(WolverineError::Malformed)
}

fn optional_str<'a>(
    map: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a str>, WolverineError> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(WolverineError::Malformed),
    }
}
