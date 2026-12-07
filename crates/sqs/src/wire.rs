use std::collections::BTreeMap;
use std::sync::Arc;

use aws_sdk_sqs::primitives::Blob;
use aws_sdk_sqs::types::MessageAttributeValue;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata, WireMessage};
use raddle_serialization::cloudevents::{EventMetadata, Mapper};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::Error;

/// A native AWS user attribute. Custom type suffixes are retained.
#[derive(Clone, PartialEq)]
pub enum Attribute {
    /// String, Number or SNS String.Array value and its AWS data type.
    Text {
        /// Native data type, e.g. `String` or `Number`.
        data_type: String,
        /// AWS string value.
        value: String,
    },
    /// Binary value and its AWS data type, without base64 framing.
    Binary {
        /// Native data type, e.g. `Binary`.
        data_type: String,
        /// Decoded bytes.
        value: Vec<u8>,
    },
}

impl Attribute {
    /// An ordinary AWS String attribute.
    pub fn string(value: impl Into<String>) -> Self {
        Self::Text {
            data_type: "String".into(),
            value: value.into(),
        }
    }

    /// Native AWS data type of this attribute.
    pub fn data_type(&self) -> &str {
        match self {
            Self::Text { data_type, .. } | Self::Binary { data_type, .. } => data_type,
        }
    }

    /// Returns the textual value for string-encoded attribute types.
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Text { value, .. } => Some(value),
            Self::Binary { .. } => None,
        }
    }

    fn value_len(&self) -> usize {
        match self {
            Self::Text { value, .. } => value.len(),
            Self::Binary { value, .. } => value.len(),
        }
    }
}

/// Application message body and native AWS message attributes, before SDK framing.
#[derive(Clone, Default, PartialEq)]
pub struct Message {
    /// Exact UTF-8 text sent as the native body.
    pub body: String,
    /// Up to ten native user attributes. These are not authentication claims.
    pub attributes: BTreeMap<String, Attribute>,
}

impl Message {
    /// Validates character constraints and measures the AWS payload, including attributes.
    pub fn size(&self) -> Result<usize, Error> {
        fn aws_text(value: &str) -> bool {
            value.chars().all(|character| {
                matches!(character, '\u{9}' | '\u{a}' | '\u{d}' | '\u{20}'..='\u{d7ff}'
                    | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}')
            })
        }
        if self.body.is_empty() || !aws_text(&self.body) || self.attributes.len() > 10 {
            return Err(Error::Mapping);
        }
        self.attributes
            .iter()
            .try_fold(self.body.len(), |size, (name, value)| {
                let lower_name = name.to_ascii_lowercase();
                let (base, _) = value
                    .data_type()
                    .split_once('.')
                    .unwrap_or((value.data_type(), ""));
                let valid_value = match value {
                    Attribute::Text { value, .. } => {
                        matches!(base, "String" | "Number") && aws_text(value)
                    }
                    Attribute::Binary { .. } => base == "Binary",
                };
                if name.is_empty()
                    || name.len() > 256
                    || name.starts_with('.')
                    || name.ends_with('.')
                    || name.contains("..")
                    || lower_name.starts_with("aws.")
                    || lower_name.starts_with("amazon.")
                    || !name.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                    })
                    || !valid_value
                    || value.value_len() == 0
                    || value.data_type().len() > 256
                    || !aws_text(value.data_type())
                {
                    return Err(Error::Mapping);
                }
                Ok(size + name.len() + value.data_type().len() + value.value_len())
            })
    }

    pub(crate) fn from_sqs(message: &aws_sdk_sqs::types::Message) -> Result<Self, Error> {
        let body = message.body().ok_or(Error::Mapping)?.to_owned();
        let mut attributes = BTreeMap::new();
        for (name, value) in message.message_attributes().into_iter().flatten() {
            let data_type = value.data_type().to_owned();
            let attribute = match (value.string_value(), value.binary_value()) {
                (Some(value), None) => Attribute::Text {
                    data_type,
                    value: value.to_owned(),
                },
                (None, Some(value)) => Attribute::Binary {
                    data_type,
                    value: value.as_ref().to_vec(),
                },
                _ => return Err(Error::Mapping),
            };
            attributes.insert(name.clone(), attribute);
        }
        let message = Self { body, attributes };
        message.size()?;
        Ok(message)
    }

    pub(crate) fn sqs_attributes(
        &self,
    ) -> Result<std::collections::HashMap<String, MessageAttributeValue>, Error> {
        self.attributes
            .iter()
            .map(|(key, attr)| {
                if attr.data_type() == "String.Array" {
                    return Err(Error::Mapping);
                }
                let builder = MessageAttributeValue::builder().data_type(attr.data_type());
                let builder = match attr {
                    Attribute::Text { value, .. } => builder.string_value(value),
                    Attribute::Binary { value, .. } => {
                        builder.binary_value(Blob::new(value.clone()))
                    }
                };
                Ok((key.clone(), builder.build().map_err(|_| Error::Mapping)?))
            })
            .collect()
    }
}

/// Metadata available to an inbound mapper. Broker metadata remains untrusted.
#[derive(Clone, Copy, Debug)]
pub struct Inbound<'a> {
    /// Stable fallback UUID scoped to the configured broker/queue and native identity.
    pub id: Uuid,
    /// Original SNS notification / SQS sent time, or the Unix epoch when absent.
    pub created_at: DateTime<Utc>,
    /// SNS topic ARN for wrapped notifications; not an authentication claim.
    pub topic: Option<&'a str>,
}

/// Endpoint-owned conversion between native AWS messages and canonical envelopes.
pub trait EnvelopeMapper: Send + Sync {
    /// Maps an envelope before it enters a native request.
    fn encode(&self, envelope: &Envelope) -> Result<Message, Error>;

    /// Decodes one complete delivery under the receiver's envelope limits.
    fn decode(
        &self,
        message: &Message,
        inbound: Inbound<'_>,
        limits: EnvelopeLimits,
    ) -> Result<Envelope, Error>;
}

/// Raddle's canonical JSON envelope. Carries identity and application metadata in the body.
#[derive(Default)]
pub struct Canonical;

impl EnvelopeMapper for Canonical {
    fn encode(&self, envelope: &Envelope) -> Result<Message, Error> {
        let bytes = envelope.to_vec().map_err(|_| Error::Mapping)?;
        Ok(Message {
            body: String::from_utf8(bytes).map_err(|_| Error::Mapping)?,
            attributes: BTreeMap::from([("raddle-protocol".into(), Attribute::string("1"))]),
        })
    }

    fn decode(
        &self,
        message: &Message,
        _: Inbound<'_>,
        limits: EnvelopeLimits,
    ) -> Result<Envelope, Error> {
        Envelope::from_slice(message.body.as_bytes(), limits).map_err(|_| Error::Mapping)
    }
}

/// Raw JSON for one registered native contract. No transport identity or headers are emitted.
pub struct RawJson {
    contract: &'static str,
    version: u32,
}

impl RawJson {
    /// Selects the native type for raw payloads on an endpoint.
    pub fn for_type<M: WireMessage>() -> Result<Self, Error> {
        if M::VERSION == 0 || raddle::SubscriptionName::try_new(M::NAME).is_err() {
            return Err(Error::Configuration);
        }
        Ok(Self {
            contract: M::NAME,
            version: M::VERSION,
        })
    }
}

impl EnvelopeMapper for RawJson {
    fn encode(&self, envelope: &Envelope) -> Result<Message, Error> {
        if envelope.contract() != self.contract || envelope.version() != self.version {
            return Err(Error::Mapping);
        }
        #[derive(Deserialize)]
        struct Payload {
            payload: Value,
        }
        let body = envelope.to_vec().map_err(|_| Error::Mapping)?;
        let payload: Payload = serde_json::from_slice(&body).map_err(|_| Error::Mapping)?;
        Ok(Message {
            body: payload.payload.to_string(),
            attributes: BTreeMap::new(),
        })
    }

    fn decode(
        &self,
        message: &Message,
        inbound: Inbound<'_>,
        limits: EnvelopeLimits,
    ) -> Result<Envelope, Error> {
        if message.body.len() > limits.max_bytes {
            return Err(Error::Mapping);
        }
        let payload = serde_json::from_str(&message.body).map_err(|_| Error::Mapping)?;
        Envelope::from_parts(
            EnvelopeMetadata {
                id: inbound.id,
                contract: self.contract.to_owned(),
                version: self.version,
                created_at: inbound.created_at,
                correlation_id: None,
                causation_id: None,
                headers: BTreeMap::new(),
            },
            payload,
            limits,
        )
        .map_err(|_| Error::Mapping)
    }
}

type EventProjection = dyn Fn(&Envelope) -> Result<EventMetadata, Error> + Send + Sync;

/// Structured CloudEvents over SQS or SNS via Raddle's existing codec and identity projection.
pub struct CloudEvents {
    mapper: Arc<Mapper>,
    outbound: Box<EventProjection>,
}

impl CloudEvents {
    /// Uses explicit inbound aliases and an application-owned outbound event projection.
    pub fn new(
        mapper: Arc<Mapper>,
        outbound: impl Fn(&Envelope) -> Result<EventMetadata, Error> + Send + Sync + 'static,
    ) -> Self {
        Self {
            mapper,
            outbound: Box::new(outbound),
        }
    }
}

impl EnvelopeMapper for CloudEvents {
    fn encode(&self, envelope: &Envelope) -> Result<Message, Error> {
        let content = self
            .mapper
            .encode_structured(envelope, &(self.outbound)(envelope)?)
            .map_err(|_| Error::Mapping)?;
        Ok(Message {
            body: String::from_utf8(content).map_err(|_| Error::Mapping)?,
            attributes: BTreeMap::from([(
                "content-type".into(),
                Attribute::string("application/cloudevents+json"),
            )]),
        })
    }

    fn decode(
        &self,
        message: &Message,
        _: Inbound<'_>,
        limits: EnvelopeLimits,
    ) -> Result<Envelope, Error> {
        let mapped = self
            .mapper
            .decode_structured("application/cloudevents+json", message.body.as_bytes())
            .map_err(|_| Error::Mapping)?;
        mapped
            .envelope
            .validate(limits)
            .map_err(|_| Error::Mapping)?;
        Ok(mapped.envelope)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct Notification {
    #[serde(rename = "Type")]
    kind: String,
    pub message_id: String,
    pub topic_arn: String,
    pub timestamp: Option<DateTime<Utc>>,
    message: String,
    #[serde(default)]
    message_attributes: BTreeMap<String, NotificationAttribute>,
}

#[derive(Deserialize)]
struct NotificationAttribute {
    #[serde(rename = "Type")]
    data_type: String,
    #[serde(rename = "Value")]
    value: String,
}

impl Notification {
    pub(crate) fn decode(
        outer: &Message,
        expected_topic: Option<&str>,
    ) -> Result<(Self, Message), Error> {
        let mut wrapper: Self = serde_json::from_str(&outer.body).map_err(|_| Error::Mapping)?;
        if wrapper.kind != "Notification"
            || wrapper.message_id.is_empty()
            || wrapper.topic_arn.is_empty()
            || expected_topic.is_some_and(|topic| topic != wrapper.topic_arn)
        {
            return Err(Error::Mapping);
        }
        let mut attributes = BTreeMap::new();
        for (name, attr) in std::mem::take(&mut wrapper.message_attributes) {
            let value = if attr.data_type.split('.').next() == Some("Binary") {
                Attribute::Binary {
                    data_type: attr.data_type,
                    value: STANDARD.decode(attr.value).map_err(|_| Error::Mapping)?,
                }
            } else {
                Attribute::Text {
                    data_type: attr.data_type,
                    value: attr.value,
                }
            };
            attributes.insert(name, value);
        }
        let message = Message {
            body: std::mem::take(&mut wrapper.message),
            attributes,
        };
        message.size()?;
        Ok((wrapper, message))
    }
}
