use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata, WireMessage};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{Error, Put, Store, Tenant, Token};

/// How an explicitly selected top-level JSON property is represented on load.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldFormat {
    /// A UTF-8 JSON string. Null and empty strings stay inline.
    Text,
    /// A JSON array of binary octets; use this for a bounded byte buffer or
    /// for stream bytes already materialized by the application.
    Bytes,
}

/// One top-level serialized field (its Serde name, not a Rust identifier).
#[derive(Clone)]
pub struct Field {
    name: String,
    mime: String,
    format: FieldFormat,
}

impl Field {
    /// Configures a single typed field with a validated MIME type.
    pub fn new(
        name: impl Into<String>,
        mime: impl Into<String>,
        format: FieldFormat,
    ) -> Result<Self, Error> {
        let (name, mime) = (name.into(), mime.into());
        if name.is_empty()
            || name.len() > 64
            || name.chars().any(char::is_control)
            || !crate::token::valid_mime(&mime)
        {
            return Err(Error::Invalid);
        }
        Ok(Self { name, mime, format })
    }
}

/// Explicit property selection by exact native contract/version. Route configuration
/// is matched on both ends. No application header selects properties or a store.
#[derive(Clone, Default)]
pub struct Properties(BTreeMap<(&'static str, u32), Vec<Field>>);

impl Properties {
    /// Registers up to eight properties for one contract. Registration is additive;
    /// a duplicate contract or field is rejected rather than silently overwritten.
    pub fn register<M: WireMessage>(&mut self, fields: Vec<Field>) -> Result<(), Error> {
        let mut names = std::collections::BTreeSet::new();
        if self.0.len() >= 128
            || fields.is_empty()
            || fields.len() > 8
            || fields.iter().any(|field| !names.insert(&field.name))
            || M::VERSION == 0
            || raddle::SubscriptionName::try_new(M::NAME).is_err()
            || self.0.contains_key(&(M::NAME, M::VERSION))
            || M::NAME.starts_with("raddle.claim-check.")
        {
            return Err(Error::Invalid);
        }
        self.0.insert((M::NAME, M::VERSION), fields);
        Ok(())
    }

    fn fields(&self, contract: &str, version: u32) -> Option<&[Field]> {
        self.0.iter().find_map(|((name, revision), fields)| {
            (*name == contract && *revision == version).then_some(fields.as_slice())
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Carrier {
    metadata: EnvelopeMetadata,
    projected: Value,
    claims: BTreeMap<String, Token>,
}

impl WireMessage for Carrier {
    const NAME: &'static str = "raddle.claim-check.properties";
    const VERSION: u32 = 1;
}

pub(super) struct Prepared<'a> {
    metadata: EnvelopeMetadata,
    projected: Value,
    fields: Vec<(&'a Field, Vec<u8>)>,
}

impl Prepared<'_> {
    pub(super) async fn put<S: Store>(
        self,
        storage: &S,
        tenant: &Tenant,
        retain_until: DateTime<Utc>,
    ) -> Result<Carrier, Error> {
        let mut claims = BTreeMap::new();
        for (field, body) in self.fields {
            let token = storage
                .put(
                    tenant,
                    Put {
                        id: object_id(self.metadata.id, &field.name),
                        bytes: &body,
                        content_type: &field.mime,
                        retain_until,
                    },
                )
                .await?;
            if token.expiry_ms()? != retain_until.timestamp_millis() {
                return Err(Error::Rejected);
            }
            claims.insert(field.name.clone(), token);
        }
        Ok(Carrier {
            metadata: self.metadata,
            projected: self.projected,
            claims,
        })
    }
}

pub(super) fn prepare<'a>(
    rules: &'a Properties,
    envelope: &Envelope,
    bytes: &[u8],
) -> Result<Option<Prepared<'a>>, Error> {
    let Some(fields) = rules.fields(envelope.contract(), envelope.version()) else {
        return Ok(None);
    };
    #[derive(Deserialize)]
    struct Body {
        payload: Value,
    }
    let Body { mut payload } = serde_json::from_slice(bytes).map_err(|_| Error::Invalid)?;
    if protected(&payload) {
        return Err(Error::Rejected);
    }
    let object = payload.as_object_mut().ok_or(Error::Invalid)?;
    let mut selected = Vec::new();
    for field in fields {
        let Some(value) = object.get_mut(&field.name) else {
            continue;
        };
        if value.is_null() {
            continue;
        }
        let bytes = match field.format {
            FieldFormat::Text => value.as_str().ok_or(Error::Invalid)?.as_bytes().to_vec(),
            FieldFormat::Bytes => {
                serde_json::from_value::<Vec<u8>>(value.clone()).map_err(|_| Error::Invalid)?
            }
        };
        if !bytes.is_empty() {
            *value = Value::Null;
            selected.push((field, bytes));
        }
    }
    if selected.is_empty() {
        return Ok(None);
    }
    Ok(Some(Prepared {
        metadata: envelope.metadata(),
        projected: payload,
        fields: selected,
    }))
}

pub(super) async fn restore<S: Store>(
    carrier: Carrier,
    rules: &Properties,
    storage: &S,
    tenant: &Tenant,
    limits: EnvelopeLimits,
) -> Result<Envelope, Error> {
    let Carrier {
        metadata,
        mut projected,
        claims,
    } = carrier;
    let fields = rules
        .fields(&metadata.contract, metadata.version)
        .ok_or(Error::Rejected)?;
    if claims.is_empty() || claims.len() > fields.len() || protected(&projected) {
        return Err(Error::Rejected);
    }
    let object = projected.as_object_mut().ok_or(Error::Rejected)?;
    // Do not access any objects until all token destinations/placeholder positions have passed local validation.
    for name in claims.keys() {
        if !fields.iter().any(|field| field.name == *name)
            || !object.get(name).is_some_and(Value::is_null)
        {
            return Err(Error::Rejected);
        }
    }
    let mut budget = limits.max_bytes;
    for (name, token) in claims {
        let field = fields
            .iter()
            .find(|field| field.name == name)
            .ok_or(Error::Rejected)?;
        let payload = storage.load(tenant, &token).await?;
        budget = budget
            .checked_sub(payload.bytes.len())
            .ok_or(Error::Rejected)?;
        if payload.bytes.is_empty()
            || payload.content_type != field.mime
            || token.reference_id()? != object_id(metadata.id, &name)
        {
            return Err(Error::Rejected);
        }
        let value = match field.format {
            FieldFormat::Text => {
                Value::String(String::from_utf8(payload.bytes).map_err(|_| Error::Corrupt)?)
            }
            FieldFormat::Bytes => {
                serde_json::to_value(payload.bytes).map_err(|_| Error::Corrupt)?
            }
        };
        object.insert(name, value);
    }
    Envelope::from_parts(metadata, projected, limits).map_err(|_| Error::Corrupt)
}

fn object_id(envelope: Uuid, field: &str) -> Uuid {
    Uuid::new_v5(&envelope, field.as_bytes())
}

fn protected(payload: &Value) -> bool {
    payload
        .get("format")
        .and_then(Value::as_str)
        .is_some_and(|format| format.starts_with("raddle-aes"))
}
