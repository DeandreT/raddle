//! Stable, bounded wire contracts and explicit one-version-at-a-time upcasting.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::SubscriptionName;

/// A serialized contract, independent of a Rust module or type name.
pub trait WireMessage: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Stable lowercase contract identifier, following subscription-name syntax.
    const NAME: &'static str;
    /// Positive wire schema version. Rust package versions are independent.
    const VERSION: u32;
}

/// Untrusted message validation or contract compatibility failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WireError {
    /// Invalid envelope metadata; never includes the payload.
    #[error("invalid envelope: {0}")]
    Invalid(&'static str),
    /// JSON framing or payload conversion failed.
    #[error("invalid JSON message")]
    Json(#[from] serde_json::Error),
    /// A different contract or unsupported version was received.
    #[error("message contract or version is not supported")]
    Unsupported,
    /// An upcaster was registered twice.
    #[error("upcaster already registered")]
    DuplicateUpcaster,
}

/// Limits applied before dispatch or durable acceptance.
#[derive(Clone, Copy, Debug)]
pub struct EnvelopeLimits {
    /// Maximum encoded envelope size, including metadata.
    pub max_bytes: usize,
    /// Maximum number of application headers.
    pub max_headers: usize,
}

impl Default for EnvelopeLimits {
    fn default() -> Self {
        Self {
            max_bytes: 1_048_576,
            max_headers: 32,
        }
    }
}

/// A stable message identity and JSON body. Tenant and authorization are not trusted headers.
///
/// Construction and decoding validate metadata and sizes. Fields are private so
/// the same checks cannot be bypassed by deserializing directly into this type.
#[derive(Clone, Serialize)]
pub struct Envelope {
    id: Uuid,
    contract: String,
    version: u32,
    created_at: DateTime<Utc>,
    correlation_id: Option<Uuid>,
    causation_id: Option<Uuid>,
    headers: BTreeMap<String, String>,
    payload: Value,
    // Keep the opt-in extension out of line: Envelope also inhabits existing
    // public transport reply enums whose default representation must stay small.
    #[serde(skip_serializing_if = "Option::is_none")]
    dispatch: Option<Box<crate::grouping::Dispatch>>,
}

impl std::fmt::Debug for Envelope {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Envelope")
            .field("id", &self.id)
            .field("contract", &self.contract)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UntrustedEnvelope {
    id: Uuid,
    contract: String,
    version: u32,
    created_at: DateTime<Utc>,
    correlation_id: Option<Uuid>,
    causation_id: Option<Uuid>,
    headers: BTreeMap<String, String>,
    payload: Value,
    #[serde(default)]
    dispatch: Option<crate::grouping::Dispatch>,
}

/// Wire metadata without a body. Deserializing metadata does not validate it;
/// use [`Envelope::from_parts`] before dispatch or persistence. Correlation and
/// causation are independently optional, and neither authenticates origin.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvelopeMetadata {
    /// Stable, non-nil identity. Never generate a replacement during retry.
    pub id: Uuid,
    /// Stable native contract identifier, not a Rust or foreign runtime type name.
    pub contract: String,
    /// Positive native schema version.
    pub version: u32,
    /// Original creation time, independently projected for external protocols.
    pub created_at: DateTime<Utc>,
    /// Conversation identity, if present.
    pub correlation_id: Option<Uuid>,
    /// Causal message identity, if present.
    pub causation_id: Option<Uuid>,
    /// Unauthenticated application metadata, validated at the envelope boundary.
    pub headers: BTreeMap<String, String>,
}

impl Envelope {
    /// Optional native grouping/key metadata; it never authenticates origin.
    pub fn dispatch(&self) -> Option<&crate::grouping::Dispatch> {
        self.dispatch.as_deref()
    }

    /// Adds validated immutable dispatch metadata without changing legacy metadata literals.
    pub fn with_dispatch(mut self, dispatch: crate::grouping::Dispatch) -> Result<Self, WireError> {
        self.dispatch = Some(Box::new(dispatch));
        self.validate(EnvelopeLimits::default())?;
        Ok(self)
    }

    /// Companion construction for codecs that explicitly preserve dispatch metadata.
    pub fn from_parts_with_dispatch(
        metadata: EnvelopeMetadata,
        payload: Value,
        dispatch: Option<crate::grouping::Dispatch>,
        limits: EnvelopeLimits,
    ) -> Result<Self, WireError> {
        let mut envelope = Self::from_parts(metadata, payload, limits)?;
        envelope.dispatch = dispatch.map(Box::new);
        envelope.validate(limits)?;
        Ok(envelope)
    }

    /// Refuses profiles without native dispatch custody/sequencing integration.
    pub fn require_legacy_dispatch(&self) -> Result<(), WireError> {
        if self.dispatch.is_some() {
            return Err(WireError::Invalid(
                "native dispatch is unsupported by this profile",
            ));
        }
        Ok(())
    }

    /// Refuses protected framing before a permissive typed/property/custom extractor.
    pub fn require_plaintext(&self) -> Result<(), WireError> {
        if self
            .payload
            .get("format")
            .and_then(Value::as_str)
            .is_some_and(|s| s.starts_with("raddle-aes"))
        {
            return Err(WireError::Invalid(
                "protected message requires canonical decoding",
            ));
        }
        Ok(())
    }

    /// Builds a validated canonical envelope from explicit metadata and JSON
    /// content. Native codecs must project their typed models into this canonical
    /// representation, diagnosing unsupported/lossy conversions themselves.
    pub fn from_parts(
        metadata: EnvelopeMetadata,
        payload: Value,
        limits: EnvelopeLimits,
    ) -> Result<Self, WireError> {
        let envelope = Self {
            id: metadata.id,
            contract: metadata.contract,
            version: metadata.version,
            created_at: metadata.created_at,
            correlation_id: metadata.correlation_id,
            causation_id: metadata.causation_id,
            headers: metadata.headers,
            payload,
            dispatch: None,
        };
        envelope.validate(limits)?;
        Ok(envelope)
    }

    /// Copies metadata without exposing a mutable path around validation.
    pub fn metadata(&self) -> EnvelopeMetadata {
        EnvelopeMetadata {
            id: self.id,
            contract: self.contract.clone(),
            version: self.version,
            created_at: self.created_at,
            correlation_id: self.correlation_id,
            causation_id: self.causation_id,
            headers: self.headers.clone(),
        }
    }

    /// Replaces a body/schema through a typed canonical projection, retaining all
    /// identity, time, correlation, causation and application headers. Upcasters
    /// can use this before custody; it never mutates the original envelope.
    pub fn rebody<M: WireMessage>(
        &self,
        message: &M,
        limits: EnvelopeLimits,
    ) -> Result<Self, WireError> {
        let mut metadata = self.metadata();
        metadata.contract = M::NAME.to_owned();
        metadata.version = M::VERSION;
        Self::from_parts_with_dispatch(
            metadata,
            serde_json::to_value(message)?,
            self.dispatch().cloned(),
            limits,
        )
    }

    /// Encodes a typed contract with a new stable identity.
    pub fn encode<M: WireMessage>(message: &M) -> Result<Self, WireError> {
        Self::with_identity(Uuid::new_v4(), Utc::now(), message)
    }

    /// Encodes using an existing identity and time, useful for deterministic tests.
    pub fn with_identity<M: WireMessage>(
        id: Uuid,
        created_at: DateTime<Utc>,
        message: &M,
    ) -> Result<Self, WireError> {
        let envelope = Self {
            id,
            contract: M::NAME.to_owned(),
            version: M::VERSION,
            created_at,
            correlation_id: None,
            causation_id: None,
            headers: BTreeMap::new(),
            payload: serde_json::to_value(message)?,
            dispatch: None,
        };
        envelope.validate(EnvelopeLimits::default())?;
        Ok(envelope)
    }

    /// Parses untrusted bytes, bounding allocation by checking framing size first.
    pub fn from_slice(bytes: &[u8], limits: EnvelopeLimits) -> Result<Self, WireError> {
        if bytes.len() > limits.max_bytes {
            return Err(WireError::Invalid("envelope exceeds byte limit"));
        }
        let raw: UntrustedEnvelope = serde_json::from_slice(bytes)?;
        let envelope = Self {
            id: raw.id,
            contract: raw.contract,
            version: raw.version,
            created_at: raw.created_at,
            correlation_id: raw.correlation_id,
            causation_id: raw.causation_id,
            headers: raw.headers,
            payload: raw.payload,
            dispatch: raw.dispatch.map(Box::new),
        };
        envelope.validate(limits)?;
        Ok(envelope)
    }

    /// Encodes a validated envelope for persistence or transport.
    pub fn to_vec(&self) -> Result<Vec<u8>, WireError> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Canonical application content, excluding retry-independent identity and creation time.
    /// Persistence adapters use this for scoped HTTP idempotency comparisons.
    pub fn content_bytes(&self) -> Result<Vec<u8>, WireError> {
        if let Some(dispatch) = &self.dispatch {
            return Ok(serde_json::to_vec(&(
                "raddle.dispatch.v1",
                &self.contract,
                self.version,
                self.correlation_id,
                self.causation_id,
                &self.headers,
                &self.payload,
                dispatch,
            ))?);
        }
        Ok(serde_json::to_vec(&(
            &self.contract,
            self.version,
            self.correlation_id,
            self.causation_id,
            &self.headers,
            &self.payload,
        ))?)
    }

    /// Validates explicit limits without trusting application headers.
    pub fn validate(&self, limits: EnvelopeLimits) -> Result<(), WireError> {
        if self.dispatch.as_ref().is_some_and(|d| !d.validate()) {
            return Err(WireError::Invalid("unsupported dispatch version"));
        }
        if self.id.is_nil() || self.version == 0 {
            return Err(WireError::Invalid("nil identity or zero version"));
        }
        SubscriptionName::try_new(self.contract.clone())
            .map_err(|_| WireError::Invalid("invalid contract name"))?;
        if self.headers.len() > limits.max_headers {
            return Err(WireError::Invalid("too many headers"));
        }
        for (key, value) in &self.headers {
            if key.is_empty()
                || key.len() > 64
                || !key
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                || value.len() > 2048
            {
                return Err(WireError::Invalid("invalid application header"));
            }
        }
        if self.to_vec()?.len() > limits.max_bytes {
            return Err(WireError::Invalid("envelope exceeds byte limit"));
        }
        Ok(())
    }

    /// Adds correlation without changing message identity, checking the full byte limit.
    pub fn correlated(
        mut self,
        correlation_id: Uuid,
        causation_id: Uuid,
    ) -> Result<Self, WireError> {
        self.correlation_id = Some(correlation_id);
        self.causation_id = Some(causation_id);
        self.validate(EnvelopeLimits::default())?;
        Ok(self)
    }

    /// Returns a new envelope with a validated application header.
    pub fn with_header(mut self, key: String, value: String) -> Result<Self, WireError> {
        self.headers.insert(key, value);
        self.validate(EnvelopeLimits::default())?;
        Ok(self)
    }

    /// Stable message identity; retries retain it.
    pub fn id(&self) -> Uuid {
        self.id
    }
    /// Stable contract name.
    pub fn contract(&self) -> &str {
        &self.contract
    }
    /// Wire schema version.
    pub fn version(&self) -> u32 {
        self.version
    }
    /// Original creation time.
    pub fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
    /// Conversation identity, when supplied.
    pub fn correlation_id(&self) -> Option<Uuid> {
        self.correlation_id
    }
    /// Identity of the message that caused this one.
    pub fn causation_id(&self) -> Option<Uuid> {
        self.causation_id
    }
    /// Bounded application metadata, not authenticated claims.
    pub fn headers(&self) -> &BTreeMap<String, String> {
        &self.headers
    }

    /// Replaces application headers and validates the resulting envelope.
    /// It cannot change the payload or any identity field.
    pub fn with_headers(mut self, headers: BTreeMap<String, String>) -> Result<Self, WireError> {
        self.headers = headers;
        self.validate(EnvelopeLimits::default())?;
        Ok(self)
    }

    /// Borrows the canonical JSON body for adapters that only carry plaintext.
    /// Protected framing must be decoded explicitly before using this view.
    pub fn plaintext_payload(&self) -> Result<&Value, WireError> {
        if self
            .payload
            .get("format")
            .and_then(Value::as_str)
            .is_some_and(|format| format.starts_with("raddle-aes"))
        {
            return Err(WireError::Invalid(
                "protected message requires canonical decoding",
            ));
        }
        Ok(&self.payload)
    }

    /// Decodes an exact matching contract without implicit schema conversion.
    pub fn decode<M: WireMessage>(&self) -> Result<M, WireError> {
        if self.contract != M::NAME || self.version != M::VERSION {
            return Err(WireError::Unsupported);
        }
        Ok(serde_json::from_value(self.payload.clone())?)
    }
}

type Upcaster = Box<dyn Fn(Value) -> Result<Value, WireError> + Send + Sync>;

/// Explicit pure JSON migrations. Each migration advances exactly one version.
#[derive(Default)]
pub struct Codecs {
    upcasters: BTreeMap<(String, u32), Upcaster>,
}

impl Codecs {
    /// Registers a one-version migration. Duplicate registration is rejected.
    pub fn upcast<F>(&mut self, name: &str, from_version: u32, migrate: F) -> Result<(), WireError>
    where
        F: Fn(Value) -> Result<Value, WireError> + Send + Sync + 'static,
    {
        SubscriptionName::try_new(name).map_err(|_| WireError::Invalid("invalid contract name"))?;
        if from_version == 0 || from_version == u32::MAX {
            return Err(WireError::Invalid("invalid source version"));
        }
        let key = (name.to_owned(), from_version);
        if self.upcasters.contains_key(&key) {
            return Err(WireError::DuplicateUpcaster);
        }
        self.upcasters.insert(key, Box::new(migrate));
        Ok(())
    }

    /// Applies only registered migrations; unknown future versions are refused.
    pub fn decode<M: WireMessage>(&self, envelope: &Envelope) -> Result<M, WireError> {
        if envelope.contract != M::NAME
            || envelope.version > M::VERSION
            || M::VERSION == 0
            || M::VERSION - envelope.version > 32
        {
            return Err(WireError::Unsupported);
        }
        let mut value = envelope.payload.clone();
        for version in envelope.version..M::VERSION {
            value = self
                .upcasters
                .get(&(M::NAME.to_owned(), version))
                .ok_or(WireError::Unsupported)?(value)?;
        }
        Ok(serde_json::from_value(value)?)
    }
}
