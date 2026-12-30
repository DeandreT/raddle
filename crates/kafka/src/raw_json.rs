use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeMetadata, WireMessage};
use raddle_serialization::{EndpointCodecs, Error};
use rdkafka::message::{Headers, Message, Timestamp};
use sha2::{Digest, Sha256};
use uuid::{Builder, Uuid};

use crate::json_headers::{reserved, v7_headers};
use crate::{Header, Received};

const JSON: &str = "application/json";

/// Trusted application scope for a Kafka subscription's foreign record IDs.
/// Use the same labels after a receiver restart or rewind. A cluster or topic
/// recreated with reset offsets needs a new scope to avoid identity reuse.
#[derive(Clone)]
pub struct ForeignScope {
    prefix: Sha256,
}

impl ForeignScope {
    /// Scope on the configured cluster, tenant, and actual consumer group.
    /// None of these values are read from message headers.
    pub fn new(cluster: &str, tenant: &str, group: &str) -> Result<Self, Error> {
        let mut prefix = Sha256::new();
        prefix.update(b"raddle-kafka-foreign-record-v1");
        for name in [cluster, tenant, group] {
            if name.is_empty() || name.len() > 1024 || name.chars().any(char::is_control) {
                return Err(Error::Configuration);
            }
            hash_field(&mut prefix, name);
        }
        Ok(Self { prefix })
    }

    /// Stable identity for an unsettled or replayed record in this scope.
    /// This does not reserve the ID in an inbox or imply infinite retention.
    pub fn id(&self, record: &Received) -> Uuid {
        let message = record.message();
        let mut hash = self.prefix.clone();
        hash_field(&mut hash, message.topic());
        hash.update(message.partition().to_be_bytes());
        hash.update(message.offset().to_be_bytes());
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&hash.finalize()[..16]);
        Builder::from_custom_bytes(bytes).into_uuid()
    }
}

fn hash_field(hash: &mut Sha256, value: &str) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
}

/// A JSON body mapper for a contract chosen by the application. Only explicitly
/// selected text headers are carried in canonical application metadata.
pub struct RawJson {
    codecs: Arc<EndpointCodecs>,
    contract: &'static str,
    version: u32,
    headers: BTreeSet<String>,
    v7_headers: bool,
}

impl RawJson {
    /// Selects the target contract and exact native header allowlist. Reserved
    /// fields cannot be allowlisted, even with different casing or separators.
    pub fn new<M: WireMessage>(
        codecs: Arc<EndpointCodecs>,
        headers: impl IntoIterator<Item = String>,
    ) -> Result<Self, Error> {
        if !codecs.supports(JSON, M::NAME, M::VERSION) {
            return Err(Error::Unsupported);
        }
        let mut names = BTreeSet::new();
        for name in headers {
            if name.is_empty() || name.len() > 128 || reserved(&name) || names.len() == 256 {
                return Err(Error::Configuration);
            }
            names.insert(name);
        }
        Ok(Self {
            codecs,
            contract: M::NAME,
            version: M::VERSION,
            headers: names,
            v7_headers: false,
        })
    }

    /// Keep the first occurrence of each selected application header. A first
    /// null masks later values. Also stamp `wolverine-kafka-record-key` from
    /// the UTF-8 record key (empty when absent), independently of the allowlist.
    /// Use the same projection after recovery to preserve retained content.
    #[must_use]
    pub fn with_wolverine_v7_headers(mut self) -> Self {
        self.v7_headers = true;
        self
    }

    /// Decodes actual JSON using the configured codec. An explicitly trusted
    /// application ID can override the scoped offset-based identity. The
    /// Kafka record timestamp is external metadata; the stable fallback is
    /// supplied by the caller for records without one. Neither authorizes work.
    pub fn decode(
        &self,
        record: &Received,
        scope: &ForeignScope,
        trusted_id: Option<Uuid>,
        timestamp_fallback: DateTime<Utc>,
    ) -> Result<Option<Envelope>, Error> {
        self.map_body(
            record,
            scope,
            trusted_id,
            timestamp_fallback,
            |metadata, body| self.codecs.decode_body(metadata, JSON, body),
        )
    }

    #[cfg(feature = "listener")]
    pub(crate) fn decode_durable(
        &self,
        record: &Received,
        scope: &ForeignScope,
    ) -> Result<Option<Envelope>, Error> {
        self.map_body(
            record,
            scope,
            None,
            DateTime::UNIX_EPOCH,
            |metadata, body| self.codecs.decode_retained_json(metadata, body),
        )
    }

    fn map_body(
        &self,
        record: &Received,
        scope: &ForeignScope,
        trusted_id: Option<Uuid>,
        timestamp_fallback: DateTime<Utc>,
        decode: impl FnOnce(EnvelopeMetadata, &[u8]) -> Result<Envelope, Error>,
    ) -> Result<Option<Envelope>, Error> {
        record.validate().map_err(|_| Error::Limits)?;
        let message = record.message();
        let Some(body) = message.payload() else {
            return Ok(None);
        };
        let created_at = match message.timestamp() {
            Timestamp::NotAvailable => timestamp_fallback,
            Timestamp::CreateTime(value) | Timestamp::LogAppendTime(value) => {
                DateTime::from_timestamp_millis(value).ok_or(Error::Malformed)?
            }
        };
        let mut headers = BTreeMap::new();
        if self.v7_headers {
            headers = v7_headers(message, Some(&self.headers)).map_err(|_| Error::Malformed)?;
        } else if let Some(native) = message.headers() {
            for header in native
                .iter()
                .filter(|header| self.headers.contains(header.key))
            {
                let value = header.value.ok_or(Error::Malformed)?;
                let value = std::str::from_utf8(value).map_err(|_| Error::Malformed)?;
                if headers
                    .insert(header.key.to_owned(), value.to_owned())
                    .is_some()
                {
                    return Err(Error::Malformed);
                }
            }
        }
        let metadata = EnvelopeMetadata {
            id: trusted_id.unwrap_or_else(|| scope.id(record)),
            contract: self.contract.to_owned(),
            version: self.version,
            created_at,
            correlation_id: None,
            causation_id: None,
            headers,
        };
        decode(metadata, body).map(Some)
    }

    /// Returns genuine JSON to pass to `Record::value` with the supplied
    /// headers. No protocol headers or envelope are injected. The headers
    /// are checked for reserved names and otherwise left unchanged.
    pub fn encode(&self, envelope: &Envelope, headers: &[Header]) -> Result<Vec<u8>, Error> {
        if envelope.contract() != self.contract || envelope.version() != self.version {
            return Err(Error::Unsupported);
        }
        if headers.iter().any(|header| reserved(header.name())) {
            return Err(Error::Reserved);
        }
        self.codecs.encode_body(envelope, JSON)
    }
}
