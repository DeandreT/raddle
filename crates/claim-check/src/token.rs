use std::fmt;
use std::sync::Arc;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{Error, Payload, Put};

const VERSION: u8 = 1;
const MAX_TOKEN: usize = 1024;
const MAX_MIME: usize = 128;
const MAX_PAYLOAD: usize = 64 * 1024 * 1024;
type Seal = Hmac<Sha256>;

/// Tenant scope supplied by a trusted application boundary.
#[derive(Clone, Eq, PartialEq)]
pub struct Tenant(String);

impl Tenant {
    /// Accepts bounded identifiers without control characters. This does not
    /// authenticate the identifier or authorize access to the tenant.
    pub fn new(tenant: impl Into<String>) -> Result<Self, Error> {
        let tenant = tenant.into();
        if tenant.is_empty() || tenant.len() > 128 || tenant.chars().any(char::is_control) {
            return Err(Error::Invalid);
        }
        Ok(Self(tenant))
    }
}

/// Storage capability to serialize inside a carrier. It does not authenticate tenant identity.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Token(String);

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(..)")
    }
}

/// Stable store ID, namespace key and object byte limit. Keep the key across reopen
/// and keep the prior key available until tokens issued with it have drained.
#[derive(Clone)]
pub struct Authority {
    id: Uuid,
    key: Arc<[u8; 32]>,
    max_bytes: usize,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    version: u8,
    pub id: Uuid,
    pub expires: i64,
    pub content_type: String,
    pub length: usize,
    hash: [u8; 32],
}

impl Authority {
    /// Builds a stable authority. Use an independently generated random 32-byte key.
    /// Scope IDs must be distinct for separate physical stores.
    pub fn new(id: Uuid, key: [u8; 32], max_bytes: usize) -> Result<Self, Error> {
        if id.is_nil() || key == [0; 32] || !(1..=MAX_PAYLOAD).contains(&max_bytes) {
            return Err(Error::Invalid);
        }
        Ok(Self {
            id,
            key: Arc::new(key),
            max_bytes,
        })
    }

    pub(crate) fn issue(&self, tenant: &Tenant, put: Put<'_>) -> Result<(Token, Record), Error> {
        if put.id.is_nil() || put.bytes.len() > self.max_bytes || !valid_mime(put.content_type) {
            return Err(Error::Invalid);
        }
        let record = Record {
            version: VERSION,
            id: put.id,
            expires: put.retain_until.timestamp_millis(),
            content_type: put.content_type.to_owned(),
            length: put.bytes.len(),
            hash: Sha256::digest(put.bytes).into(),
        };
        let body = serde_json::to_vec(&record).map_err(|_| Error::Invalid)?;
        let mut seal = self.seal(tenant, b"token")?;
        seal.update(&body);
        let key = seal.finalize().into_bytes();
        let mut encoded = URL_SAFE_NO_PAD.encode(body);
        encoded.push('.');
        URL_SAFE_NO_PAD.encode_string(key, &mut encoded);
        if encoded.len() > MAX_TOKEN {
            return Err(Error::Invalid);
        }
        Ok((Token(encoded), record))
    }

    pub(crate) fn verify(&self, tenant: &Tenant, token: &Token) -> Result<Record, Error> {
        if token.0.len() > MAX_TOKEN {
            return Err(Error::Token);
        }
        let (body, tag) = token.0.split_once('.').ok_or(Error::Token)?;
        let body = URL_SAFE_NO_PAD.decode(body).map_err(|_| Error::Token)?;
        let tag = URL_SAFE_NO_PAD.decode(tag).map_err(|_| Error::Token)?;
        let mut seal = self.seal(tenant, b"token")?;
        seal.update(&body);
        seal.verify_slice(&tag).map_err(|_| Error::Token)?;
        let record: Record = serde_json::from_slice(&body).map_err(|_| Error::Token)?;
        if record.version != VERSION
            || record.id.is_nil()
            || record.length > self.max_bytes
            || !valid_mime(&record.content_type)
        {
            return Err(Error::Token);
        }
        Ok(record)
    }

    pub(crate) fn namespace(&self, tenant: &Tenant) -> Result<String, Error> {
        Ok(URL_SAFE_NO_PAD.encode(self.seal(tenant, b"namespace")?.finalize().into_bytes()))
    }

    pub(crate) fn seal(&self, tenant: &Tenant, purpose: &[u8]) -> Result<Seal, Error> {
        let mut mac = Seal::new_from_slice(self.key.as_slice()).map_err(|_| Error::Invalid)?;
        mac.update(b"raddle.claim-check.v1\0");
        mac.update(purpose);
        mac.update(self.id.as_bytes());
        mac.update(&(tenant.0.len() as u64).to_be_bytes());
        mac.update(tenant.0.as_bytes());
        Ok(mac)
    }
}

impl Token {
    pub(crate) fn name(&self, record: &Record) -> String {
        let digest = URL_SAFE_NO_PAD.encode(Sha256::digest(self.0.as_bytes()));
        format!("{}.{}.claim", record.expires, digest)
    }

    /// Providers must issue tokens for the submitted retention deadline.
    #[cfg(feature = "tcp")]
    pub(crate) fn expiry_ms(&self) -> Result<i64, Error> {
        Ok(self.unverified_record()?.expires)
    }

    /// Use only after `Store::load` authenticated this exact token.
    #[cfg(feature = "tcp")]
    pub(crate) fn reference_id(&self) -> Result<Uuid, Error> {
        Ok(self.unverified_record()?.id)
    }

    #[cfg(feature = "tcp")]
    fn unverified_record(&self) -> Result<Record, Error> {
        if self.0.len() > MAX_TOKEN {
            return Err(Error::Token);
        }
        let (body, _) = self.0.split_once('.').ok_or(Error::Token)?;
        let body = URL_SAFE_NO_PAD.decode(body).map_err(|_| Error::Token)?;
        serde_json::from_slice(&body).map_err(|_| Error::Token)
    }
}

impl Record {
    pub(crate) fn missing(&self) -> Error {
        if self.expires <= chrono::Utc::now().timestamp_millis() {
            Error::Expired
        } else {
            Error::Missing
        }
    }

    pub(crate) fn payload(self, bytes: Vec<u8>) -> Result<Payload, Error> {
        let hash: [u8; 32] = Sha256::digest(&bytes).into();
        if bytes.len() != self.length || hash != self.hash {
            return Err(Error::Corrupt);
        }
        Ok(Payload {
            bytes,
            content_type: self.content_type,
        })
    }
}

pub(crate) fn expires(name: &str) -> Option<i64> {
    let (expires, digest) = name.strip_suffix(".claim")?.split_once('.')?;
    if digest.len() != 43
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return None;
    }
    expires.parse().ok()
}

pub(crate) fn valid_mime(value: &str) -> bool {
    value.len() <= MAX_MIME
        && value.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
        && value.parse::<mime::Mime>().is_ok()
}
