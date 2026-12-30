use chrono::Utc;
use raddle::routing::WireMessageType;
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{Error, Result};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub tenant: String,
    pub source: String,
    pub contracts: Vec<Registration>,
    pub concurrency: Option<usize>,
    pub deadline_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Registration {
    pub name: String,
    pub version: u32,
    pub endpoint: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Contract {
    pub name: String,
    pub version: u32,
}

impl Contract {
    pub fn validate(&self) -> Result<WireMessageType> {
        WireMessageType::try_new(&self.name, self.version).map_err(|_| Error::Invalid)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Message {
    name: String,
    version: u32,
    payload: Value,
    pub reply: Option<Contract>,
    #[serde(default)]
    publish: bool,
}

impl Message {
    pub fn parse(bytes: &[u8]) -> Result<(Envelope, Option<Contract>, bool)> {
        let message: Self = serde_json::from_slice(bytes).map_err(|_| Error::Invalid)?;
        if message.publish && message.reply.is_some() {
            return Err(Error::Invalid);
        }
        if let Some(reply) = &message.reply {
            reply.validate()?;
        }
        let metadata = EnvelopeMetadata {
            id: Uuid::new_v4(),
            contract: message.name,
            version: message.version,
            created_at: Utc::now(),
            correlation_id: None,
            causation_id: None,
            headers: Default::default(),
        };
        let envelope = Envelope::from_parts(metadata, message.payload, EnvelopeLimits::default())
            .map_err(|_| Error::Invalid)?;
        envelope.require_plaintext().map_err(|_| Error::Invalid)?;
        Ok((envelope, message.reply, message.publish))
    }
}

#[derive(Serialize)]
pub(crate) struct Delivery<'a> {
    pub operation: i64,
    pub endpoint: &'a str,
    pub envelope: &'a Envelope,
    pub reply: Option<&'a Contract>,
}
