use rdkafka::message::Message;

use crate::{Error, Received};

/// Confluent numeric-ID framing, version zero. The caller supplies the
/// codec, writer schema, and any independently configured schema registry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SchemaFrame<'a> {
    /// Wire schema identifier.
    pub schema_id: u32,
    /// Actual encoded data after the magic byte and schema ID.
    pub payload: &'a [u8],
}

impl<'a> SchemaFrame<'a> {
    pub(crate) const PREFIX_BYTES: usize = 5;

    /// Borrows a version-zero payload without interpreting the schema ID or
    /// codec. Unknown magic bytes and truncated prefixes are refused.
    pub fn decode(bytes: &'a [u8]) -> Result<Self, Error> {
        let ([0, a, b, c, d], payload) = bytes.split_first_chunk::<5>().ok_or(Error::Rejected)?
        else {
            return Err(Error::Rejected);
        };
        Ok(Self {
            schema_id: u32::from_be_bytes([*a, *b, *c, *d]),
            payload,
        })
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(Self::PREFIX_BYTES + self.payload.len());
        bytes.push(0);
        bytes.extend_from_slice(&self.schema_id.to_be_bytes());
        bytes.extend_from_slice(self.payload);
        bytes
    }
}

impl Received {
    /// Reads a validated schema-ID record without settling it. Native null is
    /// a tombstone; a non-null empty Kafka value is an invalid frame.
    pub fn schema_frame(&self) -> Result<Option<SchemaFrame<'_>>, Error> {
        self.validate()?;
        self.message()
            .payload()
            .map(SchemaFrame::decode)
            .transpose()
    }
}
