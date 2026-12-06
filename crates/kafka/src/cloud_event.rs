use raddle::wire::Envelope;
use raddle_serialization::Error;
use raddle_serialization::cloudevents::{Binding, EventMetadata, MappedEvent, Mapper};
use rdkafka::message::{Headers, Message};

use crate::{Header, Received, Record};

const STRUCTURED: &str = "application/cloudevents+json";

/// Standard CloudEvents 1.0 encoding on a Kafka record.
#[derive(Clone, Copy)]
pub enum CloudEventFormat {
    /// CloudEvents context and JSON data in the record value.
    Structured,
    /// `ce_` context headers and actual encoded data as the value.
    Binary,
}

/// Kafka payload and headers projected with a configured CloudEvents mapper.
pub struct CloudEventRecord {
    body: Vec<u8>,
    headers: Vec<Header>,
}

impl CloudEventRecord {
    /// Prepares Kafka transport bytes without changing the envelope, its
    /// external context, or any independently selected key/tenant. User
    /// headers can repeat, but cannot replace binding-owned headers.
    pub fn encode(
        mapper: &Mapper,
        format: CloudEventFormat,
        envelope: &Envelope,
        external: &EventMetadata,
        mut user_headers: Vec<Header>,
    ) -> Result<Self, Error> {
        if user_headers.len() > 256 {
            return Err(Error::Limits);
        }
        if user_headers
            .iter()
            .any(|header| binding_header(header.name()))
        {
            return Err(Error::Malformed);
        }
        let (body, context) = match format {
            CloudEventFormat::Structured => (
                mapper.encode_structured(envelope, external)?,
                vec![("content-type".into(), STRUCTURED.as_bytes().to_vec())],
            ),
            CloudEventFormat::Binary => {
                let event = mapper.encode_binary(Binding::Kafka, envelope, external)?;
                (event.body, event.headers)
            }
        };
        let mut headers = context
            .into_iter()
            .map(|(name, bytes)| Header::try_new(name, Some(bytes)).map_err(|_| Error::Limits))
            .collect::<Result<Vec<_>, _>>()?;
        headers.append(&mut user_headers);
        Ok(Self { body, headers })
    }

    /// Borrows a record to send through the normal confirmed Kafka publisher.
    pub fn record<'a>(&'a self, key: Option<&'a [u8]>) -> Record<'a> {
        Record::value(key, &self.body, &self.headers)
    }
}

impl Received {
    /// Projects one standard CloudEvent with explicitly registered aliases and
    /// identity. The configured origin remains independent of all wire fields.
    /// Other native headers remain accessible on `message()`; mapping does
    /// not acknowledge, mutate, or authenticate the original.
    pub fn cloud_event(&self, mapper: &Mapper) -> Result<Option<MappedEvent>, Error> {
        self.validate().map_err(|_| Error::Limits)?;
        let Some(body) = self.message().payload() else {
            return Ok(None);
        };
        let mut content_type = None;
        let mut binary_attributes = false;
        let mut headers = Vec::new();
        if let Some(native) = self.message().headers() {
            for header in native.iter() {
                if binding_header(header.key) && header.value.is_none() {
                    return Err(Error::Malformed);
                }
                let value = header.value.unwrap_or_default();
                if header.key == "content-type" {
                    let media = std::str::from_utf8(value).map_err(|_| Error::Malformed)?;
                    if content_type.replace(media).is_some() {
                        return Err(Error::Malformed);
                    }
                } else if binding_header(header.key) {
                    binary_attributes = true;
                }
                headers.push((header.key.to_owned(), value.to_vec()));
            }
        }
        if content_type == Some(STRUCTURED) {
            if binary_attributes {
                return Err(Error::Malformed);
            }
            mapper.decode_structured(STRUCTURED, body).map(Some)
        } else {
            mapper
                .decode_binary(Binding::Kafka, &headers, body)
                .map(Some)
        }
    }
}

fn binding_header(name: &str) -> bool {
    name == "content-type" || name.starts_with("ce_") || name.starts_with("ce-")
}
