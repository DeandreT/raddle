use chrono::{DateTime, Utc};
use rdkafka::message::{Headers, Message};
use serde::{Deserialize, Serialize};

use crate::{Error, Header, Publication, Record, Settlement};

/// Failure metadata collected by the local handler, not read from Kafka headers.
#[derive(Clone, Copy)]
pub struct Failure<'a> {
    /// Type of the local handler failure.
    pub exception_type: &'a str,
    /// The local diagnostic message.
    pub message: &'a str,
    /// Stack text, truncated to 8,192 Unicode characters.
    pub stack: &'a str,
    /// Time at which this attempt failed.
    pub failed_at: DateTime<Utc>,
    /// Total attempts, including the failing attempt.
    pub attempts: u32,
}

/// Confirmed copy and the independent outcome of original offset settlement.
///
/// A settlement failure after a confirmed copy requires offset-only retry.
/// Process loss between those two operations can duplicate the copy on redelivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FailureHandoff {
    /// Broker-confirmed coordinates of the copy.
    pub publication: Publication,
    /// Outcome of marking the original complete under the receiver policy.
    pub settlement: Result<Settlement, Error>,
}

impl Failure<'_> {
    pub(crate) fn headers(&self, original: &impl Message) -> Result<Vec<Header>, Error> {
        self.headers_for(original, &Origin::from_message(original))
    }

    pub(crate) fn headers_for(
        &self,
        message: &impl Message,
        original: &Origin,
    ) -> Result<Vec<Header>, Error> {
        if self.attempts == 0
            || self.exception_type.is_empty()
            || self.exception_type.len() > 1024
            || self.message.len() > 8192
        {
            return Err(Error::Rejected);
        }
        let mut result = Vec::new();
        if let Some(headers) = message.headers() {
            for header in headers.iter().take(original.header_count) {
                result.push(Header::try_new(
                    header.key,
                    header.value.map(<[u8]>::to_vec),
                )?);
            }
        }
        for (name, value) in [
            ("exception-type", self.exception_type.as_bytes().to_vec()),
            ("exception-message", self.message.as_bytes().to_vec()),
            (
                "exception-stack",
                self.stack
                    .chars()
                    .take(8192)
                    .collect::<String>()
                    .into_bytes(),
            ),
            (
                "failed-at",
                self.failed_at.timestamp_millis().to_string().into_bytes(),
            ),
            ("original-destination", original.topic.as_bytes().to_vec()),
            (
                "original-partition",
                original.partition.to_string().into_bytes(),
            ),
            ("original-offset", original.offset.to_string().into_bytes()),
            ("attempts", self.attempts.to_string().into_bytes()),
        ] {
            result.push(Header::try_new(name, Some(value))?);
        }
        Ok(result)
    }
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Origin {
    pub(crate) topic: String,
    pub(crate) partition: i32,
    pub(crate) offset: i64,
    pub(crate) header_count: usize,
}

impl Origin {
    pub(crate) fn from_message(record: &impl Message) -> Self {
        Self {
            topic: record.topic().into(),
            partition: record.partition(),
            offset: record.offset(),
            header_count: record.headers().map_or(0, Headers::count),
        }
    }
}

pub(crate) fn record<'a>(original: &'a impl Message, headers: &'a [Header]) -> Record<'a> {
    Record {
        key: original.key(),
        value: original.payload(),
        headers,
    }
}
