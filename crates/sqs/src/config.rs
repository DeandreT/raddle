use std::future::Future;
use std::time::Duration;

use aws_sdk_sqs::Client;
use aws_sdk_sqs::config::retry::RetryConfig;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use raddle::wire::Envelope;
use url::Url;
use uuid::Uuid;

use crate::Error;

pub(crate) const MAX_VISIBILITY: u32 = 43_200;
pub(crate) const NATIVE_BATCH: usize = 10;

/// Case-sensitive SQS queue name, optionally ending in `.fifo`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueueName(String);

impl QueueName {
    /// Validates the complete AWS name, including any caller-supplied prefix.
    pub fn new(name: impl Into<String>) -> Result<Self, Error> {
        let name = name.into();
        let stem = name.strip_suffix(".fifo").unwrap_or(&name);
        if stem.is_empty() || name.len() > 80 || !valid_stem(stem) {
            return Err(Error::Configuration);
        }
        Ok(Self(name))
    }

    /// The configured, case-sensitive name.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether this name denotes a FIFO queue.
    pub fn is_fifo(&self) -> bool {
        self.0.ends_with(".fifo")
    }
}

fn valid_stem(name: &str) -> bool {
    name.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

/// Trusted queue URL selected by the application or returned by SQS.
#[derive(Clone, Eq, PartialEq)]
pub struct Queue {
    url: String,
    name: QueueName,
}

impl Queue {
    /// Parses a queue URL. HTTPS is required except on loopback.
    pub fn from_url(value: impl Into<String>) -> Result<Self, Error> {
        let value = value.into();
        let url = Url::parse(&value).map_err(|_| Error::Configuration)?;
        let loopback = match url.host() {
            Some(url::Host::Domain("localhost")) => true,
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if url.host().is_none()
            || (url.scheme() != "https" && !(url.scheme() == "http" && loopback))
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Error::Configuration);
        }
        let name = QueueName::new(url.path().rsplit('/').next().unwrap_or_default())?;
        Ok(Self { url: value, name })
    }

    /// The validated queue name.
    pub fn name(&self) -> &QueueName {
        &self.name
    }

    /// The native URL, for explicit topology and SDK use.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Chooses native delay only where SQS can represent the whole interval.
    /// Past dates are immediate; FIFO and longer waits belong to durable scheduling.
    pub fn schedule(&self, not_before: DateTime<Utc>, now: DateTime<Utc>) -> Schedule {
        let remaining = not_before.signed_duration_since(now);
        if remaining <= ChronoDuration::zero() {
            Schedule::Immediate
        } else if self.name.is_fifo() || remaining > ChronoDuration::seconds(900) {
            Schedule::Durable
        } else {
            let whole_seconds = remaining.num_seconds() as u16;
            // Round upward so a subsecond part never sends earlier than requested.
            Schedule::Native(whole_seconds + u16::from(remaining.subsec_nanos() != 0))
        }
    }
}

/// Where an application should schedule a publication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Schedule {
    /// Send now.
    Immediate,
    /// Pass this delay to the standard SQS route.
    Native(u16),
    /// Retain the publication in a durable scheduled outbox until it is due.
    Durable,
}

impl std::fmt::Debug for Queue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Queue")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Local operation timeout; long poll wait is added separately.
#[derive(Clone, Copy, Debug)]
pub struct Timing(Duration);

impl Default for Timing {
    fn default() -> Self {
        Self(Duration::from_secs(10))
    }
}

impl Timing {
    /// Creates a bounded request deadline, between 1 ms and 5 minutes.
    pub fn new(timeout: Duration) -> Result<Self, Error> {
        if !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout) {
            return Err(Error::Configuration);
        }
        Ok(Self(timeout))
    }

    /// Configured deadline before adding a long polling wait.
    pub fn timeout(self) -> Duration {
        self.0
    }

    pub(crate) async fn run<T>(self, operation: impl Future<Output = T>) -> Result<T, Error> {
        tokio::time::timeout(self.0, operation)
            .await
            .map_err(|_| Error::Uncertain)
    }
}

/// Per-publication broker options shared by SQS and SNS.
#[derive(Clone, Copy, Debug, Default)]
pub struct DeliveryOptions<'a> {
    /// Broker group, not an authenticated tenant identifier.
    pub group: Option<&'a str>,
    /// FIFO deduplication key override; defaults to the envelope's stable ID.
    pub deduplication: Option<&'a str>,
    /// SQS standard per-message delay in seconds (0–900).
    pub delay_seconds: u16,
}

impl DeliveryOptions<'_> {
    /// Validates AWS group/deduplication keys and resolves the FIFO default ID.
    pub fn keys(self, fifo: bool, id: Uuid) -> Result<(Option<String>, Option<String>), Error> {
        fn key(input: &str) -> bool {
            !input.is_empty() && input.len() <= 128 && input.bytes().all(|b| b.is_ascii_graphic())
        }
        if self.group.is_some_and(|group| !key(group))
            || (fifo && self.deduplication.is_some_and(|dedup| !key(dedup)))
        {
            return Err(Error::Rejected);
        }
        let group = self.group.map(str::to_owned);
        if fifo && group.is_none() {
            return Err(Error::Rejected);
        }
        let dedup = fifo.then(|| {
            self.deduplication
                .map(str::to_owned)
                .unwrap_or_else(|| id.to_string())
        });
        Ok((group, dedup))
    }
}

/// Resolves the envelope's native group against an explicit per-send AWS group.
/// Route defaults apply after this check. AWS has no separate dispatch partition key.
pub fn project_broker_group<'a>(
    envelope: &'a Envelope,
    explicit_group: Option<&'a str>,
) -> Result<Option<&'a str>, Error> {
    let Some(dispatch) = envelope.dispatch() else {
        return Ok(explicit_group);
    };
    if dispatch.partition_key().is_some() || envelope.require_plaintext().is_err() {
        return Err(Error::Rejected);
    }
    let native_group = dispatch.group().map(raddle::grouping::GroupId::as_str);
    if let (Some(native), Some(explicit)) = (native_group, explicit_group)
        && native != explicit
    {
        return Err(Error::Rejected);
    }
    Ok(native_group.or(explicit_group))
}

pub(crate) fn client_without_retries(client: &Client) -> Client {
    // After an unseen acceptance, a later definitive refusal applies only to
    // the later attempt. Keep native retries under the caller's ownership.
    Client::from_conf(
        client
            .config()
            .to_builder()
            .retry_config(RetryConfig::disabled())
            .build(),
    )
}
