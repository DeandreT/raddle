use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pulsar::producer::Message;

use crate::{Error, HeldMessage, Publisher, Receiver, Topic, native};

const ORIGIN: &str = "original-destination";
const ATTEMPTS: &str = "attempts";

/// Bounded retry delays and explicit destinations for one persistent source.
pub struct RetryLetters {
    pub(crate) source: Topic,
    pub(crate) retry: Topic,
    pub(crate) dead: Topic,
    delays: Vec<Duration>,
}

impl RetryLetters {
    /// Creates a plan with one to eight positive delays, at most seven days
    /// each. All three distinct logical topics must share a namespace.
    pub fn new(
        source: Topic,
        retry: Topic,
        dead: Topic,
        delays: Vec<Duration>,
    ) -> Result<Self, Error> {
        if source == retry
            || source == dead
            || retry == dead
            || namespace(&source) != namespace(&retry)
            || namespace(&source) != namespace(&dead)
            || [&source, &retry, &dead]
                .iter()
                .any(|topic| physical_partition(topic.as_str()))
            || !(1..=8).contains(&delays.len())
            || delays
                .iter()
                .any(|delay| delay.is_zero() || *delay > Duration::from_secs(604_800))
        {
            return Err(Error::Invalid("invalid retry-letter plan"));
        }
        Ok(Self {
            source,
            retry,
            dead,
            delays,
        })
    }
}

/// Locally collected handler diagnostics for a retry or dead-letter copy.
pub struct Failure<'a> {
    /// Failure type or application code.
    pub exception_type: &'a str,
    /// Short failure message.
    pub message: &'a str,
    /// Diagnostic stack, truncated to 8,192 Unicode characters.
    pub stack: &'a str,
    /// Local handler failure time, serialized as Unix milliseconds.
    pub failed_at: SystemTime,
}

/// Positively confirmed copy and the separate original ACK queue outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetryHandoff {
    /// Next handler attempt if scheduled, or `None` for a terminal copy.
    pub next_attempt: Option<u32>,
    /// Whether the SDK queued the original ACK. No broker ACK receipt is available.
    pub source_ack_queued: bool,
}

/// One durable receiver and the two publishers used by its retry-letter plan.
pub struct RetryReceiver {
    inner: Receiver,
    retry: Publisher,
    dead: Publisher,
    plan: RetryLetters,
}

impl RetryReceiver {
    pub(crate) fn new(
        inner: Receiver,
        retry: Publisher,
        dead: Publisher,
        plan: RetryLetters,
    ) -> Self {
        Self {
            inner,
            retry,
            dead,
            plan,
        }
    }

    /// Holds one original or retry letter. Dropping the result does not ACK.
    pub async fn receive(&mut self, wait: Duration) -> Result<Option<RetryDelivery<'_>>, Error> {
        let Some(held) = self.inner.receive(wait).await? else {
            return Ok(None);
        };
        Ok(Some(RetryDelivery {
            held,
            retry: &self.retry,
            dead: &self.dead,
            plan: &self.plan,
        }))
    }

    /// Closes the receiver and both producers without deleting durable cursors.
    pub async fn close(self) -> Result<(), Error> {
        let receive = self.inner.close().await;
        let retry = self.retry.close().await;
        let dead = self.dead.close().await;
        receive.and(retry).and(dead)
    }
}

/// One held delivery with access to the configured, same-connection handoff.
pub struct RetryDelivery<'a> {
    held: HeldMessage<'a>,
    retry: &'a Publisher,
    dead: &'a Publisher,
    plan: &'a RetryLetters,
}

impl<'a> RetryDelivery<'a> {
    /// Borrows the held input for the ordinary bounded envelope and native decoders.
    pub fn message(&self) -> &HeldMessage<'a> {
        &self.held
    }

    /// Gives the caller the original for ordinary ACK or native redelivery.
    pub fn into_held(self) -> HeldMessage<'a> {
        self.held
    }

    /// Returns the current attempt. The source always starts at one; only the
    /// configured retry topic provides the count for subsequent attempts.
    pub fn attempt(&self) -> Result<u32, Error> {
        if matches_topic(&self.plan.source, self.held.topic()) {
            return Ok(1);
        }
        let properties = &self.held.message.metadata().properties;
        let mut attempts = properties
            .iter()
            .filter(|property| property.key == ATTEMPTS);
        let count = attempts
            .next()
            .and_then(|property| property.value.parse::<u32>().ok());
        let origin = properties
            .iter()
            .filter(|property| property.key == ORIGIN)
            .map(|property| property.value.as_str());
        if !matches_topic(&self.plan.retry, self.held.topic())
            || attempts.next().is_some()
            || !origin.eq([self.plan.source.as_str()])
        {
            return Err(Error::Invalid("invalid retry letter"));
        }
        count
            .filter(|count| (1..=self.plan.delays.len() as u32).contains(count))
            .map(|count| count + 1)
            .ok_or(Error::Invalid("invalid retry attempt"))
    }

    /// Confirms a native delayed retry or terminal copy before attempting ACK.
    ///
    /// This profile copies canonical Raddle envelopes. Foreign schema or
    /// ambiguous properties are refused with the original unsettled. A failed
    /// or canceled send may have landed; the original stays unacknowledged and
    /// a later broker redelivery may duplicate the copy.
    pub async fn fail(self, failure: Failure<'_>) -> Result<RetryHandoff, Error> {
        let attempt = self.attempt()?;
        let delay = self.plan.delays.get((attempt - 1) as usize);
        let (publisher, alias, next_attempt) = match delay {
            Some(_) => (self.retry, "retry", Some(attempt + 1)),
            None => (self.dead, "dead", None),
        };
        let rejected = Error::Invalid("invalid retry diagnostic or envelope");
        if failure.exception_type.is_empty()
            || failure.exception_type.len() > 1024
            || failure.message.len() > 4096
            || self.held.decode().is_err()
        {
            return Err(rejected);
        }
        let message = &self.held.message;
        let metadata = message.metadata();
        if metadata
            .schema_version
            .as_ref()
            .is_some_and(|version| !version.is_empty())
        {
            return Err(Error::Invalid(
                "retry letters require canonical envelopes without a foreign schema",
            ));
        }
        let application = metadata.properties.iter().filter(|property| {
            !matches!(
                property.key.as_str(),
                ATTEMPTS
                    | ORIGIN
                    | "exception-type"
                    | "exception-message"
                    | "exception-stack"
                    | "failed-at"
            )
        });
        if !native::bounded(
            &message.payload.data,
            metadata.partition_key.as_deref(),
            application
                .clone()
                .map(|prop| (prop.key.as_str(), prop.value.as_str())),
        ) || metadata
            .ordering_key
            .as_ref()
            .is_some_and(|key| key.len() > 256)
        {
            return Err(Error::Invalid("invalid native delivery"));
        }
        let mut properties = std::collections::HashMap::new();
        for property in application {
            if properties
                .insert(property.key.clone(), property.value.clone())
                .is_some()
            {
                return Err(Error::Invalid("duplicate native properties"));
            }
        }
        properties.extend([
            (ATTEMPTS.into(), attempt.to_string()),
            (ORIGIN.into(), self.plan.source.as_str().to_owned()),
            ("exception-type".into(), failure.exception_type.to_owned()),
            ("exception-message".into(), failure.message.to_owned()),
            (
                "exception-stack".into(),
                failure.stack.chars().take(8192).collect(),
            ),
            ("failed-at".into(), millis(failure.failed_at)?.to_string()),
        ]);
        let deliver_at_time = delay
            .map(|delay| {
                let instant = SystemTime::now()
                    .checked_add(*delay)
                    .ok_or(Error::Invalid("invalid retry time"))?;
                millis(instant)
            })
            .transpose()?;
        publisher
            .send_message(
                alias,
                Message {
                    payload: message.payload.data.clone(),
                    properties,
                    partition_key: metadata.partition_key.clone(),
                    partition_key_b64_encoded: metadata.partition_key_b64_encoded,
                    ordering_key: metadata.ordering_key.clone(),
                    event_time: metadata.event_time,
                    deliver_at_time,
                    ..Default::default()
                },
            )
            .await
            .map_err(|_| Error::Broker)?;
        Ok(RetryHandoff {
            next_attempt,
            source_ack_queued: self.held.complete().await.is_ok(),
        })
    }
}

fn millis(time: SystemTime) -> Result<i64, Error> {
    let invalid = || Error::Invalid("invalid retry time");
    let elapsed = time.duration_since(UNIX_EPOCH).map_err(|_| invalid())?;
    i64::try_from(elapsed.as_nanos().div_ceil(1_000_000)).map_err(|_| invalid())
}

fn physical_partition(name: &str) -> bool {
    name.rsplit_once("-partition-")
        .is_some_and(|(_, index)| index.parse::<u32>().is_ok())
}

fn namespace(topic: &Topic) -> Option<&str> {
    topic
        .as_str()
        .rsplit_once('/')
        .map(|(namespace, _)| namespace)
}

fn matches_topic(topic: &Topic, native: &str) -> bool {
    native == topic.as_str()
        || native
            .strip_prefix(topic.as_str())
            .is_some_and(|partition| {
                partition
                    .strip_prefix("-partition-")
                    .is_some_and(|index| index.parse::<u32>().is_ok())
            })
}
