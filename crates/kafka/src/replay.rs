use std::time::Duration;

use raddle::wire::{Envelope, EnvelopeLimits, WireError};
use raddle_messaging::{BusError, ReceivingEndpoint};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use tokio::runtime::Handle;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::consumer_config::{configure_fetch, identifier};
use crate::record::validate_received;
use crate::{ClientSettings, ConsumerSettings, Error, Limits, Topic};

/// One explicitly selected topic partition, with an absolute offset window.
#[derive(Clone, Debug)]
pub struct ReplayRequest {
    topic: Topic,
    partition: i32,
    start: Option<i64>,
    end: Option<i64>,
    group: Option<String>,
}

impl ReplayRequest {
    /// Defaults to earliest retained through the captured broker high watermark.
    pub fn new(topic: Topic, partition: i32) -> Result<Self, Error> {
        if partition < 0 {
            return Err(Error::Configuration);
        }
        Ok(Self {
            topic,
            partition,
            start: None,
            end: None,
            group: None,
        })
    }

    /// Overrides the inclusive start and exclusive end, independently.
    /// Explicit bounds are clipped to the captured retained offset interval.
    pub fn with_offsets(mut self, start: Option<i64>, end: Option<i64>) -> Result<Self, Error> {
        if start.is_some_and(|start| start < 0)
            || end.is_some_and(|end| end < 0)
            || matches!((start, end), (Some(start), Some(end)) if start > end)
        {
            return Err(Error::Configuration);
        }
        self.start = start;
        self.end = end;
        Ok(self)
    }

    /// Uses an authorized replay group ID verbatim, without joining that group
    /// or consulting its committed offsets. The default derives a unique ID
    /// from the supplied live subscription's group.
    pub fn with_group_id(mut self, group: impl Into<String>) -> Result<Self, Error> {
        let group = group.into();
        if !identifier(&group) {
            return Err(Error::Configuration);
        }
        self.group = Some(group);
        Ok(self)
    }

    fn consumer_config(&self, settings: &ClientSettings, live: &ConsumerSettings) -> ClientConfig {
        let generated;
        let group = match self.group.as_deref() {
            Some(group) => group,
            None => {
                let suffix = format!("-replay-{}", Uuid::new_v4().simple());
                let prefix = &live.group[..live.group.floor_char_boundary(249 - suffix.len())];
                generated = format!("{prefix}{suffix}");
                &generated
            }
        };
        let mut native = settings.native.clone();
        native.remove("group.instance.id");
        native.remove("group.remote.assignor");
        native
            .set("group.protocol", "classic")
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .set("enable.partition.eof", "true");
        configure_fetch(&mut native, settings);
        native
    }
}

/// Completed replay for the requested partition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ReplayReport {
    /// Selected Kafka partition.
    pub partition: i32,
    /// Effective inclusive offset after clipping.
    pub start: i64,
    /// Effective exclusive offset fixed before the first dispatch.
    pub end: i64,
    /// Records accepted by the receiving endpoint, not a business effect count.
    pub records_replayed: u64,
}

/// An incomplete replay. Earlier endpoint admissions may already have effects.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReplayError {
    /// Native configuration, addressing or broker failure.
    #[error(transparent)]
    Kafka(#[from] Error),
    /// The window could not be completed within the configured replay deadline.
    #[error("Kafka replay deadline elapsed")]
    TimedOut,
    /// The record was a tombstone or exceeded native record bounds.
    #[error("Kafka replay record refused at offset {offset}")]
    Record {
        /// Record offset in the requested partition.
        offset: i64,
    },
    /// The Kafka payload was not a valid native Raddle envelope.
    #[error("invalid Kafka replay envelope at offset {offset}")]
    Decode {
        /// Record offset in the requested partition.
        offset: i64,
        /// Envelope validation failure.
        #[source]
        source: WireError,
    },
    /// The receiving endpoint refused the envelope or failed its inline handling.
    #[error("Kafka replay dispatch failed at offset {offset}")]
    Dispatch {
        /// Record offset in the requested partition.
        offset: i64,
        /// Original endpoint failure.
        #[source]
        source: BusError,
    },
}

/// Replays a fixed offset window through a configured receiving endpoint.
///
/// `live` must subscribe to the selected topic and supplies the default replay
/// group prefix. A separate consumer uses explicit assignment and neither stores
/// nor commits offsets. No live receiver is stopped or repositioned. Calls are
/// sequential within the window and stop on the first read or admission failure.
///
/// `Limits::deadline` bounds waiting for the snapshot and admissions. Dropping
/// the future stops further admissions; accepted work is not rolled back and
/// native I/O or cleanup may finish on its blocking worker. There is no saved
/// progress or automatic retry.
pub async fn replay(
    settings: &ClientSettings,
    live: &ConsumerSettings,
    request: &ReplayRequest,
    endpoint: &ReceivingEndpoint,
) -> Result<ReplayReport, ReplayError> {
    if !live.topics.contains(&request.topic) {
        return Err(Error::Configuration.into());
    }
    let config = request.consumer_config(settings, live);
    let limits = settings.limits;
    let deadline = Instant::now() + limits.deadline;
    let request = request.clone();
    let endpoint = endpoint.clone();
    let cancellation = CancellationToken::new();
    let _cancel_on_drop = cancellation.clone().drop_guard();
    let runtime = Handle::current();
    let task = tokio::task::spawn_blocking(move || {
        runtime.block_on(run(
            config,
            limits,
            request,
            endpoint,
            deadline,
            cancellation,
        ))
    });
    timeout_at(deadline, task)
        .await
        .map_err(|_| ReplayError::TimedOut)?
        .map_err(|_| Error::Native)?
}

// Runs on the blocking worker so native creation, polling and destruction
// cannot block an async worker, including when the caller drops its future.
async fn run(
    config: ClientConfig,
    limits: Limits,
    request: ReplayRequest,
    endpoint: ReceivingEndpoint,
    deadline: Instant,
    cancellation: CancellationToken,
) -> Result<ReplayReport, ReplayError> {
    let read_uncommitted = config.get("isolation.level") == Some("read_uncommitted");
    let topic = request.topic.as_str();
    let partition = request.partition;
    let consumer: BaseConsumer = config.create().map_err(|_| Error::Configuration)?;
    let wait = remaining(deadline, &cancellation)?;
    let (low, high) = if read_uncommitted {
        consumer.fetch_watermarks(topic, partition, wait)
    } else {
        // ListOffsets inherits the client's isolation. Use an unassigned
        // probe for the high watermark rather than capturing a lower LSO.
        let mut probe_config = config;
        probe_config.set("isolation.level", "read_uncommitted");
        let probe: BaseConsumer = probe_config.create().map_err(|_| Error::Configuration)?;
        probe.fetch_watermarks(topic, partition, wait)
    }
    .map_err(|_| Error::Native)?;
    if low < 0 || high < low {
        return Err(Error::Native.into());
    }
    let mut report = ReplayReport {
        partition,
        start: request.start.unwrap_or(low).clamp(low, high),
        end: request.end.unwrap_or(high).clamp(low, high),
        records_replayed: 0,
    };
    if report.start == report.end {
        return Ok(report);
    }

    let mut assignment = TopicPartitionList::with_capacity(1);
    assignment
        .add_partition_offset(topic, partition, Offset::Offset(report.start))
        .map_err(|_| Error::Configuration)?;
    consumer.assign(&assignment).map_err(|_| Error::Native)?;
    loop {
        let wait = remaining(deadline, &cancellation)?.min(Duration::from_millis(100));
        let message = match consumer.poll(wait) {
            None => continue,
            Some(Ok(message)) => message,
            Some(Err(KafkaError::PartitionEOF(at))) if at == partition => {
                // With read_committed, EOF can be the last stable offset,
                // below the captured high watermark. Require positive progress.
                if read_uncommitted || reached_end(&consumer, topic, partition, report.end)? {
                    break;
                }
                continue;
            }
            Some(Err(_)) => return Err(Error::Native.into()),
        };
        let offset = message.offset();
        if message.topic() != topic || message.partition() != partition || offset < report.start {
            return Err(Error::Native.into());
        }
        if offset >= report.end {
            break;
        }
        validate_received(&message, limits).map_err(|_| ReplayError::Record { offset })?;
        let payload = message.payload().ok_or(ReplayError::Record { offset })?;
        let envelope = Envelope::from_slice(
            payload,
            EnvelopeLimits {
                max_bytes: limits.max_record_bytes,
                max_headers: limits.max_headers,
            },
        )
        .map_err(|source| ReplayError::Decode { offset, source })?;
        drop(message);
        remaining(deadline, &cancellation)?;
        tokio::select! {
            biased;
            () = cancellation.cancelled() => return Err(ReplayError::TimedOut),
            result = endpoint.dispatch(envelope) => {
                result.map_err(|source| ReplayError::Dispatch { offset, source })?;
            }
        }
        report.records_replayed += 1;
        if offset + 1 == report.end {
            break;
        }
    }
    Ok(report)
}

fn reached_end(
    consumer: &BaseConsumer,
    topic: &str,
    partition: i32,
    end: i64,
) -> Result<bool, Error> {
    let position = consumer.position().map_err(|_| Error::Native)?;
    Ok(matches!(
        position.find_partition(topic, partition).map(|entry| entry.offset()),
        Some(Offset::Offset(position)) if position >= end
    ))
}

fn remaining(deadline: Instant, cancellation: &CancellationToken) -> Result<Duration, ReplayError> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if cancellation.is_cancelled() || remaining.is_zero() {
        return Err(ReplayError::TimedOut);
    }
    Ok(remaining)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{ClientConfig, ClientSettings, ConsumerSettings, Limits, ReplayRequest, Topic};
    use crate::{CommitStrategy, Membership};

    #[test]
    fn replay_group_is_explicit_or_unique_under_the_live_prefix() {
        let topic = Topic::try_new("orders").unwrap();
        let live = ConsumerSettings::try_new(
            "orders-listener",
            vec![topic.clone()],
            Membership::Consumer,
            Some("live-instance".into()),
            CommitStrategy::PerMessage,
        )
        .unwrap();
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", "127.0.0.1:9092")
            .set("security.protocol", "plaintext")
            .set("group.id", "orders-listener")
            .set("group.protocol", "consumer")
            .set("group.instance.id", "live-instance")
            .set("enable.auto.commit", "true")
            .set("enable.auto.offset.store", "true");
        let settings = ClientSettings::try_new(config, Limits::default()).unwrap();
        let request = ReplayRequest::new(topic, 0).unwrap();
        let first = request.consumer_config(&settings, &live);
        let second = request.consumer_config(&settings, &live);
        assert!(
            first
                .get("group.id")
                .unwrap()
                .starts_with("orders-listener-replay-")
        );
        assert_ne!(first.get("group.id"), second.get("group.id"));
        assert_eq!(first.get("group.instance.id"), None);
        assert_eq!(first.get("group.protocol"), Some("classic"));
        assert_eq!(first.get("enable.auto.commit"), Some("false"));
        assert_eq!(first.get("enable.auto.offset.store"), Some("false"));
        assert_eq!(first.get("auto.offset.reset"), Some("error"));
        let explicit = request.with_group_id("exact-replay-id").unwrap();
        assert_eq!(
            explicit.consumer_config(&settings, &live).get("group.id"),
            Some("exact-replay-id")
        );
        assert!(explicit.with_offsets(Some(5), Some(2)).is_err());
    }
}
