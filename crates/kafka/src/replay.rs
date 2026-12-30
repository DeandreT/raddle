use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::KafkaRecordCoordinates;
use raddle::wire::{Envelope, EnvelopeLimits, WireError};
use raddle_messaging::{BusError, ReceivingEndpoint};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use tokio::runtime::Handle;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::consumer_config::{configure_fetch, identifier};
use crate::record::validate_received;
use crate::{ClientSettings, ConsumerSettings, Error, Limits, Topic};

/// One explicitly selected topic partition, with a bounded replay window.
#[derive(Clone, Debug)]
pub struct ReplayRequest {
    topic: Topic,
    partition: i32,
    options: ReplayOptions,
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
            options: ReplayOptions::default(),
        })
    }

    /// Overrides the inclusive start and exclusive end, independently.
    /// Explicit bounds are clipped to the captured retained offset interval.
    /// An edge cannot have both an offset and a timestamp.
    pub fn with_offsets(mut self, start: Option<i64>, end: Option<i64>) -> Result<Self, Error> {
        self.options.set_offsets(start, end)?;
        Ok(self)
    }

    /// Resolves inclusive start and exclusive end by Kafka record timestamp at
    /// millisecond precision. An edge cannot have both a timestamp and an
    /// offset. Timestamps before the Unix epoch are invalid. A lookup with no
    /// match falls back to the captured high watermark.
    pub fn with_timestamps(
        mut self,
        start: Option<DateTime<Utc>>,
        end: Option<DateTime<Utc>>,
    ) -> Result<Self, Error> {
        self.options.set_timestamps(start, end)?;
        Ok(self)
    }

    /// Uses an authorized replay group ID verbatim, without joining that group
    /// or consulting its committed offsets. The default derives a unique ID
    /// from the configured replay group prefix; see [`TopicReplayRequest::native_config`].
    pub fn with_group_id(mut self, group: impl Into<String>) -> Result<Self, Error> {
        self.options.set_group_id(group.into())?;
        Ok(self)
    }
}

/// A bounded topic replay across all or a selected subset of its partitions.
#[derive(Clone, Debug)]
pub struct TopicReplayRequest {
    topic: Topic,
    partitions: Vec<i32>,
    options: ReplayOptions,
}

impl TopicReplayRequest {
    /// Selects all partitions, from each one's earliest retained offset through
    /// its captured high watermark.
    pub fn new(topic: Topic) -> Self {
        Self {
            topic,
            partitions: Vec::new(),
            options: ReplayOptions::default(),
        }
    }

    /// Selects the intersection with the broker's current partition IDs.
    /// An empty slice selects all partitions. Duplicates and unknown IDs do not
    /// add work; negative IDs are invalid.
    pub fn with_partitions(mut self, partitions: &[i32]) -> Result<Self, Error> {
        if partitions.iter().any(|&partition| partition < 0) {
            return Err(Error::Configuration);
        }
        self.partitions = partitions.to_vec();
        self.partitions.sort_unstable();
        self.partitions.dedup();
        Ok(self)
    }

    /// Sets the same inclusive start and exclusive end on each selected
    /// partition, clipped independently to its captured retained interval.
    /// An edge cannot have both an offset and a timestamp.
    pub fn with_offsets(mut self, start: Option<i64>, end: Option<i64>) -> Result<Self, Error> {
        self.options.set_offsets(start, end)?;
        Ok(self)
    }

    /// Resolves each timestamp independently for each selected partition.
    /// The first record at or after the timestamp defines the edge; the start
    /// includes that offset and the end excludes it. A missing match uses the
    /// captured high watermark. See [`ReplayRequest::with_timestamps`].
    pub fn with_timestamps(
        mut self,
        start: Option<DateTime<Utc>>,
        end: Option<DateTime<Utc>>,
    ) -> Result<Self, Error> {
        self.options.set_timestamps(start, end)?;
        Ok(self)
    }

    /// Uses an authorized group ID verbatim without joining the group or
    /// consulting its committed offsets.
    pub fn with_group_id(mut self, group: impl Into<String>) -> Result<Self, Error> {
        self.options.set_group_id(group.into())?;
        Ok(self)
    }

    /// Resolves the provider configuration used at replay startup, without I/O.
    /// It may contain credentials. A generated ID is fresh on each resolution;
    /// use `with_group_id` for a literal ID.
    ///
    /// The generated prefix comes from the application-supplied subscription,
    /// whether it listens to one topic or several. For a live-tail subscription,
    /// replay skips its ephemeral ID and uses the client's `group.id` if
    /// configured, otherwise the service name used to configure live tail.
    pub fn native_config(
        &self,
        settings: &ClientSettings,
        live: &ConsumerSettings,
    ) -> Result<ClientConfig, Error> {
        self.options.consumer_config(settings, live, &self.topic)
    }
}

#[derive(Clone, Debug, Default)]
struct ReplayOptions {
    start: Option<i64>,
    end: Option<i64>,
    start_time_ms: Option<i64>,
    end_time_ms: Option<i64>,
    group: Option<String>,
}

impl ReplayOptions {
    fn set_offsets(&mut self, start: Option<i64>, end: Option<i64>) -> Result<(), Error> {
        if start.is_some_and(|start| start < 0)
            || end.is_some_and(|end| end < 0)
            || matches!((start, end), (Some(start), Some(end)) if start > end)
            || (start.is_some() && self.start_time_ms.is_some())
            || (end.is_some() && self.end_time_ms.is_some())
        {
            return Err(Error::Configuration);
        }
        self.start = start;
        self.end = end;
        Ok(())
    }

    fn set_timestamps(
        &mut self,
        start: Option<DateTime<Utc>>,
        end: Option<DateTime<Utc>>,
    ) -> Result<(), Error> {
        let start = start.map(|time| time.timestamp_millis());
        let end = end.map(|time| time.timestamp_millis());
        // Negative ListOffsets timestamps are Kafka's special offset selectors.
        if start.is_some_and(|time| time < 0)
            || end.is_some_and(|time| time < 0)
            || (start.is_some() && self.start.is_some())
            || (end.is_some() && self.end.is_some())
        {
            return Err(Error::Configuration);
        }
        self.start_time_ms = start;
        self.end_time_ms = end;
        Ok(())
    }

    fn set_group_id(&mut self, group: String) -> Result<(), Error> {
        if !identifier(&group) {
            return Err(Error::Configuration);
        }
        self.group = Some(group);
        Ok(())
    }

    fn consumer_config(
        &self,
        settings: &ClientSettings,
        live: &ConsumerSettings,
        topic: &Topic,
    ) -> Result<ClientConfig, Error> {
        if !live.topics.contains(topic) {
            return Err(Error::Configuration);
        }
        let generated;
        let group = match self.group.as_deref() {
            Some(group) => group,
            None => {
                let suffix = format!("-replay-{}", Uuid::new_v4().simple());
                let prefix = match live.tail_service.as_deref() {
                    Some(service) => settings
                        .native
                        .get("group.id")
                        .filter(|group| !group.is_empty())
                        .unwrap_or(service),
                    None => &live.group,
                };
                let prefix = &prefix[..prefix.floor_char_boundary(249 - suffix.len())];
                generated = format!("{prefix}{suffix}");
                &generated
            }
        };
        let mut native = settings.native.clone();
        native.remove("group.instance.id");
        native.remove("group.remote.assignor");
        // librdkafka applies this alias to the same setting as auto.offset.reset.
        native.remove("topic.auto.offset.reset");
        native
            .set("group.protocol", "classic")
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .set("enable.partition.eof", "true");
        configure_fetch(&mut native, settings);
        Ok(native)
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

/// Completed topic replay. Each selected partition has its own captured window.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct TopicReplayReport {
    /// Selected partitions in ID order, including empty windows.
    pub partitions: Vec<ReplayReport>,
    /// Total records accepted by the receiving endpoint.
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
    /// A selected partition could not be planned or replayed.
    #[error("Kafka topic replay failed on partition {partition}")]
    Partition {
        /// The partition where the failure occurred.
        partition: i32,
        /// The underlying snapshot or replay failure.
        #[source]
        source: Box<ReplayError>,
    },
}

/// Replays a fixed offset window through a configured receiving endpoint.
///
/// `live` must subscribe to the selected topic. See
/// [`TopicReplayRequest::native_config`] for replay group selection.
/// A separate consumer uses explicit assignment and neither stores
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
    let reports = replay_partitions(
        settings,
        live,
        &request.topic,
        &request.options,
        Selection::One(request.partition),
        endpoint,
    )
    .await?;
    reports.into_iter().next().ok_or(Error::Native.into())
}

/// Discovers the selected partitions and captures all their offset bounds
/// before dispatching the first record. The captures are separate broker reads,
/// so this is not an atomic topic-wide snapshot.
///
/// There is no cross-partition order guarantee. Empty windows dispatch nothing.
/// The entire request shares one deadline and stops on the first failure;
/// earlier admissions may already have effects. See [`replay`] for the
/// receiving endpoint, cancellation and group offset contract.
pub async fn replay_topic(
    settings: &ClientSettings,
    live: &ConsumerSettings,
    request: &TopicReplayRequest,
    endpoint: &ReceivingEndpoint,
) -> Result<TopicReplayReport, ReplayError> {
    let partitions = replay_partitions(
        settings,
        live,
        &request.topic,
        &request.options,
        Selection::Topic(request.partitions.clone()),
        endpoint,
    )
    .await?;
    let records_replayed = partitions.iter().map(|part| part.records_replayed).sum();
    Ok(TopicReplayReport {
        partitions,
        records_replayed,
    })
}

enum Selection {
    One(i32),
    Topic(Vec<i32>),
}

impl Selection {
    fn resolve(
        &self,
        consumer: &BaseConsumer,
        topic: &str,
        wait: Duration,
    ) -> Result<Vec<i32>, ReplayError> {
        let wanted = match self {
            Self::One(partition) => return Ok(vec![*partition]),
            Self::Topic(wanted) => wanted,
        };
        let metadata = consumer
            .fetch_metadata(Some(topic), wait)
            .map_err(|_| Error::Native)?;
        let metadata = metadata
            .topics()
            .iter()
            .find(|entry| entry.name() == topic)
            .ok_or(Error::MissingTopic)?;
        match metadata.error().map(RDKafkaErrorCode::from) {
            None => {}
            Some(
                RDKafkaErrorCode::UnknownTopicOrPartition
                | RDKafkaErrorCode::UnknownTopic
                | RDKafkaErrorCode::UnknownTopicId,
            ) => return Err(Error::MissingTopic.into()),
            Some(_) => return Err(Error::Native.into()),
        }
        let mut partitions = Vec::new();
        for entry in metadata.partitions() {
            let partition = entry.id();
            if wanted.is_empty() || wanted.binary_search(&partition).is_ok() {
                if entry.error().is_some() {
                    return Err(self.partition_error(partition, Error::Native.into()));
                }
                partitions.push(partition);
            }
        }
        partitions.sort_unstable();
        Ok(partitions)
    }

    fn partition_error(&self, partition: i32, source: ReplayError) -> ReplayError {
        match self {
            Self::One(_) => source,
            Self::Topic(_) => ReplayError::Partition {
                partition,
                source: Box::new(source),
            },
        }
    }
}

struct ReplayPlan {
    topic: Topic,
    options: ReplayOptions,
    selection: Selection,
}

async fn replay_partitions(
    settings: &ClientSettings,
    live: &ConsumerSettings,
    topic: &Topic,
    options: &ReplayOptions,
    selection: Selection,
    endpoint: &ReceivingEndpoint,
) -> Result<Vec<ReplayReport>, ReplayError> {
    let config = options.consumer_config(settings, live, topic)?;
    let limits = settings.limits;
    let deadline = Instant::now() + limits.deadline;
    let plan = ReplayPlan {
        topic: topic.clone(),
        options: options.clone(),
        selection,
    };
    let endpoint = endpoint.clone();
    let cancellation = CancellationToken::new();
    let _cancel_on_drop = cancellation.clone().drop_guard();
    let runtime = Handle::current();
    let task = tokio::task::spawn_blocking(move || {
        runtime.block_on(run(config, limits, plan, endpoint, deadline, cancellation))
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
    plan: ReplayPlan,
    endpoint: ReceivingEndpoint,
    deadline: Instant,
    cancellation: CancellationToken,
) -> Result<Vec<ReplayReport>, ReplayError> {
    let topic = plan.topic.as_str();
    let consumer: BaseConsumer = config.create().map_err(|_| Error::Configuration)?;
    let partitions =
        plan.selection
            .resolve(&consumer, topic, remaining(deadline, &cancellation)?)?;
    if partitions.is_empty() {
        return Ok(Vec::new());
    }

    // Resolve timestamps for all selected partitions first, using the
    // dispatch consumer's isolation. Retained bounds are captured separately.
    let timestamps = TimestampOffsets {
        start: lookup_timestamp(
            &consumer,
            topic,
            &partitions,
            plan.options.start_time_ms,
            deadline,
            &cancellation,
        )?,
        end: lookup_timestamp(
            &consumer,
            topic,
            &partitions,
            plan.options.end_time_ms,
            deadline,
            &cancellation,
        )?,
    };

    // ListOffsets inherits the client's isolation. Reuse one unassigned
    // probe where needed to capture high watermarks rather than lower LSOs.
    let probe: Option<BaseConsumer> = if config.get("isolation.level") == Some("read_uncommitted") {
        None
    } else {
        let mut config = config;
        config.set("isolation.level", "read_uncommitted");
        Some(config.create().map_err(|_| Error::Configuration)?)
    };
    let snapshots = probe.as_ref().unwrap_or(&consumer);
    let mut reports = Vec::with_capacity(partitions.len());
    for partition in partitions {
        let wait = remaining(deadline, &cancellation)?;
        let snapshot = capture_window(
            snapshots,
            topic,
            partition,
            wait,
            &plan.options,
            &timestamps,
        )
        .map_err(|error| plan.selection.partition_error(partition, error))?;
        reports.push(snapshot);
    }
    drop(probe);

    for report in &mut reports {
        if report.start >= report.end {
            continue;
        }
        let partition = report.partition;
        read_partition(
            &consumer,
            topic,
            report,
            limits,
            &endpoint,
            deadline,
            &cancellation,
        )
        .await
        .map_err(|error| plan.selection.partition_error(partition, error))?;
    }
    Ok(reports)
}

struct TimestampOffsets {
    start: Option<TopicPartitionList>,
    end: Option<TopicPartitionList>,
}

fn lookup_timestamp(
    consumer: &BaseConsumer,
    topic: &str,
    partitions: &[i32],
    timestamp: Option<i64>,
    deadline: Instant,
    cancellation: &CancellationToken,
) -> Result<Option<TopicPartitionList>, ReplayError> {
    let Some(timestamp) = timestamp else {
        return Ok(None);
    };
    let mut query = TopicPartitionList::with_capacity(partitions.len());
    for &partition in partitions {
        query
            .add_partition_offset(topic, partition, Offset::Offset(timestamp))
            .map_err(|_| Error::Configuration)?;
    }
    let result = consumer
        .offsets_for_times(query, remaining(deadline, cancellation)?)
        .map_err(|_| Error::Native)?;
    Ok(Some(result))
}

fn timestamp_offset(
    offsets: &TopicPartitionList,
    topic: &str,
    partition: i32,
) -> Result<Option<i64>, Error> {
    let entry = offsets
        .find_partition(topic, partition)
        .ok_or(Error::Native)?;
    entry.error().map_err(|_| Error::Native)?;
    match entry.offset() {
        Offset::Offset(offset) if offset >= 0 => Ok(Some(offset)),
        // ListOffsets returns -1 (Offset::End in the SDK) for no match.
        Offset::End | Offset::Invalid => Ok(None),
        _ => Err(Error::Native),
    }
}

fn capture_window(
    consumer: &BaseConsumer,
    topic: &str,
    partition: i32,
    wait: Duration,
    options: &ReplayOptions,
    timestamps: &TimestampOffsets,
) -> Result<ReplayReport, ReplayError> {
    let (low, high) = consumer
        .fetch_watermarks(topic, partition, wait)
        .map_err(|_| Error::Native)?;
    if low < 0 || high < low {
        return Err(Error::Native.into());
    }
    let start = match &timestamps.start {
        Some(offsets) => timestamp_offset(offsets, topic, partition)?.unwrap_or(high),
        None => options.start.unwrap_or(low),
    };
    let end = match &timestamps.end {
        Some(offsets) => timestamp_offset(offsets, topic, partition)?.unwrap_or(high),
        None => options.end.unwrap_or(high),
    };
    Ok(ReplayReport {
        partition,
        start: start.clamp(low, high),
        end: end.clamp(low, high),
        records_replayed: 0,
    })
}

async fn read_partition(
    consumer: &BaseConsumer,
    topic: &str,
    report: &mut ReplayReport,
    limits: Limits,
    endpoint: &ReceivingEndpoint,
    deadline: Instant,
    cancellation: &CancellationToken,
) -> Result<(), ReplayError> {
    let partition = report.partition;
    let mut assignment = TopicPartitionList::with_capacity(1);
    assignment
        .add_partition_offset(topic, partition, Offset::Offset(report.start))
        .map_err(|_| Error::Configuration)?;
    consumer.assign(&assignment).map_err(|_| Error::Native)?;
    loop {
        let wait = remaining(deadline, cancellation)?.min(Duration::from_millis(100));
        let message = match consumer.poll(wait) {
            None => continue,
            Some(Ok(message)) => message,
            Some(Err(KafkaError::PartitionEOF(at))) if at == partition => {
                // EOF only names a partition. The fetch replica's high
                // watermark or last stable offset can be below our snapshot.
                if reached_end(consumer, topic, partition, report.end)? {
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
        let coordinates =
            KafkaRecordCoordinates::try_new(message.topic(), message.partition(), offset)
                .map_err(|_| ReplayError::Record { offset })?;
        drop(message);
        remaining(deadline, cancellation)?;
        tokio::select! {
            biased;
            () = cancellation.cancelled() => return Err(ReplayError::TimedOut),
            result = endpoint.dispatch_kafka(envelope, coordinates) => {
                result.map_err(|source| ReplayError::Dispatch { offset, source })?;
            }
        }
        report.records_replayed += 1;
        if offset + 1 == report.end {
            break;
        }
    }
    Ok(())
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
    use super::{
        ClientConfig, ClientSettings, ConsumerSettings, DateTime, Limits, ReplayRequest, Topic,
        TopicReplayRequest,
    };
    use crate::{CommitStrategy, Membership};

    #[test]
    fn replay_rejects_offset_reset_regardless_of_inherited_topic_alias() {
        let topic = Topic::try_new("orders").unwrap();
        let live = ConsumerSettings::tail_from_latest("orders", topic.clone(), Membership::Classic)
            .unwrap();
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", "127.0.0.1:9092")
            .set("security.protocol", "plaintext")
            .set("auto.offset.reset", "latest")
            .set("topic.auto.offset.reset", "earliest")
            .set("enable.auto.commit", "true")
            .set("enable.auto.offset.store", "true");
        let settings = ClientSettings::try_new(config, Limits::default()).unwrap();
        let before = settings.native.config_map();
        let replay = TopicReplayRequest::new(topic)
            .native_config(&settings, &live)
            .unwrap();
        assert_eq!(replay.get("topic.auto.offset.reset"), None);
        assert_eq!(replay.get("auto.offset.reset"), Some("error"));
        assert_eq!(replay.get("enable.auto.commit"), Some("false"));
        assert_eq!(replay.get("enable.auto.offset.store"), Some("false"));
        assert_eq!(settings.native.config_map(), before);
    }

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
        let first = request
            .options
            .consumer_config(&settings, &live, &request.topic)
            .unwrap();
        let second = request
            .options
            .consumer_config(&settings, &live, &request.topic)
            .unwrap();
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
            explicit
                .options
                .consumer_config(&settings, &live, &explicit.topic)
                .unwrap()
                .get("group.id"),
            Some("exact-replay-id")
        );
        assert!(explicit.with_offsets(Some(5), Some(2)).is_err());
    }

    #[test]
    fn replay_bounds_reject_only_conflicting_edges_or_invalid_values() {
        let topic = Topic::try_new("orders").unwrap();
        let time = DateTime::from_timestamp_millis(1000).unwrap();
        let request = ReplayRequest::new(topic.clone(), 0).unwrap();
        let with_start = request.with_offsets(Some(1), None).unwrap();
        assert!(
            with_start
                .clone()
                .with_timestamps(Some(time), None)
                .is_err()
        );
        assert!(with_start.with_timestamps(None, Some(time)).is_ok());

        let request = TopicReplayRequest::new(topic);
        let with_end = request.clone().with_timestamps(None, Some(time)).unwrap();
        assert!(with_end.clone().with_offsets(None, Some(1)).is_err());
        assert!(with_end.with_offsets(Some(1), None).is_ok());
        let before_epoch = DateTime::from_timestamp_millis(-1).unwrap();
        assert!(request.with_timestamps(Some(before_epoch), None).is_err());
    }
}
