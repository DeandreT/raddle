use std::cmp::Ordering;
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use pulsar::consumer::{ConsumerOptions, Message};
use pulsar::proto::MessageIdData;
use pulsar::reader::Reader;
use pulsar::{Pulsar, TokioExecutor};
use raddle::wire::{Envelope, WireError};
use tokio::time::timeout;

use crate::connection::OPERATION_TIMEOUT;
use crate::{Error, Topic};

/// A broker position. Order is meaningful only within the same physical topic.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub struct ReplayMessageId {
    /// The ledger containing the message.
    pub ledger_id: u64,
    /// The entry within the ledger.
    pub entry_id: u64,
    /// The zero-based index within a batched entry, if any.
    pub batch_index: Option<u32>,
    /// The broker partition index, or `None` for a non-partitioned topic.
    pub partition: Option<u32>,
}

impl ReplayMessageId {
    pub(crate) fn from_broker(id: &MessageIdData) -> Self {
        Self {
            ledger_id: id.ledger_id,
            entry_id: id.entry_id,
            batch_index: id.batch_index.and_then(|index| u32::try_from(index).ok()),
            partition: id.partition.and_then(|index| u32::try_from(index).ok()),
        }
    }
}

/// One inclusive edge of a replay range.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReplayBound {
    /// A native message ID from the topic being replayed.
    MessageId(ReplayMessageId),
    /// Compared with Pulsar's stored publish time, which has millisecond
    /// precision. Envelope creation time, headers and event time are ignored.
    PublishTime(SystemTime),
}

impl ReplayBound {
    fn compare_message(self, message: &ReplayMessage) -> Ordering {
        match self {
            Self::MessageId(id) => message.message_id().cmp(&id),
            Self::PublishTime(time) => match time.duration_since(UNIX_EPOCH) {
                Ok(since_epoch) => {
                    Duration::from_millis(message.publish_time_millis()).cmp(&since_epoch)
                }
                Err(_) => Ordering::Greater,
            },
        }
    }
}

/// Optional inclusive bounds within a topic's fixed replay snapshot.
///
/// Each edge is an ID or a publish time; the two edges may use different
/// kinds. An omitted lower edge starts at earliest retained. An omitted upper
/// edge uses the captured broker end. The scan stops at the first message
/// strictly beyond an explicit upper edge or when it reaches the snapshot end.
/// In particular, timestamp selection does not continue looking for older
/// publish times after seeing a message past the upper edge. Reversed bounds
/// of the same kind select no messages; they are not a configuration error.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReplayRange {
    /// Skip retained messages below this bound.
    pub from: Option<ReplayBound>,
    /// Stop when a retained message exceeds this bound.
    pub to: Option<ReplayBound>,
}

/// A one-shot replay with a private non-durable reader per physical topic.
///
/// Use [`Self::read_next`] to drain the captured window. Partitioned replay
/// preserves order within each partition and makes no cross-partition ordering
/// guarantee. Dropping the replay lets the client detach the readers asynchronously.
pub struct Replay {
    readers: VecDeque<ReplayCursor>,
    end: Option<ReplayMessageId>,
    partition_ends: BTreeMap<u32, ReplayMessageId>,
    range: ReplayRange,
}

impl Replay {
    pub(crate) async fn open(
        client: &Pulsar<TokioExecutor>,
        topic: &Topic,
        range: ReplayRange,
    ) -> Result<Self, Error> {
        let uses_partition_id = [range.from, range.to]
            .into_iter()
            .flatten()
            .any(|bound| matches!(bound, ReplayBound::MessageId(id) if id.partition.is_some()));
        if uses_partition_id {
            return Err(Error::Invalid(
                "explicit replay IDs must be non-partitioned",
            ));
        }
        let open = async {
            let count = Box::pin(client.lookup_partitioned_topic_number(topic.as_str()))
                .await
                .map_err(|_| Error::Broker)?;
            if count == 0 {
                let reader = ReplayCursor::open(client, topic.as_str(), None).await?;
                return Ok(Self {
                    end: reader.as_ref().map(|cursor| cursor.end),
                    readers: reader.into_iter().collect(),
                    partition_ends: BTreeMap::new(),
                    range,
                });
            }
            if range != ReplayRange::default() {
                return Err(Error::Invalid(
                    "explicit replay bounds require a non-partitioned topic",
                ));
            }

            // Finish all snapshots before exposing any message. These are
            // independent broker observations, not an atomic topic-wide cut.
            let mut readers = VecDeque::new();
            let mut partition_ends = BTreeMap::new();
            for partition in 0..count {
                let physical = format!("{}-partition-{partition}", topic.as_str());
                if let Some(cursor) = ReplayCursor::open(client, &physical, Some(partition)).await?
                {
                    partition_ends.insert(partition, cursor.end);
                    readers.push_back(cursor);
                }
            }
            Ok(Self {
                readers,
                end: None,
                partition_ends,
                range,
            })
        };
        timeout(OPERATION_TIMEOUT, open)
            .await
            .map_err(|_| Error::Broker)?
    }

    /// The inclusive snapshot ID for a non-partitioned topic, independent of
    /// explicit bounds. `None` means empty or partitioned.
    pub fn end_message_id(&self) -> Option<ReplayMessageId> {
        self.end
    }

    /// Inclusive snapshot IDs for the nonempty partitions. Empty partitions
    /// and non-partitioned topics have no entries in this map.
    pub fn partition_end_message_ids(&self) -> &BTreeMap<u32, ReplayMessageId> {
        &self.partition_ends
    }

    /// Reads one message in the captured window, or returns `None` when done.
    ///
    /// Errors and read timeouts are reported separately from completion. The
    /// client queues ACKs on the reader's own cursor; callers do not settle
    /// replayed messages. Reaching a partition's end or passing the explicit
    /// upper bound drops that reader immediately.
    pub async fn read_next(&mut self) -> Result<Option<ReplayMessage>, Error> {
        while let Some(cursor) = self.readers.front_mut() {
            let message = cursor.read_next(self.range).await?;
            if cursor.reader.is_none() {
                self.readers.pop_front();
            }
            if message.is_some() {
                return Ok(message);
            }
        }
        Ok(None)
    }

    #[cfg(feature = "handler-replay")]
    pub(crate) fn into_partition_ends(self) -> BTreeMap<u32, ReplayMessageId> {
        self.partition_ends
    }
}

struct ReplayCursor {
    reader: Option<Reader<Vec<u8>, TokioExecutor>>,
    end: ReplayMessageId,
}

impl ReplayCursor {
    async fn open(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        partition: Option<u32>,
    ) -> Result<Option<Self>, Error> {
        // Pulsar encodes the earliest position as (-1, -1) in uint64 fields.
        let earliest = MessageIdData {
            ledger_id: u64::MAX,
            entry_id: u64::MAX,
            ..Default::default()
        };
        let open = client
            .reader()
            .with_topic(topic)
            .with_options(ConsumerOptions::default().starting_on_message(earliest))
            .into_reader();
        // The SDK's reader creation future carries nested broker lookups.
        // Keep that state out of the caller's inline replay future.
        let mut reader = Box::pin(open).await.map_err(|_| Error::Broker)?;
        let last = Box::pin(reader.get_last_message_id())
            .await
            .map_err(|_| Error::Broker)?;
        let end = ReplayMessageId::from_broker(&last);
        if end.partition != partition {
            return Err(Error::Invalid("replay requires the logical topic name"));
        }
        if last.ledger_id == u64::MAX || last.entry_id == u64::MAX {
            return Ok(None);
        }
        Ok(Some(Self {
            reader: Some(reader),
            end,
        }))
    }

    async fn read_next(&mut self, range: ReplayRange) -> Result<Option<ReplayMessage>, Error> {
        while let Some(reader) = self.reader.as_mut() {
            let message = timeout(OPERATION_TIMEOUT, reader.next())
                .await
                .map_err(|_| Error::Broker)?
                .ok_or(Error::Closed)?
                .map_err(|_| Error::Broker)?;
            let mut id = ReplayMessageId::from_broker(message.message_id());
            if id.partition.is_some() && id.partition != self.end.partition {
                return Err(Error::Broker);
            }
            // Pulsar may omit the partition from delivery IDs. The reader is
            // attached to exactly the broker partition verified at open.
            id.partition = self.end.partition;
            let message = ReplayMessage { message, id };
            let snapshot_order = id.cmp(&self.end);
            let past_upper = range
                .to
                .is_some_and(|bound| bound.compare_message(&message) == Ordering::Greater);
            if snapshot_order != Ordering::Less || past_upper {
                self.reader = None;
            }
            if snapshot_order == Ordering::Greater || past_upper {
                break;
            }
            if range
                .from
                .is_none_or(|bound| bound.compare_message(&message) != Ordering::Less)
            {
                return Ok(Some(message));
            }
        }
        Ok(None)
    }
}

/// An owned replay message. Reading it has no effect on durable subscriptions.
pub struct ReplayMessage {
    message: Message<Vec<u8>>,
    id: ReplayMessageId,
}

impl ReplayMessage {
    /// The message ID supplied by Pulsar, rather than the envelope's logical ID.
    pub fn message_id(&self) -> ReplayMessageId {
        self.id
    }

    /// The topic supplied by Pulsar for this message.
    pub fn topic(&self) -> &str {
        &self.message.topic
    }

    /// Pulsar's stored publish time in milliseconds since the Unix epoch.
    pub fn publish_time_millis(&self) -> u64 {
        self.message.metadata().publish_time
    }

    /// Decodes the canonical envelope using Raddle's default wire bounds.
    pub fn decode(&self) -> Result<Envelope, WireError> {
        Envelope::from_slice(&self.message.payload.data, Default::default())
    }
}
