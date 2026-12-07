use std::cmp::Ordering;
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

/// A broker position, ordered within one non-partitioned Pulsar topic.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub struct ReplayMessageId {
    /// The ledger containing the message.
    pub ledger_id: u64,
    /// The entry within the ledger.
    pub entry_id: u64,
    /// The zero-based index within a batched entry, if any.
    pub batch_index: Option<u32>,
}

impl ReplayMessageId {
    fn from_broker(id: &MessageIdData) -> Self {
        Self {
            ledger_id: id.ledger_id,
            entry_id: id.entry_id,
            batch_index: id.batch_index.and_then(|index| u32::try_from(index).ok()),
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

/// A one-shot replay with a fixed upper bound and a private non-durable reader.
///
/// Use [`Self::read_next`] to drain the window. Dropping the replay abandons it
/// and lets the Pulsar client detach the reader asynchronously.
pub struct Replay {
    reader: Option<Reader<Vec<u8>, TokioExecutor>>,
    end: Option<ReplayMessageId>,
    range: ReplayRange,
}

impl Replay {
    pub(crate) async fn open(
        client: &Pulsar<TokioExecutor>,
        topic: &Topic,
        range: ReplayRange,
    ) -> Result<Self, Error> {
        let open = async {
            // Pulsar encodes the earliest position as (-1, -1) in uint64 fields.
            let earliest = MessageIdData {
                ledger_id: u64::MAX,
                entry_id: u64::MAX,
                ..Default::default()
            };
            let mut reader = client
                .reader()
                .with_topic(topic.as_str())
                .with_options(ConsumerOptions::default().starting_on_message(earliest))
                .into_reader()
                .await
                .map_err(|_| Error::Broker)?;
            let last = reader
                .get_last_message_id()
                .await
                .map_err(|_| Error::Broker)?;
            if last.partition.is_some_and(|partition| partition >= 0) {
                return Err(Error::Invalid("replay requires a non-partitioned topic"));
            }
            if last.ledger_id == u64::MAX || last.entry_id == u64::MAX {
                return Ok(Self {
                    reader: None,
                    end: None,
                    range,
                });
            }
            Ok(Self {
                reader: Some(reader),
                end: Some(ReplayMessageId::from_broker(&last)),
                range,
            })
        };
        timeout(OPERATION_TIMEOUT, open)
            .await
            .map_err(|_| Error::Broker)?
    }

    /// The inclusive broker ID captured when the replay opened, independent of
    /// any explicit bounds. `None` means the broker reported an empty topic.
    pub fn end_message_id(&self) -> Option<ReplayMessageId> {
        self.end
    }

    /// Reads one message in the captured window, or returns `None` when done.
    ///
    /// Errors and read timeouts are reported separately from completion. The
    /// client queues ACKs on the reader's own cursor; callers do not settle
    /// replayed messages. Reaching the snapshot end or passing the explicit
    /// upper bound drops the reader immediately.
    pub async fn read_next(&mut self) -> Result<Option<ReplayMessage>, Error> {
        while let Some((reader, end)) = self.reader.as_mut().zip(self.end) {
            let message = timeout(OPERATION_TIMEOUT, reader.next())
                .await
                .map_err(|_| Error::Broker)?
                .ok_or(Error::Closed)?
                .map_err(|_| Error::Broker)?;
            let message = ReplayMessage(message);
            let snapshot_order = message.message_id().cmp(&end);
            let past_upper = self
                .range
                .to
                .is_some_and(|bound| bound.compare_message(&message) == Ordering::Greater);
            if snapshot_order != Ordering::Less || past_upper {
                self.reader = None;
            }
            if snapshot_order == Ordering::Greater || past_upper {
                break;
            }
            if self
                .range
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
pub struct ReplayMessage(Message<Vec<u8>>);

impl ReplayMessage {
    /// The message ID supplied by Pulsar, rather than the envelope's logical ID.
    pub fn message_id(&self) -> ReplayMessageId {
        ReplayMessageId::from_broker(self.0.message_id())
    }

    /// The topic supplied by Pulsar for this message.
    pub fn topic(&self) -> &str {
        &self.0.topic
    }

    /// Pulsar's stored publish time in milliseconds since the Unix epoch.
    pub fn publish_time_millis(&self) -> u64 {
        self.0.metadata().publish_time
    }

    /// Decodes the canonical envelope using Raddle's default wire bounds.
    pub fn decode(&self) -> Result<Envelope, WireError> {
        Envelope::from_slice(&self.0.payload.data, Default::default())
    }
}
