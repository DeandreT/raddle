use std::cmp::Ordering;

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

/// A one-shot replay with a fixed upper bound and a private non-durable reader.
///
/// Use [`Self::read_next`] to drain the window. Dropping the replay abandons it
/// and lets the Pulsar client detach the reader asynchronously.
pub struct Replay {
    reader: Option<Reader<Vec<u8>, TokioExecutor>>,
    end: Option<ReplayMessageId>,
}

impl Replay {
    pub(crate) async fn open(client: &Pulsar<TokioExecutor>, topic: &Topic) -> Result<Self, Error> {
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
                });
            }
            Ok(Self {
                reader: Some(reader),
                end: Some(ReplayMessageId::from_broker(&last)),
            })
        };
        timeout(OPERATION_TIMEOUT, open)
            .await
            .map_err(|_| Error::Broker)?
    }

    /// The inclusive broker ID captured when the replay opened, or `None` if
    /// the broker reported no retained messages at that point.
    pub fn end_message_id(&self) -> Option<ReplayMessageId> {
        self.end
    }

    /// Reads one message in the captured window, or returns `None` when done.
    ///
    /// Errors and read timeouts are reported separately from completion. The
    /// client queues ACKs on the reader's own cursor; callers do not settle
    /// replayed messages. Reaching the boundary drops the reader immediately.
    pub async fn read_next(&mut self) -> Result<Option<ReplayMessage>, Error> {
        let Some((reader, end)) = self.reader.as_mut().zip(self.end) else {
            return Ok(None);
        };
        let message = timeout(OPERATION_TIMEOUT, reader.next())
            .await
            .map_err(|_| Error::Broker)?
            .ok_or(Error::Closed)?
            .map_err(|_| Error::Broker)?;
        let message = ReplayMessage(message);
        match message.message_id().cmp(&end) {
            Ordering::Less => Ok(Some(message)),
            Ordering::Equal => {
                self.reader = None;
                Ok(Some(message))
            }
            Ordering::Greater => {
                self.reader = None;
                Ok(None)
            }
        }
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

    /// Decodes the canonical envelope using Raddle's default wire bounds.
    pub fn decode(&self) -> Result<Envelope, WireError> {
        Envelope::from_slice(&self.0.payload.data, Default::default())
    }
}
