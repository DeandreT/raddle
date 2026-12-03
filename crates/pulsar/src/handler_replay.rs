use raddle::wire::WireError;
use raddle_messaging::{BusError, Cancellation, InlineIngress, QueueError};

use crate::{Connection, Error, ReplayMessageId, ReplayRange, Topic};

/// Completion of a bounded replay through registered inline handlers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct HandlerReplayReport {
    /// The inclusive broker snapshot ID, independent of explicit bounds,
    /// or `None` for an empty snapshot.
    pub end_message_id: Option<ReplayMessageId>,
    /// The number of messages whose inline dispatch returned success.
    pub messages_replayed: u64,
}

/// A replay that stopped before successful completion of the window.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HandlerReplayError {
    /// The caller requested cancellation.
    #[error("Pulsar handler replay cancelled")]
    Cancelled,
    /// The broker could not open or read the snapshot.
    #[error("Pulsar replay reader failed")]
    Reader(#[from] Error),
    /// A retained message did not contain a valid Raddle envelope.
    #[error("invalid replay envelope at {message_id:?}")]
    Decode {
        /// The broker position of the invalid message.
        message_id: ReplayMessageId,
        /// The wire validation failure.
        #[source]
        source: WireError,
    },
    /// The bound endpoint could not complete inline dispatch.
    #[error("replay dispatch failed at {message_id:?}")]
    Dispatch {
        /// The broker position of the message whose dispatch failed.
        message_id: ReplayMessageId,
        /// The normal registered-handler dispatch error.
        #[source]
        source: BusError,
    },
}

impl Connection {
    /// Reinvokes registered inline handlers from earliest retained through the
    /// broker's inclusive snapshot ID on a single non-partitioned topic.
    ///
    /// The application must supply a trusted ingress binding for this topic.
    /// Replays are sequential and stop at the first read, decode or dispatch
    /// error. Cancellation and dropping the future abandon the reader and any
    /// unfinished inline job. Prior effects are not rolled back. There is no
    /// retry or saved progress: a new call starts again from earliest retained.
    pub async fn replay_handlers(
        &self,
        topic: &Topic,
        ingress: &InlineIngress,
        cancellation: &Cancellation,
    ) -> Result<HandlerReplayReport, HandlerReplayError> {
        self.replay_handlers_in_range(topic, ReplayRange::default(), ingress, cancellation)
            .await
    }

    /// Runs registered inline handlers only for messages selected by
    /// [`Self::replay_range`]. Failure and cancellation work as in
    /// [`Self::replay_handlers`]; a valid range with no matches reports zero.
    pub async fn replay_handlers_in_range(
        &self,
        topic: &Topic,
        range: ReplayRange,
        ingress: &InlineIngress,
        cancellation: &Cancellation,
    ) -> Result<HandlerReplayReport, HandlerReplayError> {
        let replay = async {
            let mut replay = self.replay_range(topic, range).await?;
            let mut report = HandlerReplayReport {
                end_message_id: replay.end_message_id(),
                messages_replayed: 0,
            };
            while let Some(message) = replay.read_next().await? {
                let message_id = message.message_id();
                let envelope = message
                    .decode()
                    .map_err(|source| HandlerReplayError::Decode { message_id, source })?;
                if let Err(source) = ingress.dispatch(envelope, cancellation).await {
                    if matches!(source, BusError::Queue(QueueError::Cancelled))
                        && cancellation.is_cancelled()
                    {
                        return Err(HandlerReplayError::Cancelled);
                    }
                    return Err(HandlerReplayError::Dispatch { message_id, source });
                }
                report.messages_replayed += 1;
            }
            Ok(report)
        };
        tokio::select! {
            biased;
            () = cancellation.cancelled() => Err(HandlerReplayError::Cancelled),
            result = replay => result,
        }
    }
}
