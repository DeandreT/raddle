use std::collections::BTreeMap;
use std::future::{Future, pending};
use std::time::Duration;

use raddle::wire::Envelope;
use serde_json::{Value, json};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::time::{Instant, sleep_until};

#[cfg(feature = "transport-messaging")]
use super::{ConnectionTarget, GroupError, group};
use super::{
    Error, Hub, MAX_FRAME_BYTES, RECEIVE_COALESCED_MESSAGES, Utf8Bytes, event_json, invocation,
};

const INPUT_CAPACITY: usize = 32;
const MAX_WINDOWS: usize = 64;
const MAX_BATCH_SIZE: usize = 200;

/// Settings for an opt-in outbound coalescing publisher.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoalescingOptions {
    /// Maximum age of a nonempty window (positive, up to 300 seconds).
    pub flush_interval: Duration,
    /// Flush after this many messages for one audience (1–200).
    pub max_batch_size: usize,
}

impl Default for CoalescingOptions {
    fn default() -> Self {
        Self {
            flush_interval: Duration::from_millis(100),
            max_batch_size: MAX_BATCH_SIZE,
        }
    }
}

/// A coalescing configuration or submission was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum CoalescingError {
    /// The interval or batch size is outside the supported bounds.
    #[error("invalid SignalR coalescing settings")]
    InvalidOptions,
    /// The coalescing worker's input queue is full.
    #[error("SignalR coalescing queue is full")]
    Full,
    /// The worker no longer accepts work.
    #[error("SignalR coalescing worker is closed")]
    Closed,
    /// The selected connection is gone or belongs to a different hub.
    #[cfg(feature = "transport-messaging")]
    #[error("SignalR connection is not registered on this hub")]
    ConnectionUnavailable,
    /// The supplied group name is invalid.
    #[cfg(feature = "transport-messaging")]
    #[error(transparent)]
    Group(#[from] GroupError),
    /// The envelope cannot be published on the configured operation.
    #[error(transparent)]
    Publication(#[from] Error),
}

/// A bounded outbound publisher to use from application routes and handlers.
///
/// An accepted submission is volatile and may be discarded if its audience is
/// gone or a member queue is full at flush. This is not peer acknowledgment.
#[derive(Clone)]
pub struct CoalescingPublisher {
    hub: Hub,
    input: mpsc::Sender<Queued>,
}

/// Drives one publisher's windows. Run it as an application host service.
pub struct CoalescingWorker {
    hub: Hub,
    input: mpsc::Receiver<Queued>,
    options: CoalescingOptions,
    windows: BTreeMap<AudienceKey, Window>,
}

impl Hub {
    /// Creates a sender-side coalescing publisher and its host-owned worker.
    /// Existing immediate publication methods do not use this publisher.
    ///
    /// Configure the operation with [`Self::with_publication_operation`] before
    /// creating the worker. Each worker has a separate window per audience.
    /// A singleton uses that operation; a batch uses `ReceiveCoalescedMessages`.
    pub fn coalesce_outgoing(
        &self,
        options: CoalescingOptions,
    ) -> Result<(CoalescingPublisher, CoalescingWorker), CoalescingError> {
        if options.flush_interval.is_zero()
            || options.flush_interval > Duration::from_secs(300)
            || !(1..=MAX_BATCH_SIZE).contains(&options.max_batch_size)
        {
            return Err(CoalescingError::InvalidOptions);
        }
        let (sender, receiver) = mpsc::channel(INPUT_CAPACITY);
        Ok((
            CoalescingPublisher {
                hub: self.clone(),
                input: sender,
            },
            CoalescingWorker {
                hub: self.clone(),
                input: receiver,
                options,
                windows: BTreeMap::new(),
            },
        ))
    }
}

impl CoalescingPublisher {
    /// Admits an original envelope for broadcast on the configured hub.
    pub fn publish(&self, envelope: &Envelope) -> Result<(), CoalescingError> {
        self.enqueue(Audience::Broadcast, envelope)
    }

    /// Admits an original envelope for the group's members at flush time.
    #[cfg(feature = "transport-messaging")]
    pub fn publish_to_group(
        &self,
        group: &str,
        envelope: &Envelope,
    ) -> Result<(), CoalescingError> {
        group::validate_name(group)?;
        self.enqueue(Audience::Group(group.to_owned()), envelope)
    }

    /// Admits an original envelope for one connection on this hub. It cannot
    /// reach another socket if the connection closes before flush.
    #[cfg(feature = "transport-messaging")]
    pub fn publish_to_connection(
        &self,
        target: &ConnectionTarget,
        envelope: &Envelope,
    ) -> Result<(), CoalescingError> {
        if !self.hub.groups.contains(target.id) {
            return Err(CoalescingError::ConnectionUnavailable);
        }
        self.enqueue(Audience::Connection(target.clone()), envelope)
    }

    fn enqueue(&self, audience: Audience, envelope: &Envelope) -> Result<(), CoalescingError> {
        let permit = self.input.try_reserve().map_err(|error| match error {
            TrySendError::Full(()) => CoalescingError::Full,
            TrySendError::Closed(()) => CoalescingError::Closed,
        })?;
        let cloud_event = event_json(&self.hub.source, envelope)?;
        let single = invocation(&self.hub.publication_operation, &cloud_event)?;
        // The batch is a string argument containing a JSON object with string
        // items. Account for both levels of escaping, plus one array comma.
        let item = Value::String(cloud_event.clone()).to_string();
        let batch_bytes = Value::String(item).to_string().len() - 1;
        permit.send(Queued {
            audience,
            item: Item {
                cloud_event,
                single,
                batch_bytes,
            },
        });
        Ok(())
    }
}

impl CoalescingWorker {
    /// Flushes at the count or age limit. On shutdown, closes admission and
    /// flushes queued publications while the host's sockets are still live.
    /// Await this service during clean shutdown; aborting it discards work.
    /// Flush submits frames to socket queues and does not wait for peer receipt.
    pub async fn run(mut self, shutdown: impl Future<Output = ()>) {
        tokio::pin!(shutdown);
        loop {
            let deadline = self.windows.values().map(|window| window.deadline).min();
            tokio::select! {
                biased;
                () = &mut shutdown => {
                    self.input.close();
                    break;
                }
                () = wait_until(deadline) => self.flush_expired(),
                entry = self.input.recv() => match entry {
                    Some(entry) => self.buffer(entry),
                    None => break,
                },
            }
        }
        // Closing the receiver still lets already reserved submissions finish.
        while let Some(entry) = self.input.recv().await {
            self.buffer(entry);
        }
        for window in self.windows.into_values() {
            window.send(&self.hub);
        }
    }

    fn buffer(&mut self, entry: Queued) {
        let Queued { audience, item } = entry;
        let key = audience.key();
        // This is larger than the empty batch invocation (including both
        // JSON envelopes and the separator). Keep the native 1 MiB frame cap.
        const ITEM_BUDGET: usize = MAX_FRAME_BYTES - 128;
        if self
            .windows
            .get(&key)
            .is_some_and(|window| window.bytes + item.batch_bytes > ITEM_BUDGET)
        {
            self.flush(key.clone());
        }
        if item.batch_bytes > ITEM_BUDGET {
            audience.send(&self.hub, item.single);
            return;
        }
        if self.windows.len() == MAX_WINDOWS
            && !self.windows.contains_key(&key)
            && let Some(oldest) = self
                .windows
                .iter()
                .min_by_key(|(_, window)| window.deadline)
        {
            self.flush(oldest.0.clone());
        }
        let window = self.windows.entry(key.clone()).or_insert_with(|| Window {
            audience,
            deadline: Instant::now() + self.options.flush_interval,
            bytes: 0,
            items: Vec::new(),
        });
        window.bytes += item.batch_bytes;
        window.items.push(item);
        if window.items.len() == self.options.max_batch_size {
            self.flush(key);
        }
    }

    fn flush(&mut self, key: AudienceKey) {
        if let Some(window) = self.windows.remove(&key) {
            window.send(&self.hub);
        }
    }

    fn flush_expired(&mut self) {
        let now = Instant::now();
        self.windows.retain(|_, window| {
            if window.deadline <= now {
                window.send(&self.hub);
                false
            } else {
                true
            }
        });
    }
}

async fn wait_until(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        sleep_until(deadline).await;
    } else {
        pending().await
    }
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
enum AudienceKey {
    Broadcast,
    #[cfg(feature = "transport-messaging")]
    Group(String),
    #[cfg(feature = "transport-messaging")]
    Connection(uuid::Uuid),
}

enum Audience {
    Broadcast,
    #[cfg(feature = "transport-messaging")]
    Group(String),
    #[cfg(feature = "transport-messaging")]
    Connection(ConnectionTarget),
}

impl Audience {
    fn key(&self) -> AudienceKey {
        match self {
            Self::Broadcast => AudienceKey::Broadcast,
            #[cfg(feature = "transport-messaging")]
            Self::Group(name) => AudienceKey::Group(name.clone()),
            #[cfg(feature = "transport-messaging")]
            Self::Connection(target) => AudienceKey::Connection(target.id),
        }
    }

    fn send(&self, hub: &Hub, frame: Utf8Bytes) {
        match self {
            Self::Broadcast => {
                let _ = hub.frames.send(frame);
            }
            #[cfg(feature = "transport-messaging")]
            Self::Group(name) => {
                let result = hub.groups.publish(name, &frame);
                if result.skipped > 0 {
                    tracing::debug!(
                        skipped = result.skipped,
                        "SignalR batch skipped member queues"
                    );
                }
            }
            #[cfg(feature = "transport-messaging")]
            Self::Connection(target) => match target.reserve() {
                Ok(permit) => {
                    permit.send(frame);
                }
                Err(error) => tracing::debug!(%error, "SignalR batch could not enter target queue"),
            },
        }
    }
}

struct Queued {
    audience: Audience,
    item: Item,
}

struct Item {
    cloud_event: String,
    single: Utf8Bytes,
    batch_bytes: usize,
}

struct Window {
    audience: Audience,
    deadline: Instant,
    bytes: usize,
    items: Vec<Item>,
}

impl Window {
    fn send(&self, hub: &Hub) {
        if let [item] = self.items.as_slice() {
            self.audience.send(hub, item.single.clone());
            return;
        }
        let items: Vec<_> = self.items.iter().map(|item| &item.cloud_event).collect();
        let body = json!({"wolverineBatch": true, "items": items}).to_string();
        match invocation(RECEIVE_COALESCED_MESSAGES, &body) {
            Ok(frame) => self.audience.send(hub, frame),
            Err(error) => tracing::error!(%error, "SignalR coalesced frame exceeded its budget"),
        }
    }
}
