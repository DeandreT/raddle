//! Bounded parallel execution over ordinary Service Bus peek-lock deliveries.

mod observer;

pub use observer::{NativeAckObserver, NativeAckPhase, NativeAckSnapshot};

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::{Pin, pin};
use std::time::{Duration, SystemTime};

use futures_util::FutureExt;
use futures_util::future::{AbortHandle, Abortable, Aborted};
use futures_util::stream::{FuturesUnordered, Stream, StreamExt};
use raddle::transport::TransportError;
use raddle::wire::Envelope;
use tokio::sync::watch;
use tokio::time::{self, Instant};
use uuid::Uuid;

use crate::{Connection, Error, HeldMessage, Publisher, Receiver, Source};
use observer::{BatchObservation, publish_phase};

const RETRY_ROUTE: &str = "retry";

/// Capacity and lease settings for one application-owned native-ack receiver.
#[derive(Clone, Copy, Debug)]
pub struct NativeAckOptions {
    /// Maximum number of handlers polled concurrently, in `1..=128`.
    pub parallelism: u32,
    /// Maximum held deliveries, between `parallelism` and 256.
    /// The default is twice the lane count.
    pub capacity: Option<u32>,
    /// The configured broker lease. Renewals start no later than half this
    /// period, shortened when a receipt arrives with less time left.
    pub lock_duration: Duration,
    /// Time since acquisition after which no new renewals are started.
    pub maximum_renewal: Duration,
    /// Deadline for one management request or retiring the receiver.
    pub operation_timeout: Duration,
    /// Maximum wait for an incoming batch, up to a quarter of the configured
    /// lease and at most 60 seconds.
    pub receive_wait: Duration,
}

impl Default for NativeAckOptions {
    fn default() -> Self {
        Self {
            parallelism: 4,
            capacity: None,
            lock_duration: Duration::from_secs(60),
            maximum_renewal: Duration::from_secs(3600),
            operation_timeout: Duration::from_secs(5),
            receive_wait: Duration::from_millis(500),
        }
    }
}

impl NativeAckOptions {
    fn validate(self) -> Result<u32, Error> {
        let capacity = self.capacity.unwrap_or(self.parallelism.saturating_mul(2));
        if !(1..=128).contains(&self.parallelism)
            || !(self.parallelism..=256).contains(&capacity)
            || !(Duration::from_millis(10)..=Duration::from_secs(300)).contains(&self.lock_duration)
            || self.maximum_renewal.is_zero()
            || Instant::now().checked_add(self.maximum_renewal).is_none()
            || !(Duration::from_millis(1)..=Duration::from_secs(30))
                .contains(&self.operation_timeout)
            || self.receive_wait.is_zero()
            || self.receive_wait > (self.lock_duration / 4).min(Duration::from_secs(60))
        {
            return Err(Error::Invalid("invalid native-ack bounds"));
        }
        Ok(capacity)
    }
}

/// The handler's decision for a single delivery.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum AckDisposition {
    /// Business processing or durable custody has committed.
    Complete,
    /// Return the delivery to the broker for redelivery.
    Abandon,
    /// Move the delivery to its native dead-letter subqueue with a redacted reason.
    DeadLetter(String),
    /// Move the original to its native subqueue with redacted diagnostics.
    #[cfg(feature = "postgres-recovery")]
    DeadLetterWithDiagnostics {
        /// Sanitized terminal handler failure.
        failure: crate::FailedDelivery,
        /// Configured source entity.
        original_destination: String,
    },
    /// Schedule this message on the same queue after a positive delay, then
    /// complete the original. Requires an opt-in scheduled-retry receiver.
    RetryAfter(Duration),
    /// Leave the delivery unsettled and allow the broker to recover it.
    Leave,
}

/// Independently observed result for a delivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum AckOutcome {
    /// The broker confirmed completion.
    Completed,
    /// The broker confirmed release for redelivery.
    Abandoned,
    /// The broker confirmed dead-letter transfer.
    DeadLettered,
    /// The callback chose no disposition.
    LeftUnsettled,
    /// The envelope could not be validated; no callback or settlement ran.
    InvalidEnvelope,
    /// The callback panicked and the delivery was left unsettled.
    HandlerPanicked,
    /// The callback requested an invalid or unsupported disposition.
    InvalidDisposition,
    /// The broker confirmed both the retry schedule and the original's completion.
    RetryScheduled {
        /// Broker sequence number of the retry, scoped to the source queue.
        sequence_number: i64,
    },
    /// No schedule confirmation was observed. The original was not settled.
    RetryScheduleUnconfirmed,
    /// The retry schedule was confirmed, but the original's completion was not.
    RetryCompletionUnconfirmed {
        /// Broker sequence number of the confirmed retry, scoped to the source queue.
        sequence_number: i64,
    },
    /// The broker-supplied lease expired or was missing.
    LeaseLost,
    /// Renewal failed or timed out. The driver attempted no settlement.
    RenewalUnconfirmed,
    /// Settlement failed, timed out, or had no observed confirmation before stop.
    SettlementUnconfirmed,
    /// The driver stopped before attempting settlement.
    Stopped,
}

/// Result for a received envelope, in the broker delivery order of the batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct AckReceipt {
    /// Validated envelope identity, if decoding succeeded.
    pub id: Option<Uuid>,
    /// Observed result for this delivery alone.
    pub outcome: AckOutcome,
}

/// State of the link after a signalled stop.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AckShutdown {
    /// The link can be used for another batch.
    Running,
    /// The broker confirmed link retirement.
    Retired,
    /// The link was discarded locally without confirmed retirement.
    Unconfirmed,
}

/// Results from one bounded receive-and-process cycle.
#[derive(Debug)]
#[non_exhaustive]
pub struct AckBatch {
    /// One result per delivered message.
    pub receipts: Vec<AckReceipt>,
    /// Whether a stop retired this receiver.
    pub shutdown: AckShutdown,
}

/// A caller-driven native-ack receiver. All deliveries in the local backlog
/// are tracked before a callback is admitted. SDK prefetch is disabled so no
/// additional receipts are aging outside this driver's renewal window.
pub struct NativeAckReceiver {
    links: Option<Links>,
    options: NativeAckOptions,
    capacity: u32,
    observation: Option<watch::Sender<NativeAckSnapshot>>,
}

struct Links {
    receiver: Receiver,
    retry: Option<Publisher>,
}

impl Connection {
    /// Opens native acknowledgments on an ordinary queue or subscription.
    ///
    /// This mode has no session selection and rejects dead-letter subqueues.
    /// The named entity must allow ordinary receivers. Use [`Self::receiver`]
    /// or [`Self::next_session_receiver`] for ordered session ownership.
    pub async fn native_ack_receiver(
        &self,
        source: Source,
        options: NativeAckOptions,
    ) -> Result<NativeAckReceiver, Error> {
        if !matches!(source, Source::Queue(_) | Source::Subscription { .. }) {
            return Err(Error::Invalid(
                "native acknowledgments require a primary source",
            ));
        }
        let capacity = options.validate()?;
        let mut receiver = time::timeout(options.operation_timeout, self.receiver(source, None, 0))
            .await
            .map_err(|_| Error::Service)??;
        receiver.use_single_attempts(options.operation_timeout)?;
        Ok(NativeAckReceiver {
            links: Some(Links {
                receiver,
                retry: None,
            }),
            options,
            capacity,
            observation: None,
        })
    }

    /// Opens native acknowledgments and enables broker-owned scheduled retries
    /// on this same ordinary queue. No topic fan-out or durable inbox is involved.
    pub async fn native_ack_queue_with_scheduled_retry(
        &self,
        queue: String,
        options: NativeAckOptions,
    ) -> Result<NativeAckReceiver, Error> {
        let mut native = self
            .native_ack_receiver(Source::Queue(queue.clone()), options)
            .await?;
        let publisher = time::timeout(
            options.operation_timeout,
            self.publisher([(RETRY_ROUTE.into(), queue)]),
        )
        .await
        .map_err(|_| Error::Service)
        .and_then(|result| result);
        let mut links = native.links.take().ok_or(Error::Closed)?;
        match publisher {
            Ok(publisher) => links.retry = Some(publisher),
            Err(error) => {
                retire(links, options.operation_timeout).await;
                return Err(error);
            }
        }
        native.links = Some(links);
        Ok(native)
    }
}

impl NativeAckReceiver {
    /// Enables or subscribes to local activity and depth observations.
    /// Observers do not drive the receiver or keep its links open.
    pub fn observe(&mut self) -> NativeAckObserver {
        let sender = self.observation.get_or_insert_with(|| {
            let phase = if self.links.is_some() {
                NativeAckPhase::Idle
            } else {
                NativeAckPhase::Closed
            };
            watch::channel(NativeAckSnapshot::initial(
                phase,
                self.capacity,
                self.options.parallelism,
            ))
            .0
        });
        NativeAckObserver {
            receiver: sender.subscribe(),
        }
    }

    /// Receives and processes one bounded batch with automatic receipt renewal.
    ///
    /// The handler must be cancellation safe and return `Complete` only after
    /// processing or durable admission commits. A signalled stop drops pending
    /// handlers, records any interrupted settlement as unconfirmed, and attempts
    /// bounded link retirement. Dropping this future also drops the link and all
    /// handlers; the receiver cannot be reused and broker retirement is unconfirmed.
    /// This driver does not spawn tasks.
    pub async fn process_batch<H, F, S>(&mut self, stop: S, handle: H) -> Result<AckBatch, Error>
    where
        H: Fn(Envelope) -> F + Send + Sync,
        F: Future<Output = AckDisposition> + Send,
        S: Future<Output = ()> + Send,
    {
        let mut links = self.links.take().ok_or(Error::Closed)?;
        let observation = BatchObservation(self.observation.as_ref());
        observation.phase(NativeAckPhase::Receiving);
        let mut stop = pin!(stop);
        let received = tokio::select! {
            biased;
            () = &mut stop => None,
            result = links.receiver.receive(self.capacity, self.options.receive_wait) => Some(result),
        };
        let (receipts, stopped) = match received {
            Some(Ok(messages)) => {
                process(
                    &mut links,
                    messages,
                    self.options,
                    stop,
                    &handle,
                    &observation,
                )
                .await
            }
            Some(Err(error)) => {
                self.links = Some(links);
                observation.finish(NativeAckPhase::ReceiveFailed);
                return Err(error);
            }
            None => (Vec::new(), true),
        };
        let shutdown = if stopped {
            observation.phase(NativeAckPhase::Retiring);
            let shutdown = retire(links, self.options.operation_timeout).await;
            observation.finish(NativeAckPhase::Closed);
            shutdown
        } else {
            self.links = Some(links);
            observation.finish(NativeAckPhase::Idle);
            AckShutdown::Running
        };
        Ok(AckBatch { receipts, shutdown })
    }

    /// Retires the links within the configured operation timeout.
    /// Unsettled deliveries remain eligible for broker redelivery.
    pub async fn close(mut self) -> Result<(), Error> {
        let links = self.links.take().ok_or(Error::Closed)?;
        publish_phase(self.observation.as_ref(), NativeAckPhase::Retiring);
        if retire(links, self.options.operation_timeout).await == AckShutdown::Retired {
            Ok(())
        } else {
            Err(Error::Service)
        }
    }
}

impl Drop for NativeAckReceiver {
    fn drop(&mut self) {
        publish_phase(self.observation.as_ref(), NativeAckPhase::Closed);
    }
}

async fn retire(links: Links, timeout: Duration) -> AckShutdown {
    let close = async {
        tokio::join!(links.receiver.close(), async {
            match links.retry {
                Some(publisher) => publisher.close().await,
                None => Ok(()),
            }
        })
    };
    match time::timeout(timeout, close).await {
        Ok((Ok(()), Ok(()))) => AckShutdown::Retired,
        _ => AckShutdown::Unconfirmed,
    }
}

enum Work {
    Queued(Envelope),
    Active(AbortHandle),
    Ready(AckDisposition),
    RetryScheduled(i64),
    Finished(AckOutcome),
}

struct Slot {
    id: Option<Uuid>,
    deadline: Instant,
    renewal_end: Instant,
    next_renewal: Instant,
    work: Work,
}

impl Slot {
    fn new(message: &HeldMessage, now: Instant, options: NativeAckOptions) -> Self {
        let deadline = message.lock_deadline().unwrap_or(now);
        let (id, work) = match message.decode() {
            Ok(envelope) if deadline > now => (Some(envelope.id()), Work::Queued(envelope)),
            Ok(envelope) => (Some(envelope.id()), Work::Finished(AckOutcome::LeaseLost)),
            Err(_) => (None, Work::Finished(AckOutcome::InvalidEnvelope)),
        };
        Self {
            id,
            deadline,
            renewal_end: now.checked_add(options.maximum_renewal).unwrap_or(now),
            next_renewal: renewal_due(now, deadline, options.lock_duration),
            work,
        }
    }

    fn finish(&mut self, outcome: AckOutcome) {
        if let Work::Active(handle) = &self.work {
            handle.abort();
        }
        self.work = Work::Finished(outcome);
    }

    fn open(&self) -> bool {
        !matches!(self.work, Work::Finished(_))
    }

    fn retained_outcome(&self, otherwise: AckOutcome) -> AckOutcome {
        if let Work::RetryScheduled(sequence_number) = self.work {
            AckOutcome::RetryCompletionUnconfirmed { sequence_number }
        } else {
            otherwise
        }
    }

    fn wake_at(&self, now: Instant) -> Instant {
        if matches!(self.work, Work::Queued(_) | Work::Active(_))
            && self.next_renewal < self.renewal_end
            && now < self.renewal_end
        {
            self.next_renewal.min(self.deadline)
        } else {
            self.deadline
        }
    }
}

fn renewal_due(now: Instant, deadline: Instant, lock_duration: Duration) -> Instant {
    let delay = (deadline.saturating_duration_since(now).min(lock_duration) / 2)
        .max(Duration::from_millis(1));
    now + delay
}

enum Action {
    Renew,
    Settle(AckDisposition),
    Schedule(Duration),
    CompleteRetry(i64),
}

fn next_action(slots: &[Slot], now: Instant) -> Option<(usize, Action)> {
    slots
        .iter()
        .enumerate()
        .filter(|(_, slot)| match &slot.work {
            Work::Ready(_) | Work::RetryScheduled(_) => true,
            Work::Queued(_) | Work::Active(_) => now >= slot.next_renewal && now < slot.renewal_end,
            Work::Finished(_) => false,
        })
        .min_by_key(|(_, slot)| slot.deadline)
        .map(|(index, slot)| {
            let action = match &slot.work {
                Work::Ready(AckDisposition::RetryAfter(delay)) => Action::Schedule(*delay),
                Work::Ready(disposition) => Action::Settle(disposition.clone()),
                Work::RetryScheduled(sequence_number) => Action::CompleteRetry(*sequence_number),
                _ => Action::Renew,
            };
            (index, action)
        })
}

enum HandlerResult {
    Disposition(AckDisposition),
    Panicked,
}

type HandlerCompletion = (usize, Result<HandlerResult, Aborted>);

fn finish_handler(slots: &mut [Slot], (index, result): HandlerCompletion) {
    let slot = &mut slots[index];
    if !matches!(slot.work, Work::Active(_)) {
        return;
    }
    if Instant::now() >= slot.deadline {
        slot.finish(AckOutcome::LeaseLost);
        return;
    }
    match result {
        Ok(HandlerResult::Disposition(AckDisposition::Leave)) => {
            slot.finish(AckOutcome::LeftUnsettled);
        }
        Ok(HandlerResult::Disposition(AckDisposition::DeadLetter(reason)))
            if reason.is_empty() || reason.len() > 256 =>
        {
            slot.finish(AckOutcome::InvalidDisposition);
        }
        Ok(HandlerResult::Disposition(disposition)) => slot.work = Work::Ready(disposition),
        Ok(HandlerResult::Panicked) => slot.finish(AckOutcome::HandlerPanicked),
        Err(_) => slot.finish(AckOutcome::Stopped),
    }
}

fn expire(slots: &mut [Slot], except: Option<usize>) {
    let now = Instant::now();
    for (index, slot) in slots.iter_mut().enumerate() {
        if Some(index) != except && slot.open() && now >= slot.deadline {
            slot.finish(slot.retained_outcome(AckOutcome::LeaseLost));
        }
    }
}

async fn process<H, F, S>(
    links: &mut Links,
    mut messages: Vec<HeldMessage>,
    options: NativeAckOptions,
    mut stop: Pin<&mut S>,
    handle: &H,
    observation: &BatchObservation<'_>,
) -> (Vec<AckReceipt>, bool)
where
    H: Fn(Envelope) -> F + Sync,
    F: Future<Output = AckDisposition> + Send,
    S: Future<Output = ()>,
{
    let now = Instant::now();
    let mut slots: Vec<_> = messages
        .iter()
        .map(|message| Slot::new(message, now, options))
        .collect();
    let mut tasks = FuturesUnordered::new();
    let stopped = loop {
        expire(&mut slots, None);
        for (index, slot) in slots.iter_mut().enumerate() {
            if tasks.len() >= options.parallelism as usize {
                break;
            }
            if matches!(slot.work, Work::Queued(_)) {
                let (abort, registration) = AbortHandle::new_pair();
                if let Work::Queued(envelope) =
                    std::mem::replace(&mut slot.work, Work::Active(abort))
                {
                    tasks.push(async move {
                        let job = AssertUnwindSafe(async { handle(envelope).await }).catch_unwind();
                        let result =
                            Abortable::new(job, registration)
                                .await
                                .map(|result| match result {
                                    Ok(disposition) => HandlerResult::Disposition(disposition),
                                    Err(_) => HandlerResult::Panicked,
                                });
                        (index, result)
                    });
                }
            }
        }
        let now = Instant::now();
        let Some(wake) = slots
            .iter()
            .filter(|slot| slot.open())
            .map(|slot| slot.wake_at(now))
            .min()
        else {
            break stop.as_mut().now_or_never().is_some();
        };
        observation.processing(&slots);
        if let Some((index, action)) = next_action(&slots, now) {
            if run_action(
                links,
                &mut messages[index],
                &mut slots,
                &mut tasks,
                stop.as_mut(),
                index,
                action,
                options,
                observation,
            )
            .await
            {
                break true;
            }
        } else {
            tokio::select! {
                biased;
                () = &mut stop => break true,
                () = time::sleep_until(wake) => {},
                Some(result) = tasks.next(), if !tasks.is_empty() => finish_handler(&mut slots, result),
            }
        }
    };
    drop(tasks);
    let receipts = slots
        .into_iter()
        .map(|slot| AckReceipt {
            id: slot.id,
            outcome: match slot.work {
                Work::Finished(outcome) => outcome,
                _ => slot.retained_outcome(AckOutcome::Stopped),
            },
        })
        .collect();
    (receipts, stopped)
}

#[allow(clippy::too_many_arguments)]
async fn run_action<S, T>(
    links: &mut Links,
    message: &mut HeldMessage,
    slots: &mut [Slot],
    tasks: &mut T,
    mut stop: Pin<&mut S>,
    index: usize,
    action: Action,
    options: NativeAckOptions,
    observation: &BatchObservation<'_>,
) -> bool
where
    S: Future<Output = ()>,
    T: Stream<Item = HandlerCompletion> + Unpin,
{
    let deadline = slots[index].deadline;
    let now = Instant::now();
    if now >= deadline {
        let slot = &mut slots[index];
        slot.finish(slot.retained_outcome(AckOutcome::LeaseLost));
        return false;
    }
    let expires = (now + options.operation_timeout).min(deadline);
    let mut started = false;
    let result = {
        let mut request = pin!(time::timeout_at(expires, async {
            started = true;
            apply(links, message, &action).await
        }));
        loop {
            let other_expiry = slots
                .iter()
                .enumerate()
                .filter(|(other, slot)| *other != index && slot.open())
                .map(|(_, slot)| slot.deadline)
                .min()
                .unwrap_or(expires);
            tokio::select! {
                biased;
                () = &mut stop => break None,
                result = &mut request => break Some(result.unwrap_or(Err(Error::Service))),
                () = time::sleep_until(other_expiry) => {
                    expire(slots, Some(index));
                    observation.processing(slots);
                }
                Some(result) = tasks.next() => {
                    finish_handler(slots, result);
                    observation.processing(slots);
                }
            }
        }
    };
    let slot = &mut slots[index];
    let Some(result) = result else {
        if started {
            match action {
                Action::Settle(_) => slot.finish(AckOutcome::SettlementUnconfirmed),
                Action::Schedule(_) => slot.finish(AckOutcome::RetryScheduleUnconfirmed),
                _ => {}
            }
        }
        return true;
    };
    if !slot.open() {
        return false;
    }
    let confirmed = result.is_ok() && Instant::now() < deadline;
    match action {
        Action::Renew => match message.lock_deadline().filter(|_| confirmed) {
            Some(renewed) => {
                let now = Instant::now();
                slot.deadline = renewed;
                slot.next_renewal = renewal_due(now, renewed, options.lock_duration);
            }
            None => slot.finish(AckOutcome::RenewalUnconfirmed),
        },
        Action::Settle(disposition) => slot.finish(if confirmed {
            match disposition {
                AckDisposition::Complete => AckOutcome::Completed,
                AckDisposition::Abandon => AckOutcome::Abandoned,
                AckDisposition::DeadLetter(_) => AckOutcome::DeadLettered,
                #[cfg(feature = "postgres-recovery")]
                AckDisposition::DeadLetterWithDiagnostics { .. } => AckOutcome::DeadLettered,
                _ => AckOutcome::InvalidDisposition,
            }
        } else {
            AckOutcome::SettlementUnconfirmed
        }),
        Action::Schedule(_) => match result {
            Ok(Observation::Scheduled(sequence_number)) => {
                slot.work = Work::RetryScheduled(sequence_number);
            }
            Err(Error::Invalid(_)) => slot.finish(AckOutcome::InvalidDisposition),
            _ => slot.finish(AckOutcome::RetryScheduleUnconfirmed),
        },
        Action::CompleteRetry(sequence_number) => slot.finish(if confirmed {
            AckOutcome::RetryScheduled { sequence_number }
        } else {
            AckOutcome::RetryCompletionUnconfirmed { sequence_number }
        }),
    }
    false
}

enum Observation {
    Applied,
    Scheduled(i64),
}

async fn apply(
    links: &mut Links,
    message: &mut HeldMessage,
    action: &Action,
) -> Result<Observation, Error> {
    match action {
        Action::Renew => links.receiver.renew(message).await,
        Action::Settle(AckDisposition::Complete) | Action::CompleteRetry(_) => {
            links.receiver.complete(message).await
        }
        Action::Settle(AckDisposition::Abandon) => links.receiver.abandon(message).await,
        Action::Settle(AckDisposition::DeadLetter(reason)) => {
            links.receiver.dead_letter(message, reason).await
        }
        #[cfg(feature = "postgres-recovery")]
        Action::Settle(AckDisposition::DeadLetterWithDiagnostics {
            failure,
            original_destination,
        }) => {
            links
                .receiver
                .dead_letter_with_diagnostics(message, failure.diagnostics(original_destination))
                .await
        }
        Action::Schedule(delay) => {
            let publisher = links
                .retry
                .as_ref()
                .ok_or(Error::Invalid("scheduled retry is not enabled"))?;
            return schedule_retry(publisher, message, *delay)
                .await
                .map(Observation::Scheduled);
        }
        Action::Settle(_) => Err(Error::Invalid("invalid settlement")),
    }
    .map(|()| Observation::Applied)
}

async fn schedule_retry(
    publisher: &Publisher,
    message: &HeldMessage,
    delay: Duration,
) -> Result<i64, Error> {
    let due = SystemTime::now()
        .checked_add(delay)
        .filter(|_| !delay.is_zero())
        .ok_or(Error::Invalid("invalid scheduled retry delay"))?;
    let envelope = message
        .decode()
        .map_err(|_| Error::Invalid("invalid original envelope"))?;
    // A broker can positively acknowledge a deduplication hit without storing
    // a delivery. Give each explicit retry its own broker ID while preserving
    // the logical envelope ID for custody and application deduplication.
    let native_id = format!("raddle-retry-{}", Uuid::new_v4());
    publisher
        .schedule_with_message_id(RETRY_ROUTE, &envelope, due, Some(native_id))
        .await
        .map(|scheduled| scheduled.sequence_number)
        .map_err(|error| match error {
            TransportError::Rejected => Error::Invalid("invalid scheduled retry"),
            _ => Error::Service,
        })
}
