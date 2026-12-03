use std::sync::Arc;
use std::time::Duration;

use aws_sdk_sqs::Client;
use aws_sdk_sqs::types::{
    ChangeMessageVisibilityBatchRequestEntry, DeleteMessageBatchRequestEntry,
    MessageSystemAttributeName,
};
use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeLimits};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use uuid::Uuid;

use crate::config::{MAX_VISIBILITY, NATIVE_BATCH, client_without_retries, project_broker_group};
use crate::error::{classify, entry_error};
use crate::publisher::one_outcome;
use crate::wire::Notification;
use crate::{
    Canonical, DeliveryOptions, EnvelopeMapper, Error, Inbound, Message, Queue, Timing, fragments,
};

/// Listener execution contract.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ListenMode {
    /// Caller processes deliveries inline; renewal is optional.
    #[default]
    Inline,
    /// Parallel standard-queue processing; `process` always maintains visibility.
    NativeAck,
}

/// Receive and custody options for a queue.
#[derive(Clone, Debug)]
pub struct ReceiveSettings {
    /// Endpoint mode. Native acknowledgement mode is incompatible with FIFO.
    pub mode: ListenMode,
    /// SQS long-poll wait, 0–20 seconds.
    pub wait_seconds: u8,
    /// Initial visibility lease in seconds, 1–43200, greater than the poll wait.
    pub visibility_seconds: u32,
    /// Maximum physical messages per receive, 1–10.
    pub batch_size: u8,
    /// Maximum physical receipts held by this receiver, including partial fragments.
    pub max_in_flight: usize,
    /// Maximum physical receipts per delete request, 1–10.
    pub delete_batch_size: u8,
    /// Inline callback visibility heartbeat.
    pub extend_inline: bool,
    /// Maximum receipt age for automatic visibility renewal, in seconds.
    pub max_lease_seconds: u32,
    /// Stop collecting fragments for an incomplete message after this interval.
    pub reassembly_timeout: Duration,
    /// If present, decode SNS notification wrappers and require this topic ARN.
    /// For SNS raw delivery, leave this unset.
    pub wrapped_sns_topic: Option<String>,
    /// Stable broker/account and tenant scope for fallback IDs. Defaults to the queue URL.
    pub identity_scope: Option<String>,
    /// Canonical envelope bounds passed to the mapper.
    pub limits: EnvelopeLimits,
    /// Deadline for AWS calls, excluding any long-poll wait.
    pub timing: Timing,
}

impl Default for ReceiveSettings {
    fn default() -> Self {
        Self {
            mode: ListenMode::Inline,
            wait_seconds: 5,
            visibility_seconds: 30,
            batch_size: 10,
            max_in_flight: 100,
            delete_batch_size: 10,
            extend_inline: false,
            max_lease_seconds: MAX_VISIBILITY,
            reassembly_timeout: Duration::from_secs(300),
            wrapped_sns_topic: None,
            identity_scope: None,
            limits: EnvelopeLimits::default(),
            timing: Timing::default(),
        }
    }
}

/// Callback result; the adapter never infers custody from deserialization.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Disposition {
    /// The handler or durable sink took custody; delete the native receipt(s).
    Complete,
    /// Keep the original message and let the visibility window expire.
    Leave,
    /// Explicitly make the original message visible after this many seconds.
    RetryAfter(u32),
}

/// One logical delivery, owning private receipts. Dropping it never acknowledges it.
pub struct Delivery {
    owner: Uuid,
    envelope: Result<Envelope, Error>,
    raw: Result<Message, Error>,
    receipts: Vec<Receipt>,
    forwarded_to: Option<Queue>,
}

impl Delivery {
    /// Maps a valid envelope or reports a mapping failure; either retains custody.
    pub fn envelope(&self) -> Result<&Envelope, Error> {
        self.envelope.as_ref().map_err(|error| *error)
    }

    /// Native body and attributes before envelope mapping (after fragment assembly).
    pub fn message(&self) -> Result<&Message, Error> {
        self.raw.as_ref().map_err(|error| *error)
    }

    /// Broker's approximate receive count for this logical delivery, when supplied.
    pub fn receive_count(&self) -> Option<u32> {
        self.receipts.first()?.count
    }

    /// SQS message ID (first physical message for fragments).
    pub fn message_id(&self) -> Option<&str> {
        self.receipts.first()?.message_id.as_deref()
    }

    /// Native message group ID, when supplied.
    pub fn group(&self) -> Option<&str> {
        self.receipts.first()?.group.as_deref()
    }

    /// Whether every receipt has an observed positive delete response.
    pub fn completed(&self) -> bool {
        self.receipts
            .iter()
            .all(|receipt| receipt.state == State::Deleted)
    }

    /// Destination that accepted a forwarded copy even if deletion failed.
    /// Repeating the same forward then only retries deletion.
    pub fn forwarded_to(&self) -> Option<&Queue> {
        self.forwarded_to.as_ref()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum State {
    Held,
    DeletePending,
    Deleted,
    Released,
    Lost,
    VisibilityUncertain,
}

pub(crate) struct Receipt {
    pub(crate) message_id: Option<String>,
    pub(crate) group: Option<String>,
    handle: String,
    count: Option<u32>,
    sent: Option<DateTime<Utc>>,
    since: Instant,
    until: Instant,
    state: State,
    permit: Option<OwnedSemaphorePermit>,
}

impl Receipt {
    pub(crate) fn valid_at(&self, now: Instant) -> bool {
        self.until > now && self.state == State::Held
    }

    fn start_delete(&mut self, now: Instant) -> Result<Option<bool>, Error> {
        match self.state {
            State::Deleted => Ok(None),
            State::DeletePending if now >= self.until => Err(Error::Uncertain),
            State::Held | State::DeletePending if now < self.until => {
                let was_uncertain = self.state == State::DeletePending;
                self.state = State::DeletePending;
                Ok(Some(was_uncertain))
            }
            State::VisibilityUncertain => Err(Error::Uncertain),
            _ => Err(Error::LeaseLost),
        }
    }

    fn finish_delete(
        &mut self,
        result: Result<(), Error>,
        was_uncertain: bool,
    ) -> Result<(), Error> {
        if result.is_ok() {
            if Instant::now() >= self.until {
                return Err(Error::Uncertain);
            }
            self.state = State::Deleted;
            self.permit = None;
        } else if was_uncertain || result == Err(Error::Uncertain) {
            // A later refusal cannot rule out acceptance of the earlier delete.
            return Err(Error::Uncertain);
        } else if result == Err(Error::LeaseLost) {
            self.state = State::Lost;
            self.permit = None;
        } else {
            self.state = State::Held;
        }
        // On any uncertain response permit only another delete while the lease
        // still has a conservative local bound, never a conflicting release.
        result
    }
}

/// Caller-owned SQS receiver. No implicit task, acknowledgement or queue mutation.
pub struct Receiver {
    client: Client,
    queue: Queue,
    settings: ReceiveSettings,
    mapper: Option<Arc<dyn EnvelopeMapper>>,
    dispatch_verifier: Option<Box<DispatchVerifier>>,
    owner: Uuid,
    identity: Uuid,
    permits: Arc<Semaphore>,
    partials: fragments::Reassembler,
}

type DispatchVerifier = dyn Fn(&Envelope) -> Result<(), Error> + Send + Sync;

impl Receiver {
    /// Binds an SQS client, queue and explicit receive settings.
    pub fn new(client: Client, queue: Queue, settings: ReceiveSettings) -> Result<Self, Error> {
        let max = usize::from(settings.batch_size);
        if settings.wait_seconds > 20
            || !(1..=NATIVE_BATCH).contains(&max)
            || !(max..=4096).contains(&settings.max_in_flight)
            || !(1..=NATIVE_BATCH).contains(&usize::from(settings.delete_batch_size))
            || !(u32::from(settings.wait_seconds) + 1..=MAX_VISIBILITY)
                .contains(&settings.visibility_seconds)
            || !(1..=MAX_VISIBILITY).contains(&settings.max_lease_seconds)
            || settings.reassembly_timeout.is_zero()
            || settings.reassembly_timeout > Duration::from_secs(3600)
            || (queue.name().is_fifo() && settings.mode == ListenMode::NativeAck)
        {
            return Err(Error::Configuration);
        }
        let broker = settings.identity_scope.as_deref().unwrap_or(queue.url());
        if broker.is_empty() || broker.len() > 2048 {
            return Err(Error::Configuration);
        }
        let scope = Uuid::new_v5(&Uuid::NAMESPACE_URL, broker.as_bytes());
        let identity = Uuid::new_v5(&scope, queue.name().as_str().as_bytes());
        Ok(Self {
            client: client_without_retries(&client),
            queue,
            mapper: None,
            dispatch_verifier: None,
            owner: Uuid::new_v4(),
            identity,
            permits: Arc::new(Semaphore::new(settings.max_in_flight)),
            settings,
            partials: Default::default(),
        })
    }

    /// Selects the same endpoint mapping as senders, or a receive-only mapping.
    pub fn mapper(mut self, mapper: Arc<dyn EnvelopeMapper>) -> Self {
        self.mapper = Some(mapper);
        self
    }

    /// Requires explicit application verification before accepting canonical
    /// dispatch on an inline receiver. The verifier must establish the producer's
    /// authority to set dispatch; broker groups and plain headers are not proof.
    /// Custom mapping and native-ack processing cannot accept canonical dispatch.
    pub fn verify_dispatch(
        mut self,
        verify: impl Fn(&Envelope) -> Result<(), Error> + Send + Sync + 'static,
    ) -> Result<Self, Error> {
        if self.settings.mode != ListenMode::Inline || self.mapper.is_some() {
            return Err(Error::Configuration);
        }
        self.dispatch_verifier = Some(Box::new(verify));
        Ok(self)
    }

    /// Bounded poll; expired incomplete fragments are released locally without deletion.
    /// FIFO callers must handle each returned batch serially before polling again.
    pub async fn receive(&mut self) -> Result<Vec<Delivery>, Error> {
        self.partials.expire();
        let amount = self
            .permits
            .available_permits()
            .min(usize::from(self.settings.batch_size));
        if amount == 0 {
            return Ok(Vec::new());
        }
        let mut permits = Vec::with_capacity(amount);
        for _ in 0..amount {
            permits.push(
                Arc::clone(&self.permits)
                    .try_acquire_owned()
                    .map_err(|_| Error::Retryable)?,
            );
        }
        let wait = Duration::from_secs(u64::from(self.settings.wait_seconds));
        let since = Instant::now();
        let until = since + Duration::from_secs(u64::from(self.settings.visibility_seconds));
        let response = tokio::time::timeout(
            self.settings.timing.timeout() + wait,
            self.client
                .receive_message()
                .queue_url(self.queue.url())
                .max_number_of_messages(amount as i32)
                .wait_time_seconds(i32::from(self.settings.wait_seconds))
                .visibility_timeout(self.settings.visibility_seconds as i32)
                .message_attribute_names("All")
                .message_system_attribute_names(MessageSystemAttributeName::All)
                .send(),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(|error| classify(error, false))?;
        let mut deliveries = Vec::new();
        self.partials.expire();
        for (record, permit) in response.messages().iter().zip(permits) {
            let Some(handle) = record.receipt_handle().filter(|handle| !handle.is_empty()) else {
                continue;
            };
            let system = |name| {
                record
                    .attributes()
                    .and_then(|attributes| attributes.get(&name))
            };
            let receipt = Receipt {
                message_id: record.message_id().map(str::to_owned),
                group: system(MessageSystemAttributeName::MessageGroupId).cloned(),
                handle: handle.to_owned(),
                count: system(MessageSystemAttributeName::ApproximateReceiveCount)
                    .and_then(|value| value.parse().ok()),
                sent: system(MessageSystemAttributeName::SentTimestamp)
                    .and_then(|value| value.parse().ok())
                    .and_then(DateTime::from_timestamp_millis),
                since,
                until,
                state: State::Held,
                permit: Some(permit),
            };
            if let Some(delivery) = self.accept(Message::from_sqs(record), receipt) {
                deliveries.push(delivery);
            }
        }
        Ok(deliveries)
    }

    fn accept(&mut self, raw: Result<Message, Error>, receipt: Receipt) -> Option<Delivery> {
        let mut raw = raw;
        if let Ok(message) = &mut raw {
            match fragments::Header::remove(message) {
                Ok(Some(header)) => {
                    let assembled = self.partials.accept(
                        header,
                        raw.ok()?,
                        receipt,
                        self.settings.reassembly_timeout,
                        self.settings.limits.max_bytes,
                    )?;
                    return Some(self.delivery(
                        Ok(assembled.message),
                        assembled.receipts,
                        Some(assembled.id),
                    ));
                }
                Ok(None) => {}
                Err(error) => raw = Err(error),
            }
        }
        Some(self.delivery(raw, vec![receipt], None))
    }

    fn delivery(
        &self,
        raw: Result<Message, Error>,
        receipts: Vec<Receipt>,
        fragment: Option<Uuid>,
    ) -> Delivery {
        let envelope = raw.as_ref().map_err(|error| *error).and_then(|message| {
            let first = receipts.first().ok_or(Error::Mapping)?;
            if let Some(topic) = &self.settings.wrapped_sns_topic {
                let (wrapper, inner) = Notification::decode(message, Some(topic))?;
                return self.decode(
                    &inner,
                    Inbound {
                        id: self.id("sns", &wrapper.message_id),
                        created_at: wrapper.timestamp.unwrap_or(DateTime::UNIX_EPOCH),
                        topic: Some(&wrapper.topic_arn),
                    },
                );
            }
            let id = match fragment {
                Some(id) => self.id("fragments", &id.to_string()),
                None => self.id("sqs", first.message_id.as_deref().ok_or(Error::Mapping)?),
            };
            self.decode(
                message,
                Inbound {
                    id,
                    created_at: first.sent.unwrap_or(DateTime::UNIX_EPOCH),
                    topic: None,
                },
            )
        });
        Delivery {
            owner: self.owner,
            envelope,
            raw,
            receipts,
            forwarded_to: None,
        }
    }

    fn decode(&self, message: &Message, inbound: Inbound<'_>) -> Result<Envelope, Error> {
        let envelope = self.mapper.as_deref().unwrap_or(&Canonical).decode(
            message,
            inbound,
            self.settings.limits,
        )?;
        if envelope.dispatch().is_some() {
            if self.mapper.is_some() {
                return Err(Error::Rejected);
            }
            let verify = self.dispatch_verifier.as_deref().ok_or(Error::Rejected)?;
            let group = project_broker_group(&envelope, None)?;
            DeliveryOptions {
                group,
                ..Default::default()
            }
            .keys(false, envelope.id())?;
            verify(&envelope)?;
        }
        Ok(envelope)
    }

    fn id(&self, kind: &str, id: &str) -> Uuid {
        let scope = Uuid::new_v5(&self.identity, kind.as_bytes());
        Uuid::new_v5(&scope, id.as_bytes())
    }

    /// Deletes an original delivery after business completion or committed custody.
    pub async fn complete(&self, delivery: &mut Delivery) -> Result<(), Error> {
        let mut results = self.complete_batch(std::slice::from_mut(delivery)).await;
        results.pop().unwrap_or(Err(Error::Uncertain))
    }

    /// Deletes selected deliveries after custody, reporting each original independently.
    /// A missing/ambiguous per-item reply is not positive acknowledgement.
    pub async fn complete_batch(&self, deliveries: &mut [Delivery]) -> Vec<Result<(), Error>> {
        let mut results = vec![Ok(()); deliveries.len()];
        let mut chunk = Vec::new();
        let max = usize::from(self.settings.delete_batch_size);
        for (position, delivery) in deliveries.iter_mut().enumerate() {
            if delivery.owner != self.owner {
                results[position] = Err(Error::Configuration);
                continue;
            }
            for receipt in &mut delivery.receipts {
                chunk.push((position, receipt));
                if chunk.len() == max {
                    self.delete_chunk(&mut results, std::mem::take(&mut chunk))
                        .await;
                }
            }
        }
        if !chunk.is_empty() {
            self.delete_chunk(&mut results, chunk).await;
        }
        results
    }

    async fn delete_chunk(
        &self,
        results: &mut [Result<(), Error>],
        chunk: Vec<(usize, &mut Receipt)>,
    ) {
        let mut pending = Vec::with_capacity(chunk.len());
        for (position, receipt) in chunk {
            match receipt.start_delete(Instant::now()) {
                Ok(Some(was_uncertain)) => pending.push((position, receipt, was_uncertain)),
                Ok(None) => {}
                Err(error) => record_error(&mut results[position], Err(error)),
            }
        }
        if pending.len() == 1 {
            let (position, receipt, was_uncertain) = pending.remove(0);
            let outcome = self
                .settings
                .timing
                .run(
                    self.client
                        .delete_message()
                        .queue_url(self.queue.url())
                        .receipt_handle(&receipt.handle)
                        .send(),
                )
                .await
                .and_then(|response| response.map(|_| ()).map_err(|error| classify(error, true)));
            record_error(
                &mut results[position],
                receipt.finish_delete(outcome, was_uncertain),
            );
            return;
        }
        let entries: Vec<_> = pending
            .iter()
            .enumerate()
            .filter_map(|(index, (_, receipt, _))| {
                DeleteMessageBatchRequestEntry::builder()
                    .id(index.to_string())
                    .receipt_handle(&receipt.handle)
                    .build()
                    .ok()
            })
            .collect();
        if entries.is_empty() {
            return;
        }
        let response = self
            .settings
            .timing
            .run(
                self.client
                    .delete_message_batch()
                    .queue_url(self.queue.url())
                    .set_entries(Some(entries))
                    .send(),
            )
            .await
            .and_then(|response| response.map_err(|error| classify(error, true)));
        for (index, (position, receipt, was_uncertain)) in pending.into_iter().enumerate() {
            let id = index.to_string();
            let outcome = match &response {
                Ok(response) => one_outcome(
                    response
                        .successful()
                        .iter()
                        .filter(|entry| entry.id() == id)
                        .map(|_| Ok(())),
                    response
                        .failed()
                        .iter()
                        .filter(|entry| entry.id() == id)
                        .map(|entry| Err(entry_error(entry.code(), entry.sender_fault(), true))),
                ),
                Err(error) => Err(*error),
            };
            record_error(
                &mut results[position],
                receipt.finish_delete(outcome, was_uncertain),
            );
        }
    }

    /// Refreshes this delivery's visibility within its configured lifetime.
    pub async fn renew(&self, delivery: &mut Delivery) -> Result<(), Error> {
        self.check_owner(delivery)?;
        self.change_visibility(
            &mut delivery.receipts,
            self.settings.visibility_seconds,
            false,
        )
        .await
    }

    /// Releases this delivery for broker redelivery (which may be delayed).
    pub async fn retry_after(&self, delivery: &mut Delivery, seconds: u32) -> Result<(), Error> {
        self.check_owner(delivery)?;
        if seconds > MAX_VISIBILITY {
            return Err(Error::Configuration);
        }
        self.change_visibility(&mut delivery.receipts, seconds, true)
            .await
    }

    fn check_owner(&self, delivery: &Delivery) -> Result<(), Error> {
        if delivery.owner == self.owner {
            Ok(())
        } else {
            Err(Error::Configuration)
        }
    }

    async fn change_visibility(
        &self,
        receipts: &mut [Receipt],
        seconds: u32,
        release: bool,
    ) -> Result<(), Error> {
        let now = Instant::now();
        let ceiling = Duration::from_secs(u64::from(if release {
            MAX_VISIBILITY
        } else {
            self.settings.max_lease_seconds
        }));
        let mut entries = Vec::with_capacity(receipts.len());
        let mut new_deadlines = Vec::with_capacity(receipts.len());
        for (index, receipt) in receipts.iter().enumerate() {
            if !receipt.valid_at(now) {
                return Err(if receipt.state == State::VisibilityUncertain {
                    Error::Uncertain
                } else {
                    Error::LeaseLost
                });
            }
            let remaining = (receipt.since + ceiling)
                .saturating_duration_since(now)
                .as_secs();
            let requested = u64::from(seconds).min(remaining);
            if (seconds > 0 && requested == 0) || (release && requested != u64::from(seconds)) {
                return Err(Error::LeaseLost);
            }
            new_deadlines.push(now + Duration::from_secs(requested));
            entries.push(
                ChangeMessageVisibilityBatchRequestEntry::builder()
                    .id(index.to_string())
                    .receipt_handle(&receipt.handle)
                    .visibility_timeout(requested as i32)
                    .build()
                    .map_err(|_| Error::Configuration)?,
            );
        }
        for receipt in receipts.iter_mut() {
            receipt.state = State::VisibilityUncertain;
        }
        let response = self
            .settings
            .timing
            .run(
                self.client
                    .change_message_visibility_batch()
                    .queue_url(self.queue.url())
                    .set_entries(Some(entries))
                    .send(),
            )
            .await
            .and_then(|response| response.map_err(|error| classify(error, true)));
        let mut result = Ok(());
        for (index, (receipt, deadline)) in receipts.iter_mut().zip(new_deadlines).enumerate() {
            let id = index.to_string();
            let outcome = match &response {
                Ok(response) => one_outcome(
                    response
                        .successful()
                        .iter()
                        .filter(|entry| entry.id() == id)
                        .map(|_| Ok(())),
                    response
                        .failed()
                        .iter()
                        .filter(|entry| entry.id() == id)
                        .map(|entry| Err(entry_error(entry.code(), entry.sender_fault(), true))),
                ),
                Err(error) => Err(*error),
            };
            match outcome {
                Ok(())
                    if Instant::now() < receipt.until && (release || Instant::now() < deadline) =>
                {
                    receipt.until = deadline;
                    receipt.state = if release {
                        receipt.permit = None;
                        State::Released
                    } else {
                        State::Held
                    };
                }
                Ok(()) => record_error(&mut result, Err(Error::Uncertain)),
                Err(error) => {
                    receipt.state = match error {
                        Error::LeaseLost => {
                            receipt.permit = None;
                            State::Lost
                        }
                        Error::Uncertain => State::VisibilityUncertain,
                        _ => State::Held,
                    };
                    record_error(&mut result, Err(error));
                }
            }
        }
        result
    }

    /// Runs an application callback and settles only its explicit disposition.
    /// `NativeAck` always renews, `Inline` renews if enabled. Start this future
    /// when taking responsibility for the delivery, including any waiting for
    /// a local lane. Lease failure cancels the callback; it must be cancellation safe.
    pub async fn process(
        &self,
        delivery: &mut Delivery,
        handler: impl AsyncFnOnce(&Envelope) -> Disposition,
    ) -> Result<(), Error> {
        self.check_owner(delivery)?;
        let disposition = {
            let envelope = delivery.envelope.as_ref().map_err(|error| *error)?;
            if delivery
                .receipts
                .iter()
                .any(|receipt| !receipt.valid_at(Instant::now()))
            {
                return Err(Error::LeaseLost);
            }
            let run = handler(envelope);
            tokio::pin!(run);
            if self.settings.extend_inline || self.settings.mode == ListenMode::NativeAck {
                let period =
                    Duration::from_millis(u64::from(self.settings.visibility_seconds) * 500);
                loop {
                    let now = Instant::now();
                    let next = delivery
                        .receipts
                        .iter()
                        .map(|receipt| receipt.until - period)
                        .min()
                        .unwrap_or(now);
                    tokio::select! {
                        biased;
                        disposition = &mut run => break disposition,
                        _ = tokio::time::sleep_until(next.max(now)) => {
                            self.change_visibility(&mut delivery.receipts, self.settings.visibility_seconds, false).await?;
                            // A renewal clamped at the age limit may leave less than
                            // half a period. Wait out the remaining lease without spinning.
                            if let Some(deadline) = delivery.receipts.iter().map(|receipt| receipt.until).min()
                                && deadline <= Instant::now() + period
                            {
                                break tokio::select! {
                                    disposition = &mut run => disposition,
                                    _ = tokio::time::sleep_until(deadline) => return Err(Error::LeaseLost),
                                };
                            }
                        }
                    }
                }
            } else {
                run.await
            }
        };
        match disposition {
            Disposition::Complete => self.complete(delivery).await,
            Disposition::Leave => Ok(()),
            Disposition::RetryAfter(seconds) => self.retry_after(delivery, seconds).await,
        }
    }

    /// Sends a copy to a distinct standard queue (typically a DLQ), then
    /// deletes the original only after a confirmed copy. A lost send response
    /// can duplicate the copy on retry; target consumers must be idempotent.
    pub async fn forward(&self, delivery: &mut Delivery, destination: &Queue) -> Result<(), Error> {
        self.check_owner(delivery)?;
        if destination == &self.queue || destination.name().is_fifo() {
            return Err(Error::Configuration);
        }
        if let Some(forwarded) = &delivery.forwarded_to {
            if forwarded != destination {
                return Err(Error::Configuration);
            }
        } else {
            if delivery
                .receipts
                .iter()
                .any(|receipt| !receipt.valid_at(Instant::now()))
            {
                return Err(Error::LeaseLost);
            }
            let message = delivery.message()?;
            let response = self
                .settings
                .timing
                .run(
                    self.client
                        .send_message()
                        .queue_url(destination.url())
                        .message_body(&message.body)
                        .set_message_attributes(Some(message.sqs_attributes()?))
                        .send(),
                )
                .await?
                .map_err(|error| classify(error, false))?;
            if response.message_id().is_none_or(str::is_empty) {
                return Err(Error::Uncertain);
            }
            delivery.forwarded_to = Some(destination.clone());
        }
        self.complete(delivery).await
    }
}

fn record_error(result: &mut Result<(), Error>, next: Result<(), Error>) {
    if let Err(next) = next {
        *result = match *result {
            Ok(()) => Err(next),
            Err(previous) if previous == next => Err(next),
            Err(_) => Err(Error::Uncertain),
        };
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::sync::Semaphore;
    use tokio::time::Instant;

    use super::{Error, Receipt, State};

    #[test]
    fn a_late_refusal_does_not_resolve_an_uncertain_delete() -> Result<(), Error> {
        let now = Instant::now();
        let mut receipt = Receipt {
            message_id: None,
            group: None,
            handle: String::new(),
            count: None,
            sent: None,
            since: now,
            until: now + Duration::from_secs(10),
            state: State::Held,
            permit: Some(
                Arc::new(Semaphore::new(1))
                    .try_acquire_owned()
                    .map_err(|_| Error::Configuration)?,
            ),
        };
        let initial = receipt.start_delete(now)?;
        assert_eq!(initial, Some(false));
        assert_eq!(
            receipt.finish_delete(Err(Error::Uncertain), false),
            Err(Error::Uncertain)
        );
        let retry = receipt.start_delete(now)?;
        assert_eq!(retry, Some(true));
        assert_eq!(
            receipt.finish_delete(Err(Error::LeaseLost), true),
            Err(Error::Uncertain)
        );
        assert_eq!(
            receipt.start_delete(now + Duration::from_secs(10)),
            Err(Error::Uncertain)
        );
        Ok(())
    }
}
