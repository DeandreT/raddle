use std::sync::Arc;
use std::time::Duration;

use aws_sdk_sqs::Client;
use aws_sdk_sqs::operation::change_message_visibility_batch::ChangeMessageVisibilityBatchOutput;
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

#[cfg(feature = "managed-polling")]
pub(crate) mod managed;
#[cfg(feature = "assigned-native-ack")]
pub(crate) mod native;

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
    /// Maximum physical messages per receive, 1–10. FIFO receives one at a time.
    pub batch_size: u8,
    /// Maximum physical receipts held by this receiver, including partial fragments.
    /// FIFO holds only one.
    pub max_in_flight: usize,
    /// Maximum physical receipts per delete request, 1–10.
    pub delete_batch_size: u8,
    /// Inline callback visibility heartbeat.
    pub extend_inline: bool,
    /// Maximum receipt age for automatic visibility renewal, in seconds.
    pub max_lease_seconds: u32,
    /// Interpret reserved fragment attributes on this exclusively consumed
    /// standard queue; disabled by default.
    pub reassemble_fragments: bool,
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
            reassemble_fragments: false,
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
    projected: bool,
    receipts: Vec<Receipt>,
    forwarded_to: Option<Queue>,
}

impl Delivery {
    /// Maps a valid envelope or reports a mapping failure; either retains custody.
    pub fn envelope(&self) -> Result<&Envelope, Error> {
        self.envelope.as_ref().map_err(|error| *error)
    }

    /// Native body and requested attributes before envelope mapping (after fragment assembly).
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
    Released(u32),
    Lost,
    VisibilityRejected,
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
    // A dropped/uncertain heartbeat does not void the previously confirmed
    // lease, but another visibility change could race the request at SQS.
    renewal_unconfirmed: bool,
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
            State::VisibilityRejected => Err(Error::Rejected),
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
    // None requests All; an empty list omits the user attribute selector.
    attribute_names: Option<Vec<String>>,
    mapper: Option<Arc<dyn EnvelopeMapper>>,
    dispatch_verifier: Option<Box<DispatchVerifier>>,
    #[cfg(feature = "assigned-shards")]
    assigned_standard: bool,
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
        let fifo = queue.name().is_fifo();
        if settings.wait_seconds > 20
            || !(1..=NATIVE_BATCH).contains(&max)
            || !(max..=4096).contains(&settings.max_in_flight)
            || !(1..=NATIVE_BATCH).contains(&usize::from(settings.delete_batch_size))
            || !(u32::from(settings.wait_seconds) + 1..=MAX_VISIBILITY)
                .contains(&settings.visibility_seconds)
            || !(1..=MAX_VISIBILITY).contains(&settings.max_lease_seconds)
            || settings.reassembly_timeout.is_zero()
            || settings.reassembly_timeout > Duration::from_secs(3600)
            || (fifo && settings.mode == ListenMode::NativeAck)
            || (settings.reassemble_fragments
                && (fifo || settings.max_in_flight < fragments::MAX_FRAGMENTS))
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
            attribute_names: None,
            queue,
            mapper: None,
            dispatch_verifier: None,
            #[cfg(feature = "assigned-shards")]
            assigned_standard: false,
            owner: Uuid::new_v4(),
            identity,
            permits: Arc::new(Semaphore::new(if fifo {
                1
            } else {
                settings.max_in_flight
            })),
            settings,
            partials: Default::default(),
        })
    }

    /// Select exact, case-sensitive user attributes for ordinary inline Standard polls.
    /// The default `["All"]` requests every attribute. `[]` requests none except
    /// framing required by fragment reassembly. System metadata is always requested.
    /// Include every attribute your mapper needs. Projected deliveries cannot be
    /// forwarded opaquely to quarantine, even after restoring `["All"]`.
    pub fn with_message_attribute_names(mut self, names: &[&str]) -> Result<Self, Error> {
        if self.settings.mode != ListenMode::Inline
            || self.queue.name().is_fifo()
            || self.settings.wrapped_sns_topic.is_some()
        {
            return Err(Error::Configuration);
        }
        if names == ["All"] {
            self.attribute_names = None;
            return Ok(self);
        }
        let framing = if self.settings.reassemble_fragments {
            &fragments::KEYS[..]
        } else {
            &[]
        };
        let mut selected = Vec::<String>::new();
        for &name in names.iter().chain(framing) {
            if name == "All" || !crate::wire::valid_attribute_name(name) {
                return Err(Error::Configuration);
            }
            if !selected.iter().any(|item| item == name) {
                selected.push(name.to_owned());
            }
        }
        self.attribute_names = Some(selected);
        Ok(self)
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

    #[cfg(feature = "assigned-shards")]
    pub(crate) fn assigned_standard(
        self,
        verify: impl Fn(&Envelope) -> Result<(), Error> + Send + Sync + 'static,
    ) -> Result<Self, Error> {
        if self.queue.name().is_fifo() {
            return Err(Error::Configuration);
        }
        let mut receiver = self.verify_dispatch(verify)?;
        receiver.assigned_standard = true;
        Ok(receiver)
    }

    /// Bounded poll; expired incomplete fragments are released locally without deletion.
    /// FIFO restricts each receive to one receipt, and does not poll while a
    /// previously returned receipt is still locally held. SQS then owns group gating.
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
                .set_message_attribute_names(match &self.attribute_names {
                    None => Some(vec!["All".to_owned()]),
                    Some(names) if names.is_empty() => None,
                    Some(names) => Some(names.clone()),
                })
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
                renewal_unconfirmed: false,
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
        if self.settings.reassemble_fragments
            && let Ok(message) = &mut raw
        {
            match fragments::Header::remove(message) {
                Ok(Some(header)) => {
                    let assembled = self.partials.accept(
                        header,
                        raw.ok()?,
                        receipt,
                        self.settings.reassembly_timeout,
                        self.settings.limits.max_bytes,
                    )?;
                    return Some(self.delivery(assembled.message, assembled.receipts));
                }
                Ok(None) => {}
                Err(error) => raw = Err(error),
            }
        }
        Some(self.delivery(raw, vec![receipt]))
    }

    fn delivery(&self, raw: Result<Message, Error>, receipts: Vec<Receipt>) -> Delivery {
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
            let id = self.id("sqs", first.message_id.as_deref().ok_or(Error::Mapping)?);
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
            projected: self.attribute_names.is_some(),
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
            #[cfg(feature = "assigned-shards")]
            if self.assigned_standard {
                // The numbered queue carries the group; no FIFO key is required.
                verify(&envelope)?;
                return Ok(envelope);
            }
            // Only the private numbered listener installs a NativeAck verifier.
            // Its logical group selects a slot, not an AWS fair-queue key.
            #[cfg(feature = "assigned-native-ack")]
            if self.settings.mode == ListenMode::NativeAck {
                verify(&envelope)?;
                return Ok(envelope);
            }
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
    /// Retry with the same delay after partial success. A distinct delay is
    /// refused once any constituent receipt has been released.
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
        let VisibilityPlan {
            entries,
            attempts,
            status,
        } = visibility_plan(
            receipts,
            seconds,
            release,
            self.settings.max_lease_seconds,
            Instant::now(),
        )?;
        if entries.is_empty() {
            return status;
        }
        for (index, _) in &attempts {
            if release {
                receipts[*index].state = State::VisibilityUncertain;
            } else {
                receipts[*index].renewal_unconfirmed = true;
            }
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
        apply_visibility(
            receipts,
            attempts,
            release.then_some(seconds),
            status,
            response,
        )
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
            let mut expiry = lease_expiry(&delivery.receipts)?;
            let heartbeat =
                self.settings.extend_inline || self.settings.mode == ListenMode::NativeAck;
            let period = Duration::from_millis(u64::from(self.settings.visibility_seconds) * 500);
            let mut next = heartbeat.then_some(expiry - period);
            loop {
                if let Some(next_heartbeat) = next {
                    tokio::select! {
                        biased;
                        _ = tokio::time::sleep_until(expiry) => return Err(Error::LeaseLost),
                        disposition = &mut run => break disposition,
                        _ = tokio::time::sleep_until(next_heartbeat) => {}
                    }
                    let renewal = self.change_visibility(
                        &mut delivery.receipts,
                        self.settings.visibility_seconds,
                        false,
                    );
                    match race_renewal(run.as_mut(), renewal, expiry).await? {
                        Heartbeat::Handled(disposition) => break disposition,
                        Heartbeat::Renewed(result) => {
                            // A connection failure says nothing about an extension,
                            // but cannot shorten the last confirmed lease.
                            if result == Err(Error::LeaseLost) {
                                return Err(Error::LeaseLost);
                            }
                            let updated = lease_expiry(&delivery.receipts)?;
                            next = (result == Err(Error::Retryable) || updated > expiry)
                                .then_some(Instant::now() + period)
                                .filter(|next| *next < updated);
                            expiry = updated;
                        }
                    }
                } else {
                    break tokio::select! {
                        biased;
                        _ = tokio::time::sleep_until(expiry) => return Err(Error::LeaseLost),
                        disposition = &mut run => disposition,
                    };
                }
            }
        };
        match disposition {
            Disposition::Complete => self.complete(delivery).await,
            Disposition::Leave => Ok(()),
            Disposition::RetryAfter(seconds) => self.retry_after(delivery, seconds).await,
        }
    }

    /// Copies the native message opaquely to a distinct dedicated standard
    /// quarantine queue, then deletes the original only after a confirmed copy.
    /// This is not replay: a raw body gets a new broker identity at the target.
    /// A lost send response can duplicate the copy. No identity or tenant
    /// authority is inferred from preserved attributes. Assembled deliveries
    /// cannot be copied as one original native message. A projected delivery
    /// may lack original user attributes and cannot be copied either.
    pub async fn forward_to_quarantine(
        &self,
        delivery: &mut Delivery,
        destination: &Queue,
    ) -> Result<(), Error> {
        self.check_owner(delivery)?;
        if delivery.projected
            || destination == &self.queue
            || destination.name().is_fifo()
            || delivery.receipts.len() != 1
        {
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

struct VisibilityPlan {
    entries: Vec<ChangeMessageVisibilityBatchRequestEntry>,
    attempts: Vec<(usize, Instant)>,
    status: Result<(), Error>,
}

fn visibility_plan(
    receipts: &[Receipt],
    seconds: u32,
    release: bool,
    max_lease_seconds: u32,
    now: Instant,
) -> Result<VisibilityPlan, Error> {
    let ceiling = Duration::from_secs(u64::from(if release {
        MAX_VISIBILITY
    } else {
        max_lease_seconds
    }));
    let mut entries = Vec::with_capacity(receipts.len());
    let mut attempts = Vec::with_capacity(receipts.len());
    let mut status = Ok(());
    if release
        && receipts.iter().any(
            |receipt| matches!(receipt.state, State::Released(previous) if previous != seconds),
        )
    {
        return Err(Error::Rejected);
    }
    for (index, receipt) in receipts.iter().enumerate() {
        if release && matches!(receipt.state, State::Released(_)) {
            continue;
        }
        if receipt.renewal_unconfirmed {
            record_error(&mut status, Err(Error::Uncertain));
            continue;
        }
        if !receipt.valid_at(now) {
            record_error(
                &mut status,
                Err(match receipt.state {
                    State::VisibilityUncertain | State::DeletePending => Error::Uncertain,
                    State::VisibilityRejected => Error::Rejected,
                    _ => Error::LeaseLost,
                }),
            );
            continue;
        }
        // Renewal can be observed at any point before the previous lease expires.
        // Use a duration that would not cross the cap even at that point.
        let latest_start = if release { now } else { receipt.until };
        let remaining = (receipt.since + ceiling)
            .saturating_duration_since(latest_start)
            .as_secs();
        let requested = u64::from(seconds).min(remaining);
        if release && requested != u64::from(seconds) {
            record_error(&mut status, Err(Error::LeaseLost));
            continue;
        }
        let deadline = now + Duration::from_secs(requested);
        // A capped or early heartbeat must never shorten the existing lease.
        if !release && deadline <= receipt.until {
            continue;
        }
        attempts.push((index, deadline));
        entries.push(
            ChangeMessageVisibilityBatchRequestEntry::builder()
                .id(index.to_string())
                .receipt_handle(&receipt.handle)
                .visibility_timeout(requested as i32)
                .build()
                .map_err(|_| Error::Configuration)?,
        );
    }
    Ok(VisibilityPlan {
        entries,
        attempts,
        status,
    })
}

fn apply_visibility(
    receipts: &mut [Receipt],
    attempts: Vec<(usize, Instant)>,
    release: Option<u32>,
    mut result: Result<(), Error>,
    response: Result<ChangeMessageVisibilityBatchOutput, Error>,
) -> Result<(), Error> {
    for (index, deadline) in attempts {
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
            &mut result,
            visibility_outcome(&mut receipts[index], deadline, release, outcome),
        );
    }
    result
}

fn visibility_outcome(
    receipt: &mut Receipt,
    deadline: Instant,
    release: Option<u32>,
    outcome: Result<(), Error>,
) -> Result<(), Error> {
    match outcome {
        Ok(())
            if Instant::now() < receipt.until
                && (release.is_some() || Instant::now() < deadline) =>
        {
            receipt.until = deadline;
            if let Some(seconds) = release {
                receipt.state = State::Released(seconds);
                receipt.permit = None;
            } else {
                receipt.renewal_unconfirmed = false;
            }
            Ok(())
        }
        Ok(()) => Err(Error::Uncertain),
        Err(error) => {
            if error == Error::LeaseLost {
                receipt.state = State::Lost;
                receipt.permit = None;
            } else if release.is_some() {
                receipt.state = match error {
                    Error::Retryable => State::Held,
                    Error::Uncertain => State::VisibilityUncertain,
                    _ => State::VisibilityRejected,
                };
            } else if error != Error::Uncertain {
                receipt.renewal_unconfirmed = false;
            }
            Err(error)
        }
    }
}

fn lease_expiry(receipts: &[Receipt]) -> Result<Instant, Error> {
    let now = Instant::now();
    if receipts.iter().any(|receipt| !receipt.valid_at(now)) {
        return Err(Error::LeaseLost);
    }
    receipts
        .iter()
        .map(|receipt| receipt.until)
        .min()
        .ok_or(Error::LeaseLost)
}

enum Heartbeat {
    Handled(Disposition),
    Renewed(Result<(), Error>),
}

async fn race_renewal(
    handler: impl Future<Output = Disposition>,
    renewal: impl Future<Output = Result<(), Error>>,
    expires: Instant,
) -> Result<Heartbeat, Error> {
    tokio::select! {
        biased;
        _ = tokio::time::sleep_until(expires) => Err(Error::LeaseLost),
        renewal = renewal => Ok(Heartbeat::Renewed(renewal)),
        disposition = handler => Ok(Heartbeat::Handled(disposition)),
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
    use std::future::pending;
    use std::sync::Arc;
    use std::time::Duration;

    use aws_sdk_sqs::operation::change_message_visibility_batch::ChangeMessageVisibilityBatchOutput;
    use aws_sdk_sqs::types::{BatchResultErrorEntry, ChangeMessageVisibilityBatchResultEntry};
    use tokio::sync::Semaphore;
    use tokio::time::Instant;

    use super::{
        Disposition, Error, Heartbeat, Receipt, State, apply_visibility, race_renewal,
        visibility_plan,
    };

    fn receipt(now: Instant) -> Result<Receipt, Error> {
        Ok(Receipt {
            message_id: None,
            group: None,
            handle: "native-receipt".into(),
            count: None,
            sent: None,
            since: now,
            until: now + Duration::from_secs(10),
            state: State::Held,
            renewal_unconfirmed: false,
            permit: Some(
                Arc::new(Semaphore::new(1))
                    .try_acquire_owned()
                    .map_err(|_| Error::Configuration)?,
            ),
        })
    }

    #[test]
    fn a_late_refusal_does_not_resolve_an_uncertain_delete() -> Result<(), Error> {
        let now = Instant::now();
        let mut receipt = receipt(now)?;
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

    #[test]
    fn partial_release_retries_only_held_retryable_receipts() -> Result<(), Error> {
        let now = Instant::now();
        let mut receipts = (0..5)
            .map(|_| receipt(now))
            .collect::<Result<Vec<_>, _>>()?;
        let plan = visibility_plan(&receipts, 0, true, 30, now)?;
        for receipt in &mut receipts {
            receipt.state = State::VisibilityUncertain;
        }
        let failed = [
            ("1", "RequestThrottled", false),
            ("2", "ReceiptHandleIsInvalid", true),
            ("3", "InvalidParameterValue", true),
        ];
        let mut response = ChangeMessageVisibilityBatchOutput::builder().successful(
            ChangeMessageVisibilityBatchResultEntry::builder()
                .id("0")
                .build()
                .map_err(|_| Error::Configuration)?,
        );
        for (id, code, sender_fault) in failed {
            response = response.failed(
                BatchResultErrorEntry::builder()
                    .id(id)
                    .code(code)
                    .sender_fault(sender_fault)
                    .build()
                    .map_err(|_| Error::Configuration)?,
            );
        }
        // No outcome for entry 4: possible release, never reopen it as held.
        let response = response.build().map_err(|_| Error::Configuration)?;
        assert_eq!(
            apply_visibility(
                &mut receipts,
                plan.attempts,
                Some(0),
                plan.status,
                Ok(response)
            ),
            Err(Error::Uncertain)
        );
        let states: Vec<_> = receipts.iter().map(|receipt| receipt.state).collect();
        assert_eq!(
            states,
            [
                State::Released(0),
                State::Held,
                State::Lost,
                State::VisibilityRejected,
                State::VisibilityUncertain
            ]
        );
        let retry = visibility_plan(&receipts, 0, true, 30, now)?;
        assert_eq!(retry.entries.len(), 1);
        assert_eq!(retry.entries[0].id(), "1");
        assert_eq!(retry.status, Err(Error::Uncertain));
        assert!(matches!(
            visibility_plan(&receipts, 1, true, 30, now),
            Err(Error::Rejected)
        ));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn slow_renewal_keeps_polling_the_handler_but_never_past_expiry() {
        let expires = Instant::now() + Duration::from_secs(2);
        let handled = race_renewal(
            async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Disposition::Complete
            },
            pending(),
            expires,
        )
        .await;
        assert!(matches!(
            handled,
            Ok(Heartbeat::Handled(Disposition::Complete))
        ));
        let expired = race_renewal(
            async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                panic!("handler advanced past its confirmed lease")
            },
            pending(),
            expires,
        )
        .await;
        assert!(matches!(expired, Err(Error::LeaseLost)));
    }

    #[test]
    fn capped_renewal_does_not_shorten_live_lease() -> Result<(), Error> {
        let start = Instant::now();
        let receipt = receipt(start)?;
        let plan = visibility_plan(
            std::slice::from_ref(&receipt),
            10,
            false,
            10,
            start + Duration::from_secs(5),
        )?;
        assert!(plan.entries.is_empty());
        assert_eq!(plan.status, Ok(()));
        let plan = visibility_plan(&[receipt], 10, false, 16, start + Duration::from_secs(5))?;
        assert_eq!(plan.entries[0].visibility_timeout(), Some(6));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_queued_late_renewal_fences_retry_after_but_not_delete() -> Result<(), Error> {
        let now = Instant::now();
        let mut receipt = receipt(now)?;
        let expires = receipt.until;
        let result = race_renewal(
            async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Disposition::RetryAfter(0)
            },
            async {
                receipt.renewal_unconfirmed = true;
                tokio::time::sleep(Duration::from_secs(20)).await;
                Ok(())
            },
            expires,
        )
        .await?;
        let Heartbeat::Handled(Disposition::RetryAfter(delay)) = result else {
            panic!("running callback must finish while heartbeat is queued");
        };
        let release = visibility_plan(
            std::slice::from_ref(&receipt),
            delay,
            true,
            30,
            Instant::now(),
        )?;
        assert!(release.entries.is_empty());
        assert_eq!(release.status, Err(Error::Uncertain));
        assert_eq!(receipt.start_delete(now)?, Some(false));
        Ok(())
    }
}
