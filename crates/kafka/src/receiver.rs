use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::client::ClientContext;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::error::KafkaError;
use rdkafka::message::{Message, OwnedMessage};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::failure;
use crate::offsets::{Commit, Ledger, Token};
use crate::{
    ClientSettings, CommitStrategy, ConfigurationWarning, ConsumerSettings, Error, Failure,
    FailureHandoff, Header, Limits, Publication, Publisher, Topic,
};

type Partition = (String, i32);
type PollTask = JoinHandle<Result<Option<OwnedMessage>, Error>>;
type CommitTask = JoinHandle<Vec<Result<(), Error>>>;

#[derive(Clone, Copy)]
enum Operation {
    Store,
    Commit,
}

#[derive(Default)]
struct Ownership {
    generations: Mutex<BTreeMap<Partition, Uuid>>,
    full: AtomicBool,
    failed: AtomicBool,
}

impl Ownership {
    fn ensure_live(&self) -> Result<(), Error> {
        if self.failed.load(Ordering::Acquire) {
            Err(Error::ReceiverFenced)
        } else {
            Ok(())
        }
    }

    fn poll_error(&self, error: KafkaError) -> Result<(), Error> {
        if matches!(
            error,
            KafkaError::NoMessageReceived | KafkaError::PartitionEOF(_)
        ) {
            return Ok(());
        }
        // A native record/batch error can advance the SDK's local fetch position
        // without returning the failed record's partition/offset to this API.
        // Do not commit any successor past that unknown hole. Only explicit
        // receiver recovery may resume; ordinary invalid envelopes retain their
        // own known per-record barrier instead of entering this shared failure.
        self.failed.store(true, Ordering::Release);
        Err(Error::ReceiverFenced)
    }
}

struct Context(Arc<Ownership>);
impl ClientContext for Context {
    fn log(&self, _: RDKafkaLogLevel, _: &str, _: &str) {}
    fn error(&self, _: KafkaError, _: &str) {}
}
impl ConsumerContext for Context {
    fn pre_rebalance(&self, _: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let Ok(mut generations) = self.0.generations.lock() else {
            self.0.failed.store(true, Ordering::Release);
            return;
        };
        match rebalance {
            Rebalance::Revoke(partitions) => {
                // Incremental revocation must preserve every unaffected owner.
                for partition in partitions.elements() {
                    generations.remove(&(partition.topic().to_owned(), partition.partition()));
                }
            }
            Rebalance::Error(_) => {
                generations.clear();
            }
            Rebalance::Assign(_) => {}
        }
    }
    fn post_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let Rebalance::Assign(partitions) = rebalance else {
            return;
        };
        let Ok(mut generations) = self.0.generations.lock() else {
            self.0.failed.store(true, Ordering::Release);
            return;
        };
        for partition in partitions.elements() {
            let key = (partition.topic().to_owned(), partition.partition());
            if generations.len() >= 1024 && !generations.contains_key(&key) {
                self.0.failed.store(true, Ordering::Release);
                return;
            }
            generations.entry(key).or_insert_with(Uuid::new_v4);
        }
        drop(generations);
        if self.0.full.load(Ordering::Acquire)
            && (consumer.pause(partitions).is_err()
                || partitions
                    .elements()
                    .iter()
                    .any(|entry| entry.error().is_err()))
        {
            self.0.failed.store(true, Ordering::Release);
        }
    }
}

struct PartitionState {
    generation: Uuid,
    ledger: Ledger<()>,
    completions: usize,
}
struct PendingCommit {
    entries: Vec<(Partition, Uuid, Commit)>,
    operation: Operation,
    task: CommitTask,
}

/// One bounded native record, tied to its original receiver and assignment.
/// Headers remain untrusted input. Dropping it does not acknowledge custody;
/// its unfinished partition prefix remains a barrier until assignment recovery.
pub struct Received {
    #[cfg(feature = "listener")]
    receiver_lifetime: std::sync::Weak<()>,
    #[cfg(feature = "listener")]
    assignment: std::sync::Weak<BaseConsumer<Context>>,
    owner: Uuid,
    generation: Uuid,
    token: Token,
    partition: Partition,
    message: OwnedMessage,
    validity: Result<(), Error>,
    failure_copy: Option<(String, Publication)>,
}
impl Received {
    #[cfg(feature = "listener")]
    pub(crate) fn check_assignment(&self) -> Result<(), Error> {
        // A cancelled poll or timed-out commit may still own the native client.
        // Only Receiver owns the marker; dispatch checks never extend its life.
        if self.receiver_lifetime.strong_count() == 0 {
            return Err(Error::Stale);
        }
        let consumer = self.assignment.upgrade().ok_or(Error::Stale)?;
        let ownership = &consumer.context().0;
        ownership.ensure_live()?;
        if consumer.assignment_lost()
            || ownership
                .generations
                .lock()
                .map_err(|_| Error::Native)?
                .get(&self.partition)
                != Some(&self.generation)
        {
            return Err(Error::Stale);
        }
        Ok(())
    }

    /// Exact backend message, including binary keys, headers and null tombstones.
    pub fn message(&self) -> &OwnedMessage {
        &self.message
    }
    /// Applies configured application byte/header bounds. Invalid records still
    /// own an offset barrier: quarantine durably before explicitly completing
    /// them. A refusal is never an implicit discard or positive acknowledgement.
    pub fn validate(&self) -> Result<(), Error> {
        self.validity
    }
}

/// Observed settlement, not an assertion of exactly-once business execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Settlement {
    /// Custody completed, but an earlier record or the flush policy defers commit.
    Deferred,
    /// A safe next-read position was stored locally, not broker-confirmed.
    /// Auto-commit may subsequently persist it; call flush for confirmation.
    Stored,
    /// The broker confirmed a safe prefix covering this original record.
    Committed,
}

/// Caller-polled native receiving with bounded retained records. Poll regularly
/// while processing to service membership callbacks; native heartbeats do not
/// remove Kafka's max-poll requirement. This is not a host-owned handler runner.
pub struct Receiver {
    #[cfg(feature = "listener")]
    lifetime: Arc<()>,
    consumer: Arc<BaseConsumer<Context>>,
    ownership: Arc<Ownership>,
    owner: Uuid,
    limits: Limits,
    partitions: BTreeMap<Partition, PartitionState>,
    poll: Option<PollTask>,
    commit: Option<PendingCommit>,
    incidental: Option<Received>,
    strategy: CommitStrategy,
    live_tail: bool,
    #[cfg(all(feature = "listener", feature = "raw-json"))]
    group: String,
    last_flush: Instant,
    warnings: Vec<ConfigurationWarning>,
    failure_publisher: Option<Publisher>,
}

impl Receiver {
    /// Connects to configured subscriptions without provisioning topics. This
    /// All strategies disable automatic storage of fetched records. Only safe
    /// custody prefixes can enter the native local store or broker commit.
    pub async fn connect(
        settings: ClientSettings,
        subscription: ConsumerSettings,
    ) -> Result<Self, Error> {
        let resolved = subscription.resolve(&settings)?;
        tokio::task::spawn_blocking(move || {
            let ownership = Arc::new(Ownership::default());
            let consumer: BaseConsumer<Context> = resolved
                .native
                .create_with_context(Context(Arc::clone(&ownership)))
                .map_err(|_| Error::Configuration)?;
            let topics: Vec<_> = subscription
                .topics
                .iter()
                .map(|topic| topic.as_str())
                .collect();
            consumer
                .subscribe(&topics)
                .map_err(|_| Error::Configuration)?;
            Ok(Self {
                consumer: Arc::new(consumer),
                #[cfg(feature = "listener")]
                lifetime: Arc::new(()),
                ownership,
                owner: Uuid::new_v4(),
                limits: settings.limits,
                partitions: BTreeMap::new(),
                poll: None,
                commit: None,
                incidental: None,
                strategy: subscription.strategy,
                live_tail: subscription.tail_service.is_some(),
                #[cfg(all(feature = "listener", feature = "raw-json"))]
                group: subscription.group,
                last_flush: Instant::now(),
                warnings: resolved.warnings,
                failure_publisher: None,
            })
        })
        .await
        .map_err(|_| Error::Native)?
    }

    /// Opts this listener into confirmed failure copies on the same configured
    /// Kafka cluster, using pre-existing topic aliases. A failure route must not
    /// point back at any source topic of this subscription.
    pub async fn connect_with_failure_routes(
        settings: ClientSettings,
        subscription: ConsumerSettings,
        routes: BTreeMap<String, Topic>,
    ) -> Result<Self, Error> {
        if routes
            .values()
            .any(|topic| subscription.topics.contains(topic))
        {
            return Err(Error::Configuration);
        }
        let publication_settings = ClientSettings {
            native: settings.native.clone(),
            limits: settings.limits,
        };
        let mut receiver = Self::connect(settings, subscription).await?;
        match Publisher::connect(publication_settings, routes).await {
            Ok(publisher) => {
                receiver.failure_publisher = Some(publisher);
                Ok(receiver)
            }
            Err(error) => {
                let _ = receiver.shutdown().await;
                Err(error)
            }
        }
    }

    /// Number of observed records retained behind the safe commit watermark.
    pub fn pending(&self) -> usize {
        self.partitions
            .values()
            .map(|state| state.ledger.len())
            .sum()
    }

    /// KIP-848 normalization warnings for application diagnostics. Each removed
    /// explicit classic setting appears once; values/credentials are not exposed.
    pub fn configuration_warnings(&self) -> &[ConfigurationWarning] {
        &self.warnings
    }

    fn synchronize(&mut self) -> Result<(), Error> {
        self.ownership.ensure_live()?;
        let generations = self
            .ownership
            .generations
            .lock()
            .map_err(|_| Error::Native)?;
        self.partitions.retain(|key, state| {
            if generations.get(key) == Some(&state.generation) {
                true
            } else {
                drop(state.ledger.fence());
                false
            }
        });
        if self
            .incidental
            .as_ref()
            .is_some_and(|record| generations.get(&record.partition) != Some(&record.generation))
        {
            self.incidental = None;
        }
        Ok(())
    }

    fn observe(&mut self, message: OwnedMessage) -> Result<Received, Error> {
        self.synchronize()?;
        let validity = crate::record::validate_received(&message, self.limits);
        let partition = (message.topic().to_owned(), message.partition());
        let generation = *self
            .ownership
            .generations
            .lock()
            .map_err(|_| Error::Native)?
            .get(&partition)
            .ok_or(Error::Stale)?;
        let state = match self.partitions.entry(partition.clone()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(PartitionState {
                generation,
                ledger: Ledger::new(self.limits.max_pending + 1)
                    .map_err(|_| Error::Configuration)?,
                completions: 0,
            }),
        };
        let token = state
            .ledger
            .observe(message.offset(), ())
            .map_err(|_| Error::Native)?;
        Ok(Received {
            #[cfg(feature = "listener")]
            assignment: Arc::downgrade(&self.consumer),
            #[cfg(feature = "listener")]
            receiver_lifetime: Arc::downgrade(&self.lifetime),
            owner: self.owner,
            generation,
            token,
            partition,
            message,
            validity,
            failure_copy: None,
        })
    }

    async fn harvest_poll(&mut self) -> Result<(), Error> {
        if let Some(task) = &mut self.poll {
            // Keep the handle inside self while awaiting. Canceling receive does
            // not discard a fetched record or let another native poll overtake it.
            let result = task.await;
            self.poll = None;
            let result = result.map_err(|_| {
                self.ownership.failed.store(true, Ordering::Release);
                Error::Native
            })?;
            self.synchronize()?;
            if let Some(message) = result? {
                if self.incidental.is_some() {
                    return Err(Error::Capacity);
                }
                self.incidental = Some(self.observe(message)?);
            }
        }
        Ok(())
    }

    /// Polls for at most one short native interval. None is not end-of-stream.
    /// A single extra incidental slot handles returns around pause/rebalance.
    /// At full capacity, complete existing custody before calling again.
    /// Due offset retries follow native polling instead of gating it. A record
    /// fetched before an offset failure is kept for the next call; retry
    /// receiving, not already completed business work.
    pub async fn receive(&mut self) -> Result<Option<Received>, Error> {
        let settlement_failure = match self.finish_commit().await {
            Ok(()) => None,
            Err(error @ (Error::Uncertain | Error::Stale)) => Some(error),
            Err(error) => return Err(error),
        };
        self.harvest_poll().await?;
        self.synchronize()?;
        if self.incidental.is_some() {
            if let Some(error) = settlement_failure {
                return Err(error);
            }
            if self.pending() > self.limits.max_pending {
                return Err(Error::Capacity);
            }
            return Ok(self.incidental.take());
        }
        let full = self.pending() >= self.limits.max_pending;
        self.ownership.full.store(full, Ordering::Release);
        let consumer = Arc::clone(&self.consumer);
        let ownership = Arc::clone(&self.ownership);
        self.poll = Some(tokio::task::spawn_blocking(move || {
            // A failed commit can mark the assignment lost and queue a revoke.
            // Only polling dispatches that revoke and permits rejoin. Do not
            // gate it on another commit or on APIs for the lost assignment.
            if !consumer.assignment_lost() {
                let assignment = consumer.assignment().map_err(|_| Error::Native)?;
                if !assignment.elements().is_empty() {
                    let result = if full {
                        consumer.pause(&assignment)
                    } else {
                        consumer.resume(&assignment)
                    };
                    result.map_err(|_| Error::Native)?;
                    if assignment
                        .elements()
                        .iter()
                        .any(|entry| entry.error().is_err())
                    {
                        return Err(Error::Native);
                    }
                }
            }
            match consumer.poll(Duration::from_millis(50)) {
                None => Ok(None),
                Some(Ok(message)) => Ok(Some(message.detach())),
                Some(Err(error)) => {
                    ownership.poll_error(error)?;
                    Ok(None)
                }
            }
        }));
        self.harvest_poll().await?;
        if let Some(error) = settlement_failure {
            return Err(error);
        }
        // Preserve one serialized poll before every due retry. Otherwise a
        // retained failed prefix can starve rebalancing and other partitions.
        self.flush_if_due().await?;
        if full {
            return Err(Error::Capacity);
        }
        Ok(self.incidental.take())
    }

    /// Copies a held original with local failure diagnostics and marks it
    /// complete only after a positive broker delivery report. Key, body, and
    /// all original native headers are preserved. Added headers are diagnostics,
    /// never identity, topic-selection or tenant authority.
    ///
    /// On an error before confirmation the original stays pending. After an
    /// uncertain send a retry can duplicate the copy. Once a copy is confirmed,
    /// reusing this delivery with the same alias retries only settlement.
    pub async fn handoff_failure(
        &mut self,
        record: &mut Received,
        destination: &str,
        cause: Failure<'_>,
    ) -> Result<FailureHandoff, Error> {
        self.handoff_with(record, destination, |record| {
            cause.headers(record.message())
        })
        .await
    }

    pub(crate) async fn handoff_with(
        &mut self,
        record: &mut Received,
        destination: &str,
        headers: impl FnOnce(&Received) -> Result<Vec<Header>, Error>,
    ) -> Result<FailureHandoff, Error> {
        if record.owner != self.owner {
            return Err(Error::Stale);
        }
        let publication = if let Some((target, publication)) = &record.failure_copy {
            if target != destination {
                return Err(Error::Configuration);
            }
            *publication
        } else {
            self.harvest_poll().await?;
            self.finish_commit().await?;
            self.synchronize()?;
            if !self
                .owned_partition(record)?
                .ledger
                .is_pending(record.token)
            {
                return Err(Error::Stale);
            }
            record.validate()?;
            let publisher = self
                .failure_publisher
                .as_ref()
                .ok_or(Error::Configuration)?;
            let headers = headers(record)?;
            let copy = publisher
                .publish_record(destination, failure::record(record.message(), &headers))
                .await?;
            record.failure_copy = Some((destination.to_owned(), copy));
            copy
        };
        Ok(FailureHandoff {
            publication,
            settlement: self.complete(record).await,
        })
    }

    pub(crate) fn is_current(&self, record: &Received) -> bool {
        self.owned_partition(record).is_ok()
    }

    fn owned_partition(&self, record: &Received) -> Result<&PartitionState, Error> {
        if record.owner != self.owner || self.consumer.assignment_lost() {
            return Err(Error::Stale);
        }
        self.partitions
            .get(&record.partition)
            .filter(|state| state.generation == record.generation)
            .ok_or(Error::Stale)
    }

    /// Call only after application processing or durable inbox commit. Marks one
    /// observed record, then applies the configured store/commit policy, never a
    /// later offset past unfinished work. Repeating it does not rerun business work.
    /// An elapsed request deadline reports uncertainty and retains the in-flight
    /// commit; it does not establish that the broker refused or did not see it.
    pub async fn complete(&mut self, record: &Received) -> Result<Settlement, Error> {
        self.harvest_poll().await?;
        self.finish_commit().await?;
        self.synchronize()?;
        self.owned_partition(record)?;
        let state = self
            .partitions
            .get_mut(&record.partition)
            .ok_or(Error::Stale)?;
        let new = state
            .ledger
            .complete(record.token)
            .map_err(|_| Error::Stale)?;
        if new && !matches!(self.strategy, CommitStrategy::StoreThenAutoFlush(_)) {
            state.completions = state.completions.saturating_add(1);
        }
        match self.strategy {
            CommitStrategy::StoreThenAutoFlush(_) => self.settle(Operation::Store).await?,
            _ => self.flush_if_due().await?,
        }
        let state = self.partitions.get(&record.partition).ok_or(Error::Stale)?;
        if state.generation != record.generation {
            return Err(Error::Stale);
        }
        Ok(
            if state
                .ledger
                .confirmed_offset()
                .is_some_and(|offset| offset > record.message.offset())
            {
                Settlement::Committed
            } else if state
                .ledger
                .stored_offset()
                .is_some_and(|offset| offset > record.message.offset())
            {
                Settlement::Stored
            } else {
                Settlement::Deferred
            },
        )
    }

    /// Retries uncertain offset commits without resubmitting successful handlers.
    /// Explicitly confirms all safe positions, including locally stored ones,
    /// regardless of the configured count/interval. Never commits fetched state.
    pub async fn flush(&mut self) -> Result<(), Error> {
        self.settle(Operation::Commit).await
    }

    async fn flush_if_due(&mut self) -> Result<(), Error> {
        let completed = self
            .partitions
            .values()
            .map(|state| state.completions)
            .fold(0usize, usize::saturating_add);
        if commit_due(
            self.strategy,
            completed,
            self.pending() >= self.limits.max_pending,
            self.last_flush.elapsed(),
        ) {
            self.settle(Operation::Commit).await?;
        }
        Ok(())
    }

    async fn settle(&mut self, operation: Operation) -> Result<(), Error> {
        self.harvest_poll().await?;
        self.finish_commit().await?;
        self.synchronize()?;
        let mut entries = Vec::new();
        for (partition, state) in &mut self.partitions {
            let commit = match operation {
                Operation::Store => state.ledger.begin_store(),
                Operation::Commit => state.ledger.begin_commit(),
            };
            if let Some(commit) = commit {
                entries.push((partition.clone(), state.generation, commit));
            }
        }
        if entries.is_empty() {
            return Ok(());
        }
        let consumer = Arc::clone(&self.consumer);
        let ownership = Arc::clone(&self.ownership);
        // The blocking worker owns only an immutable operation snapshot. The
        // original attempts and their handle stay in self across cancellation.
        let auto_store = matches!(self.strategy, CommitStrategy::StoreThenAutoFlush(_));
        let requests = entries
            .iter()
            .map(|(partition, generation, commit)| {
                (partition.clone(), *generation, commit.next_offset())
            })
            .collect::<Vec<_>>();
        self.commit = Some(PendingCommit {
            entries,
            operation,
            task: tokio::task::spawn_blocking(move || {
                requests
                    .into_iter()
                    .map(|(partition, generation, offset)| {
                        ownership.ensure_live()?;
                        if consumer.assignment_lost()
                            || ownership
                                .generations
                                .lock()
                                .map_err(|_| Error::Native)?
                                .get(&partition)
                                != Some(&generation)
                        {
                            return Err(Error::Stale);
                        }
                        let mut offsets = TopicPartitionList::new();
                        offsets
                            .add_partition_offset(&partition.0, partition.1, Offset::Offset(offset))
                            .map_err(|_| Error::Native)?;
                        // One partition per Sync request: the safe wrapper does not
                        // expose a multi-partition broker result on the input TPL.
                        // Partial successes must not acknowledge failing partitions.
                        if auto_store && matches!(operation, Operation::Commit) {
                            // Keep the auto-committer's local position at least as
                            // recent as this explicit safe-prefix commit.
                            consumer
                                .store_offsets(&offsets)
                                .map_err(|_| Error::Uncertain)?;
                            if offsets
                                .elements()
                                .iter()
                                .any(|entry| entry.error().is_err())
                            {
                                return Err(Error::Uncertain);
                            }
                        }
                        match operation {
                            Operation::Store => consumer.store_offsets(&offsets),
                            Operation::Commit => consumer.commit(&offsets, CommitMode::Sync),
                        }
                        .map_err(|_| Error::Uncertain)?;
                        if offsets
                            .elements()
                            .iter()
                            .any(|entry| entry.error().is_err())
                        {
                            return Err(Error::Uncertain);
                        }
                        Ok(())
                    })
                    .collect()
            }),
        });
        self.finish_commit().await
    }

    async fn finish_commit(&mut self) -> Result<(), Error> {
        let Some(pending) = &mut self.commit else {
            return Ok(());
        };
        // librdkafka can wait for a disconnected group coordinator beyond its
        // socket timeout. Keep the same operation and await it again later.
        let outcome = tokio::time::timeout(self.limits.deadline, &mut pending.task)
            .await
            .map_err(|_| Error::Uncertain)?;
        let Some(pending) = self.commit.take() else {
            return Err(Error::Native);
        };
        let outcomes = outcome.map_err(|_| {
            self.ownership.failed.store(true, Ordering::Release);
            Error::Native
        })?;
        self.synchronize()?;
        if outcomes.len() != pending.entries.len() {
            self.ownership.failed.store(true, Ordering::Release);
            return Err(Error::ReceiverFenced);
        }
        let mut failure = None;
        let mut confirmed = false;
        for ((partition, generation, commit), outcome) in pending.entries.into_iter().zip(outcomes)
        {
            if let Some(state) = self.partitions.get_mut(&partition)
                && state.generation == generation
            {
                match pending.operation {
                    Operation::Store => state.ledger.finish_store(commit, outcome.is_ok()),
                    Operation::Commit => state.ledger.finish_commit(commit, outcome.is_ok()),
                }
                .map_err(|_| Error::Native)?;
                confirmed |= outcome.is_ok();
                if let Err(error) = outcome {
                    failure.get_or_insert(error);
                }
            } else {
                failure.get_or_insert(Error::Stale);
            }
        }
        if confirmed && matches!(pending.operation, Operation::Commit) {
            self.last_flush = Instant::now();
            if failure.is_none() {
                // The count measures new custody completions since a successful
                // flush, not completed records still held behind another record.
                // Uncertain attempts keep the count eligible for offset-only retry.
                for state in self.partitions.values_mut() {
                    state.completions = 0;
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// Joins outstanding native work and leaves unfinished records uncommitted.
    /// A live-tail receiver only stores safe custody locally on shutdown.
    /// Any commit from native close belongs to Kafka auto-commit.
    /// Native close/Drop is performed off the async worker. Destruction itself
    /// is not hard-deadline-cancellable. Await this method fully: cancellation
    /// during its preliminary flush can drop self on the caller's thread;
    /// cancellation after the close worker starts does not stop that worker.
    pub async fn shutdown(mut self) -> Result<(), Error> {
        let settlement = if self.live_tail {
            self.settle(Operation::Store).await
        } else {
            self.flush().await
        };
        let publication = match self.failure_publisher.take() {
            Some(publisher) => publisher.shutdown().await,
            None => Ok(()),
        };
        tokio::task::spawn_blocking(move || {
            let close = self.consumer.close_queue().map_err(|_| Error::Native);
            let deadline = Instant::now() + self.limits.deadline;
            while close.is_ok() && !self.consumer.closed() && Instant::now() < deadline {
                let _ = self.consumer.poll(Duration::from_millis(50));
            }
            let closed = self.consumer.closed();
            drop(self);
            close?;
            if !closed {
                return Err(Error::Uncertain);
            }
            settlement.and(publication)
        })
        .await
        .map_err(|_| Error::Native)?
    }
}

fn commit_due(strategy: CommitStrategy, completed: usize, full: bool, elapsed: Duration) -> bool {
    match strategy {
        CommitStrategy::PerMessage => completed > 0,
        CommitStrategy::BatchCount(count) => {
            completed >= usize::from(count) || (full && completed > 0)
        }
        CommitStrategy::Interval(interval) => elapsed >= interval,
        CommitStrategy::StoreThenAutoFlush(_) => false,
    }
}

#[cfg(all(feature = "listener", feature = "raw-json"))]
#[path = "durable_json.rs"]
pub(crate) mod durable_json;

#[cfg(test)]
#[path = "receiver_contracts.rs"]
mod contracts;

#[cfg(test)]
mod tests {
    use super::Ownership;
    use crate::Error;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};

    #[test]
    fn opaque_native_record_errors_latch_settlement_fence() {
        for error in [
            KafkaError::MessageConsumption(RDKafkaErrorCode::BadMessage),
            KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::BadMessage),
            KafkaError::Global(RDKafkaErrorCode::Unknown),
        ] {
            let owner = Ownership::default();
            assert_eq!(owner.ensure_live(), Ok(()));
            assert_eq!(owner.poll_error(error), Err(Error::ReceiverFenced));
            assert_eq!(owner.ensure_live(), Err(Error::ReceiverFenced));
            assert_eq!(owner.poll_error(KafkaError::PartitionEOF(0)), Ok(()));
            assert_eq!(owner.ensure_live(), Err(Error::ReceiverFenced));
        }
    }

    #[test]
    fn empty_polls_and_partition_end_do_not_fence_receiving() {
        let owner = Ownership::default();
        assert_eq!(owner.poll_error(KafkaError::NoMessageReceived), Ok(()));
        assert_eq!(owner.poll_error(KafkaError::PartitionEOF(0)), Ok(()));
        assert_eq!(owner.ensure_live(), Ok(()));
    }
}
