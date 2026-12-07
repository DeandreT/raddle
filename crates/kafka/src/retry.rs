use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rdkafka::message::{Headers, Message};
use serde::{Deserialize, Serialize};

use crate::failure::Origin;
use crate::{
    ClientSettings, ConsumerSettings, Error, Failure, FailureHandoff, Header, Received, Receiver,
    Settlement, Topic,
};

const RETRY: &str = "retry-next";
const DEAD: &str = "retry-dead";
const STATE: &str = "raddle-retry-state";
const DIAGNOSTICS: usize = 8;
const MAX_TIERS: usize = 8;

/// The connection binding selected by the application. Retry tiers are only
/// supported on the default cluster; ordinary tenant DLQs use failure routes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetryPlacement {
    /// Application's default cluster.
    DefaultCluster,
    /// A separately configured tenant cluster; retry setup is refused.
    TenantCluster,
}

/// Opt-in, fixed consumer-enforced retry delays for one default-cluster topic.
/// Topic creation remains explicit. Each plan matches a local exception type.
pub struct RetryPlan {
    source: Topic,
    tiers: Vec<(Topic, Duration)>,
    dead: Topic,
    exception_type: String,
}

impl RetryPlan {
    /// Derives one `{source}.retry.{delay}` topic per unique, whole-second
    /// delay. One source invocation plus these tiers is the full attempt budget.
    pub fn new(
        source: Topic,
        delays: &[Duration],
        dead: Topic,
        exception_type: &str,
    ) -> Result<Self, Error> {
        if !(1..=MAX_TIERS).contains(&delays.len())
            || source == dead
            || exception_type.is_empty()
            || exception_type.len() > 1024
        {
            return Err(Error::Configuration);
        }
        let mut topics = BTreeSet::new();
        let mut tiers = Vec::with_capacity(delays.len());
        for &delay in delays {
            if delay.is_zero() || delay.subsec_nanos() != 0 || delay.as_secs() > 604_800 {
                return Err(Error::Configuration);
            }
            let topic = Topic::try_new(format!("{}.retry.{}", source.as_str(), compact(delay)))?;
            if topic == dead || !topics.insert(topic.clone()) {
                return Err(Error::Configuration);
            }
            tiers.push((topic, delay));
        }
        Ok(Self {
            source,
            tiers,
            dead,
            exception_type: exception_type.into(),
        })
    }

    /// Configured retry topics in processing order; use `Admin` to provision them.
    pub fn retry_topics(&self) -> impl Iterator<Item = &Topic> {
        self.tiers.iter().map(|(topic, _)| topic)
    }

    /// Attaches the source or one tier by its exact configured subscription.
    /// Poll every listener independently. Keep tier-topic write permission
    /// exclusive to the application's trusted publishers.
    pub async fn connect(
        self: &Arc<Self>,
        settings: ClientSettings,
        subscription: ConsumerSettings,
        placement: RetryPlacement,
    ) -> Result<RetryListener, Error> {
        let [topic] = subscription.topics.as_slice() else {
            return Err(Error::Configuration);
        };
        if placement != RetryPlacement::DefaultCluster {
            return Err(Error::Configuration);
        }
        let stage = if topic == &self.source {
            0
        } else {
            self.tiers
                .iter()
                .position(|(tier, _)| tier == topic)
                .ok_or(Error::Configuration)?
                + 1
        };
        let (alias, next) = self.route(stage);
        let receiver = Receiver::connect_with_failure_routes(
            settings,
            subscription,
            BTreeMap::from([(alias.into(), next.clone())]),
        )
        .await?;
        Ok(RetryListener {
            plan: Arc::clone(self),
            receiver,
            stage,
            waiting: VecDeque::new(),
        })
    }

    fn route(&self, stage: usize) -> (&'static str, &Topic) {
        self.tiers
            .get(stage)
            .map_or((DEAD, &self.dead), |(topic, _)| (RETRY, topic))
    }
}

fn compact(delay: Duration) -> String {
    let seconds = delay.as_secs();
    for (divisor, suffix) in [(3600, "h"), (60, "m")] {
        if seconds.is_multiple_of(divisor) {
            return format!("{}{suffix}", seconds / divisor);
        }
    }
    format!("{seconds}s")
}

#[derive(Deserialize, Serialize)]
struct RetryState {
    origin: Origin,
    stage: usize,
    first_failure_ms: i64,
    due_ms: i64,
}

impl RetryState {
    fn read(record: &Received, stage: usize, source: &Topic) -> Result<Self, Error> {
        record.validate()?;
        let headers = record.message().headers().ok_or(Error::Rejected)?;
        let footer = headers.iter().last().ok_or(Error::Rejected)?;
        if footer.key != STATE {
            return Err(Error::Rejected);
        }
        let bytes = footer.value.ok_or(Error::Rejected)?;
        if bytes.len() > 1024 {
            return Err(Error::Rejected);
        }
        let state: Self = serde_json::from_slice(bytes).map_err(|_| Error::Rejected)?;
        if state.stage != stage
            || state.origin.topic != source.as_str()
            || state.origin.partition < 0
            || state.origin.offset < 0
            || state.due_ms < state.first_failure_ms
            || headers.count().checked_sub(DIAGNOSTICS + 1) != Some(state.origin.header_count)
        {
            return Err(Error::Rejected);
        }
        Ok(state)
    }
}

/// A caller-polled source or fixed-delay retry tier. Each listener retains only
/// its configured admission window, and still polls Kafka group callbacks
/// while waiting for individual records to become eligible.
pub struct RetryListener {
    plan: Arc<RetryPlan>,
    receiver: Receiver,
    stage: usize,
    waiting: VecDeque<(i64, Received)>,
}

impl RetryListener {
    /// Number of admitted broker records still waiting for their retry floor.
    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }

    /// Returns an eligible record, if one is available. A malformed retry
    /// record is refused and stays uncommitted; stop and correct the input.
    pub async fn receive(&mut self) -> Result<Option<Received>, Error> {
        if self.stage == 0 {
            return self.receiver.receive().await;
        }
        let (received, full) = match self.receiver.receive().await {
            Ok(record) => (record, false),
            Err(Error::Capacity) => (None, true),
            Err(error) => return Err(error),
        };
        self.waiting
            .retain(|(_, record)| self.receiver.is_current(record));
        if full && self.waiting.is_empty() {
            return Err(Error::Capacity);
        }
        if let Some(record) = received {
            let state = RetryState::read(&record, self.stage, &self.plan.source)?;
            self.waiting.push_back((state.due_ms, record));
        }
        let now = Utc::now().timestamp_millis();
        Ok(self
            .waiting
            .iter()
            .position(|(due, _)| *due <= now)
            .and_then(|index| self.waiting.remove(index))
            .map(|(_, record)| record))
    }

    /// Settles success under the same safe offset discipline as `Receiver`.
    pub async fn complete(&mut self, record: &Received) -> Result<Settlement, Error> {
        self.receiver.complete(record).await
    }

    /// Selects the next retry topic or terminal DLQ for a matching local failure.
    /// `None` leaves the original with the application's normal failure policy.
    /// A confirmed copy alone permits original offset completion.
    pub async fn handoff(
        &mut self,
        record: &mut Received,
        cause: Failure<'_>,
    ) -> Result<Option<FailureHandoff>, Error> {
        if cause.exception_type != self.plan.exception_type {
            return Ok(None);
        }
        let stage = self.stage;
        let (alias, _) = self.plan.route(stage);
        let plan = &self.plan;
        let result = self
            .receiver
            .handoff_with(record, alias, |record| {
                let failed_ms = cause.failed_at.timestamp_millis();
                let mut state = if stage == 0 {
                    RetryState {
                        origin: Origin::from_message(record.message()),
                        stage: 0,
                        first_failure_ms: failed_ms,
                        due_ms: failed_ms,
                    }
                } else {
                    RetryState::read(record, stage, &plan.source)?
                };
                let delay_ms = plan
                    .tiers
                    .get(stage)
                    .map_or(0, |(_, delay)| delay.as_secs() as i64 * 1000);
                state.stage = stage + 1;
                state.due_ms = failed_ms
                    .max(state.due_ms)
                    .checked_add(delay_ms)
                    .ok_or(Error::Rejected)?;
                let mut headers = Failure {
                    attempts: (stage + 1) as u32,
                    ..cause
                }
                .headers_for(record.message(), &state.origin)?;
                headers.push(Header::try_new(
                    STATE,
                    Some(serde_json::to_vec(&state).map_err(|_| Error::Rejected)?),
                )?);
                Ok(headers)
            })
            .await?;
        Ok(Some(result))
    }

    /// Joins native receiving and publishing. Any not-yet-due records remain
    /// owned by Kafka, and reopening rebuilds eligibility from the record.
    pub async fn shutdown(self) -> Result<(), Error> {
        self.receiver.shutdown().await
    }
}
