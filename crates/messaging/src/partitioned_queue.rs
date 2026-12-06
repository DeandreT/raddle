use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use futures_util::future::join_all;
use raddle_host::{Host, HostError, RestartPolicy, ServiceFailure};
use tokio::sync::Mutex;

use crate::{LocalQueue, MessageContext, QueueError, QueueMode, QueueRunner, QueueSettings};

type GroupSelector = dyn Fn(&MessageContext) -> Result<Option<String>, QueueError> + Send + Sync;

/// A buffered local receiver with fixed sequential lanes and an optional
/// independent lane for messages that do not require group ordering.
#[derive(Clone)]
pub struct PartitionedQueue {
    lanes: Arc<[LocalQueue]>,
    exempt: Option<LocalQueue>,
    select_group: Arc<GroupSelector>,
    buffer_limit: usize,
}

/// Single-use host ownership of every lane in a partitioned local receiver.
pub struct PartitionedQueueRunner(Vec<QueueRunner>);

/// Payload-free depths for one partitioned local receiver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PartitionedQueueSnapshot {
    /// Waiting jobs across all lanes, including the exempt lane when configured.
    pub buffered: usize,
    /// Total waiting capacity across all lanes. Each lane caps its own depth.
    pub buffer_limit: usize,
    /// Number of sequential partition lanes, excluding the exempt lane.
    pub lane_count: usize,
    /// Deepest sequential lane. This never includes the exempt lane.
    pub busiest_lane: usize,
    /// Waiting jobs on the exempt lane, or `None` if it is not configured.
    pub exempt_depth: Option<usize>,
}

impl PartitionedQueue {
    /// Creates 1–256 fixed lanes, each with one active job and `lane_capacity`
    /// waiting slots. A selector returns a group key or `None` for an exempt
    /// job. Exempt jobs require a configured buffered exempt lane.
    pub fn new(
        lane_count: usize,
        lane_capacity: usize,
        exempt: Option<QueueSettings>,
        select_group: impl Fn(&MessageContext) -> Result<Option<String>, QueueError>
        + Send
        + Sync
        + 'static,
    ) -> Result<(Self, PartitionedQueueRunner), QueueError> {
        if !(1..=256).contains(&lane_count)
            || exempt.is_some_and(|settings| settings.mode != QueueMode::Buffered)
        {
            return Err(QueueError::Invalid);
        }
        let settings = QueueSettings {
            mode: QueueMode::Buffered,
            capacity: lane_capacity,
            parallelism: 1,
        };
        let mut lanes = Vec::with_capacity(lane_count);
        let mut runners = Vec::with_capacity(lane_count + usize::from(exempt.is_some()));
        for _ in 0..lane_count {
            let (lane, runner) = LocalQueue::new(settings)?;
            lanes.push(lane);
            runners.push(runner);
        }
        let exempt = if let Some(settings) = exempt {
            let (lane, runner) = LocalQueue::new(settings)?;
            runners.push(runner);
            Some(lane)
        } else {
            None
        };
        Ok((
            Self {
                lanes: lanes.into(),
                buffer_limit: lane_count * lane_capacity
                    + exempt
                        .as_ref()
                        .and_then(LocalQueue::buffer_limit)
                        .unwrap_or(0),
                exempt,
                select_group: Arc::new(select_group),
            },
            PartitionedQueueRunner(runners),
        ))
    }

    /// Samples each real waiting buffer once. Lanes can advance independently
    /// while this observational snapshot is collected.
    pub fn snapshot(&self) -> PartitionedQueueSnapshot {
        let mut buffered = 0;
        let mut busiest_lane = 0;
        for lane in self.lanes.iter() {
            let depth = lane.snapshot().buffered;
            buffered += depth;
            busiest_lane = busiest_lane.max(depth);
        }
        let exempt_depth = self.exempt.as_ref().map(|lane| lane.snapshot().buffered);
        PartitionedQueueSnapshot {
            buffered: buffered + exempt_depth.unwrap_or(0),
            buffer_limit: self.buffer_limit,
            lane_count: self.lanes.len(),
            busiest_lane,
            exempt_depth,
        }
    }

    pub(crate) fn lane(&self, context: &MessageContext) -> Result<&LocalQueue, QueueError> {
        let Some(group) = (self.select_group)(context)? else {
            return self.exempt.as_ref().ok_or(QueueError::Invalid);
        };
        let mut hasher = DefaultHasher::new();
        group.hash(&mut hasher);
        let slot = (hasher.finish() % self.lanes.len() as u64) as usize;
        Ok(&self.lanes[slot])
    }
}

impl PartitionedQueueRunner {
    /// Registers the receiver as one host service. Host shutdown closes and
    /// drains all lanes concurrently, within the configured host grace period.
    pub fn attach(self, host: &mut Host, name: &str) -> Result<(), HostError> {
        let owner = Arc::new(Mutex::new(Some(self.0)));
        host.service(name, RestartPolicy::NEVER, move |context| {
            let owner = Arc::clone(&owner);
            async move {
                let runners = owner.lock().await.take().ok_or(ServiceFailure::Permanent)?;
                context.set_ready(true);
                join_all(runners.into_iter().map(|runner| {
                    let mut shutdown = context.shutdown();
                    runner.run_until(
                        async move {
                            let _ = shutdown.wait_for(|stopping| *stopping).await;
                        },
                        || {},
                    )
                }))
                .await;
                context.set_ready(false);
                Ok(())
            }
        })
    }
}
