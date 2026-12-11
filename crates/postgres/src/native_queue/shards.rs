use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::grouping::GroupId;
use raddle::sequencing::SlotSet;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use sha2::{Digest, Sha256};
use sqlx::Postgres;
use sqlx::{Connection, PgPool, pool::PoolConnection};

use super::Queue;
use crate::cluster::{
    AgentSpec, Cluster, ClusterError, Lease, SHARD_TRANSACTION_START, exclusive_inbox_agent,
};
use crate::worker::Assignment;
use crate::{Delivery, DeliveryKind, Error, ExclusiveInbox, Scope, Worker};

/// Fixed native PostgreSQL queue slots. Slot zero is `<base>1`.
///
/// All publishers and receivers must use the same schema, names and slot count.
/// Drain the old topology before changing the count. Give every physical slot
/// one application store, configured tenant and cluster namespace.
#[derive(Clone)]
pub struct QueueShards {
    slots: Arc<SlotSet>,
    shards: Arc<[QueueShard]>,
}

/// One physical queue in a fixed topology.
#[derive(Clone, Debug)]
pub struct QueueShard {
    queue: Queue,
    agent: String,
    source: String,
}

/// Confirmed publish-only transport with an application-owned grouping rule.
pub struct ShardPublisher<F> {
    shards: QueueShards,
    pool: PgPool,
    tenant: String,
    group: F,
}

/// A provider session that owns one slot under a supplied cluster assignment.
///
/// Activation, renewal, placement and transfer of that assignment belong to
/// the caller. Dropping an unjoined poll does not prove that it committed.
pub struct AssignedShard {
    shard: QueueShard,
    inbox: ExclusiveInbox,
    tenant: String,
    cluster: Cluster,
    lease: Lease,
    connection: PoolConnection<Postgres>,
}

/// Observation from a bounded slot poll.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShardPoll {
    /// Transport rows settled by the committed intake transaction.
    pub admitted: usize,
    /// Dormant work processed or terminalized by the ordinary inbox worker.
    pub processed: bool,
}

impl QueueShards {
    /// Builds 1–256 numbered queues with stable ties and no listener side effects.
    pub fn new(schema: &str, base: &str, count: usize) -> Result<Self, Error> {
        let slots = SlotSet::new(base, count).map_err(Error::Invalid)?;
        let shards = (1..=count)
            .map(|number| {
                let name = format!("{base}{number}");
                let queue = Queue::new(schema, &name)?.deterministic();
                let agent = exclusive_inbox_agent(&name)?;
                let source = format!(
                    "postgres.native-shard.{:x}",
                    Sha256::digest(format!("{schema}\0{name}"))
                );
                Ok(QueueShard {
                    queue,
                    agent,
                    source,
                })
            })
            .collect::<Result<Arc<[_]>, Error>>()?;
        Ok(Self { slots, shards })
    }

    /// Slot bindings in zero-based index order.
    pub fn shards(&self) -> &[QueueShard] {
        &self.shards
    }

    /// Native stable slot selection. Ungrouped work distributes by envelope ID.
    pub fn slot_for(&self, tenant: &str, group: Option<&GroupId>, envelope: &Envelope) -> usize {
        self.slots.slot(tenant, group, envelope.id())
    }

    /// Provisions the shared native ready/scheduled tables for every named slot.
    pub async fn provision(&self, pool: &PgPool) -> Result<(), Error> {
        self.shards[0].queue.provision(pool).await
    }

    /// Returns a send-only binding. Register it under the base alias and pass
    /// the configured tenant to the ordinary scoped transport entry point.
    /// The rule may resolve a group from the typed payload; it does not change
    /// the persisted envelope or use headers to establish tenant authority.
    pub fn publisher<F>(
        &self,
        pool: PgPool,
        tenant: &str,
        group: F,
    ) -> Result<ShardPublisher<F>, Error>
    where
        F: Fn(&Envelope) -> Option<GroupId> + Send + Sync,
    {
        if tenant.is_empty() || tenant.len() > 128 || tenant.contains('\0') {
            return Err(Error::Invalid("invalid native shard tenant"));
        }
        Ok(ShardPublisher {
            shards: self.clone(),
            pool,
            tenant: tenant.into(),
            group,
        })
    }
}

impl<F> Transport for ShardPublisher<F>
where
    F: Fn(&Envelope) -> Option<GroupId> + Send + Sync,
{
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        if destination != self.shards.slots.domain() || tenant != Some(self.tenant.as_str()) {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    fn preflight_dispatch(
        &self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        if destination != self.shards.slots.domain()
            || envelope.require_legacy_dispatch().is_err()
            || envelope.require_plaintext().is_err()
        {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.preflight_publish(destination, tenant)?;
        self.preflight_dispatch(destination, envelope)?;
        let group = (self.group)(envelope);
        let slot = self.shards.slot_for(&self.tenant, group.as_ref(), envelope);
        let queue = &self.shards.shards[slot].queue;
        queue
            .publisher(self.pool.clone())
            .publish(&queue.name, envelope)
            .await
    }
}

impl QueueShard {
    /// Logical queue and exclusive worker destination.
    pub fn name(&self) -> &str {
        &self.queue.name
    }

    /// Returns the configured cluster assignment name for this slot.
    pub fn agent(&self) -> &str {
        &self.agent
    }

    /// Declares the exact named assignment in the existing cluster.
    pub fn agent_spec(&self, role: &str) -> Result<AgentSpec, ClusterError> {
        AgentSpec::exclusive_inbox(self.name(), role)
    }

    /// Verifies the supplied lease and acquires a session-affine provider lock.
    /// `None` means the physical slot is still held; do not report readiness.
    /// Use the same store and database schema as the cluster, with pool
    /// capacity for the dedicated session and the ordinary inbox worker.
    pub async fn activate(
        &self,
        worker: Worker,
        tenant: &str,
        cluster: Cluster,
        lease: Lease,
    ) -> Result<Option<AssignedShard>, Error> {
        if lease.agent() != self.agent() {
            return Err(ClusterError::StaleLease.into());
        }
        let inbox = worker.into_exclusive_inbox(tenant, self.name())?;
        let mut connection = inbox.store().pool.acquire().await?;
        // Cancellation can leave a successful session lock behind. Never
        // return this backend to a pool, even on an error or task drop.
        connection.close_on_drop();
        let mut tx = connection.begin_with(SHARD_TRANSACTION_START).await?;
        cluster.fence_shard(&mut tx, &lease).await?;
        let held: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock(hashtextextended(jsonb_build_array(
                 'raddle.pg-native-shard.v1', ($1::text)::regclass::oid, $2::text)::text, 0))",
        )
        .bind(self.queue.ready())
        .bind(self.name())
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        if !held {
            connection.close().await?;
            return Ok(None);
        }
        Ok(Some(AssignedShard {
            shard: self.clone(),
            inbox,
            tenant: tenant.into(),
            cluster,
            lease,
            connection,
        }))
    }
}

impl AssignedShard {
    /// Commits a bounded transport batch into the exclusive inbox, releases
    /// expired claims, then runs at most one ordinary durable handler. Each
    /// transaction checks the assignment independently. Join an in-flight poll
    /// before cooperative shutdown; stop scheduling polls once shutdown begins.
    pub async fn poll(&mut self, now: DateTime<Utc>, limit: u32) -> Result<ShardPoll, Error> {
        let mut tx = self.connection.begin_with(SHARD_TRANSACTION_START).await?;
        self.cluster.fence_shard(&mut tx, &self.lease).await?;
        let mut scope = Scope::enroll(tx);
        let mut delivery = Delivery::new(DeliveryKind::ExclusiveInbox, self.shard.name(), now);
        // A follower must not pass a previous Active generation after hard
        // loss while that generation still awaits bounded recovery.
        delivery.partition_key = Some(self.shard.name().into());
        let admitted = self
            .shard
            .queue
            .stage_drained(
                &mut scope,
                &self.shard.source,
                &self.tenant,
                &delivery,
                limit,
            )
            .await?;
        scope.commit(now).await?;
        let assignment = Some(Assignment::Shard(&self.cluster, &self.lease));
        self.inbox
            .release_with_assignment(limit, assignment)
            .await?;
        let processed = self.inbox.run_with_assignment(assignment).await?;
        Ok(ShardPoll {
            admitted,
            processed,
        })
    }

    /// Closes the provider session after polls have joined. It does not change
    /// the lease, which the shared placement path may now transfer.
    pub async fn close(self) -> Result<(), Error> {
        self.connection.close().await?;
        Ok(())
    }
}
