use std::sync::{Arc, Weak};

use chrono::{DateTime, Utc};
use raddle::grouping::GroupId;
use raddle::sequencing::SlotSet;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use sha2::{Digest, Sha256};
use sqlx::Postgres;
use sqlx::{Connection, PgPool, pool::PoolConnection};
use tokio::sync::Mutex;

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
    base: String,
    count: usize,
    agent: String,
    source: String,
}

/// Confirmed publish-only transport with an application-owned grouping rule.
pub struct ShardPublisher<F> {
    shards: QueueShards,
    pool: PgPool,
    tenant: String,
    group: F,
    local: Option<LocalSlot>,
}

type Session = Mutex<Option<PoolConnection<Postgres>>>;

struct LocalSlot {
    source: String,
    admission: Arc<Mutex<()>>,
    session: Weak<Session>,
    cluster: Cluster,
    lease: Lease,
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
    admission: Arc<Mutex<()>>,
    session: Arc<Session>,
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
                    base: base.into(),
                    count,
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
            local: None,
        })
    }

    /// Binds a publisher to one activated durable receiver. Other slots and
    /// withdrawn assignments use the ordinary physical queue. A failed local
    /// transaction is never retried through the queue: reconcile by message ID.
    pub fn assigned_publisher<F>(
        &self,
        owner: &AssignedShard,
        group: F,
    ) -> Result<ShardPublisher<F>, Error>
    where
        F: Fn(&Envelope) -> Option<GroupId> + Send + Sync,
    {
        if owner.shard.base != self.slots.domain()
            || owner.shard.count != self.shards.len()
            || !self.shards.iter().any(|s| s.source == owner.shard.source)
        {
            return Err(Error::Invalid("different native shard topology"));
        }
        let mut publisher =
            self.publisher(owner.inbox.store().pool.clone(), &owner.tenant, group)?;
        publisher.local = Some(LocalSlot {
            source: owner.shard.source.clone(),
            admission: owner.admission.clone(),
            session: Arc::downgrade(&owner.session),
            cluster: owner.cluster.clone(),
            lease: owner.lease.clone(),
        });
        Ok(publisher)
    }
}

impl LocalSlot {
    // Only a withdrawn session needs the ordinary pool-backed publisher.
    async fn publish_on_session(
        &self,
        shard: &QueueShard,
        tenant: &str,
        envelope: &Envelope,
    ) -> Result<bool, Error> {
        // Wait without retaining the backend. Release the strong reference
        // before waking another publisher, even on cancellation or error.
        let _admission = self.admission.lock().await;
        let Some(session) = self.session.upgrade() else {
            return Ok(false);
        };
        // Poll takes the same admission gate. Only close can hold this lock.
        let Ok(mut guard) = session.try_lock() else {
            return Ok(false);
        };
        let Some(connection) = guard.as_mut() else {
            return Ok(false);
        };
        if self.source == shard.source
            && self.try_inbox(connection, shard, tenant, envelope).await?
        {
            return Ok(true);
        }
        // The worker may hold the pool's only other connection while it
        // awaits this send. Use the provider session for a distinct queue
        // transaction, including when routing to a different slot.
        let mut tx = connection.begin().await?;
        shard.queue.insert(&mut tx, envelope, None).await?;
        shard.queue.signal(&mut tx).await?;
        tx.commit().await?;
        Ok(true)
    }

    // False is only possible before staging, after confirmed rollback.
    async fn try_inbox(
        &self,
        connection: &mut sqlx::PgConnection,
        shard: &QueueShard,
        tenant: &str,
        envelope: &Envelope,
    ) -> Result<bool, Error> {
        let mut tx = connection.begin_with(SHARD_TRANSACTION_START).await?;
        match self.cluster.fence_shard(&mut tx, &self.lease).await {
            Err(ClusterError::StaleLease) => {
                tx.rollback().await?;
                return Ok(false);
            }
            result => result?,
        }
        // Polling uses this same session. Never bypass a committed queue
        // predecessor, including one held by another transaction.
        let pending: bool = sqlx::query_scalar(&format!(
            "SELECT EXISTS(SELECT 1 FROM {} WHERE queue=$1)
             OR EXISTS(SELECT 1 FROM {} WHERE queue=$1 AND due_at <= now())",
            shard.queue.ready(),
            shard.queue.scheduled()
        ))
        .bind(shard.name())
        .fetch_one(&mut *tx)
        .await?;
        if pending || !quota_available(&mut tx, tenant).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        let now = Utc::now();
        let mut scope = Scope::enroll(tx);
        scope
            .stage_received(&shard.source, tenant, envelope, &[shard.delivery(now)])
            .await?;
        scope.commit(now).await?;
        Ok(true)
    }
}

// A handler may be awaiting this publisher while its own transaction holds
// the quota row. Reserve it before staging, never during a fallback attempt.
async fn quota_available(tx: &mut sqlx::PgConnection, tenant: &str) -> Result<bool, Error> {
    let existing = sqlx::query("SELECT 1 FROM raddle_quotas WHERE tenant=$1 FOR UPDATE NOWAIT")
        .bind(tenant)
        .fetch_optional(&mut *tx)
        .await;
    match existing {
        Ok(Some(_)) => return Ok(true),
        Err(e) if lock_unavailable(&e) => return Ok(false),
        Err(e) => return Err(e.into()),
        Ok(None) => {}
    }
    // A concurrent first insert is invisible to SELECT. PostgreSQL has no
    // INSERT NOWAIT; limit the unique-index wait to its minimum positive value.
    let previous: String = sqlx::query_scalar("SHOW lock_timeout")
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL lock_timeout = '1ms'")
        .execute(&mut *tx)
        .await?;
    let inserted =
        sqlx::query("INSERT INTO raddle_quotas(tenant) VALUES($1) ON CONFLICT DO NOTHING")
            .bind(tenant)
            .execute(&mut *tx)
            .await;
    match inserted {
        Err(e) if lock_unavailable(&e) => return Ok(false),
        Err(e) => return Err(e.into()),
        Ok(result) if result.rows_affected() == 0 => return Ok(false),
        Ok(_) => {}
    }
    sqlx::query("SELECT set_config('lock_timeout',$1,true)")
        .bind(previous)
        .execute(tx)
        .await?;
    Ok(true)
}

fn lock_unavailable(error: &sqlx::Error) -> bool {
    error.as_database_error().and_then(|e| e.code()).as_deref() == Some("55P03")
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
        let shard = &self.shards.shards[slot];
        if let Some(local) = &self.local
            && local
                .publish_on_session(shard, &self.tenant, envelope)
                .await
                .map_err(|error| match error {
                    Error::Wire(_) => TransportError::Rejected,
                    _ => TransportError::Transient,
                })?
        {
            return Ok(());
        }
        let queue = &shard.queue;
        queue
            .publisher(self.pool.clone())
            .publish(&queue.name, envelope)
            .await
    }
}

impl QueueShard {
    fn delivery(&self, now: DateTime<Utc>) -> Delivery {
        let mut delivery = Delivery::new(DeliveryKind::ExclusiveInbox, self.name(), now);
        // Both intake paths must wait for unfinished earlier generations.
        delivery.partition_key = Some(self.name().into());
        delivery
    }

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
            admission: Arc::new(Mutex::new(())),
            session: Arc::new(Mutex::new(Some(connection))),
        }))
    }
}

impl AssignedShard {
    /// Commits a bounded transport batch into the exclusive inbox, releases
    /// expired claims, then runs at most one ordinary durable handler. On
    /// capacity exhaustion, rolls back the batch and, if the limit exceeded
    /// one, tries a single row once. Inbox work can proceed even when no new
    /// rows fit. Each transaction checks the assignment independently.
    /// Join an in-flight poll before cooperative shutdown; stop scheduling
    /// polls once shutdown begins.
    pub async fn poll(&mut self, now: DateTime<Utc>, limit: u32) -> Result<ShardPoll, Error> {
        let admission = self.admission.lock().await;
        let mut guard = self.session.lock().await;
        let connection = guard
            .as_mut()
            .ok_or(Error::Invalid("closed native shard"))?;
        let delivery = self.shard.delivery(now);
        let mut batch = limit;
        let admitted = loop {
            let mut tx = connection.begin_with(SHARD_TRANSACTION_START).await?;
            self.cluster.fence_shard(&mut tx, &self.lease).await?;
            let mut scope = Scope::enroll(tx);
            let result = self
                .shard
                .queue
                .stage_drained(
                    &mut scope,
                    &self.shard.source,
                    &self.tenant,
                    &delivery,
                    batch,
                )
                .await;
            match result {
                Ok(count) => {
                    scope.commit(now).await?;
                    break count;
                }
                Err(Error::Capacity) => {
                    scope.rollback().await?;
                    if batch == 1 {
                        break 0;
                    }
                    batch = 1;
                }
                Err(error) => return Err(error),
            }
        };
        drop(guard);
        drop(admission);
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
        if let Some(connection) = self.session.lock().await.take() {
            connection.close().await?;
        }
        Ok(())
    }
}
