use std::collections::BTreeSet;

use sqlx::{Acquire, PgConnection, Postgres, Row, Transaction, postgres::PgRow};
use tokio::sync::watch;
use uuid::Uuid;

use super::{Assignment, Worker, finish_batch};
use crate::cluster::{Cluster, ClusterError, Lease, Node, exclusive_inbox_agent};
use crate::{Claim, DeliveryKind, Error};

#[cfg(test)]
mod tests;

/// Caller-polled Solo listener for a single PostgreSQL store, tenant and endpoint.
///
/// Stage its deliveries as [`crate::DeliveryKind::ExclusiveInbox`]. Ordinary
/// local workers cannot claim those rows. Use a direct or session-affine
/// PostgreSQL connection: ownership is held by the backend session through
/// the normal handler transaction. No distributed placement is implied.
pub struct ExclusiveInbox {
    worker: Worker,
    tenant: String,
    destination: String,
    accepting: bool,
    contention_stop: Option<watch::Receiver<bool>>,
    kind: DeliveryKind,
}

/// One of the current stores served by the same Solo listener.
pub struct ExclusiveRecoveryStore<'a> {
    /// Unique label used in the sweep report.
    pub name: &'a str,
    /// Listener binding with this store's own worker, tenant and custody.
    pub inbox: &'a mut ExclusiveInbox,
}

/// What one store observed during a listener-owned sweep.
#[derive(Debug)]
pub struct ExclusiveRecoveryOutcome<'a> {
    /// The store named by the caller.
    pub name: &'a str,
    /// Observed claims and terminalized rows before any subsequent error.
    pub processed: u32,
    /// The failure for this store, if any. Later stores are still swept.
    pub error: Option<Error>,
}

/// Sweeps the current stores for one accepting Solo listener. Each store gets
/// a page of at most `limit` jobs and settles them with its own worker. A
/// latched circuit touches no stores. Use [`recover_coordinated_exclusive_stores`]
/// for bindings that hold a distributed assignment in each store.
pub async fn recover_exclusive_stores<'a>(
    stores: &mut [ExclusiveRecoveryStore<'a>],
    limit: u32,
    accepting: bool,
) -> Result<Vec<ExclusiveRecoveryOutcome<'a>>, Error> {
    validate_sweep(
        limit,
        stores
            .iter()
            .map(|binding| (binding.name, binding.inbox.destination.as_str())),
    )?;
    let mut outcomes = Vec::with_capacity(stores.len());
    for binding in stores {
        let mut outcome = ExclusiveRecoveryOutcome {
            name: binding.name,
            processed: 0,
            error: None,
        };
        if accepting {
            for _ in 0..limit {
                match binding.inbox.run_once().await {
                    Ok(true) => outcome.processed += 1,
                    Ok(false) => break,
                    Err(error) => {
                        outcome.error = Some(error);
                        break;
                    }
                }
            }
        }
        outcomes.push(outcome);
    }
    Ok(outcomes)
}

/// A store-local assignment and inbox belonging to a coordinated listener.
pub struct CoordinatedExclusiveRecoveryStore<'a> {
    /// Unique label used in the sweep report.
    pub name: &'a str,
    /// This store's binding, including its own membership and lease.
    pub inbox: &'a mut CoordinatedExclusiveInbox,
}

/// What a coordinated sweep observed in one store.
#[derive(Debug)]
#[non_exhaustive]
pub enum CoordinatedExclusiveRecoveryState {
    /// Listener circuit was latched; the store was untouched.
    Latched,
    /// The local binding does not own a live assignment in the store.
    Standby,
    /// The local binding owns the assignment and finished its bounded poll.
    Owned,
    /// This store could not finish its poll; other stores were still checked.
    Failed(Error),
}

/// Polls a coordinated listener across its current stores. Each independent
/// binding heartbeats, obtains its own fence, releases up to `release_limit`
/// abandoned jobs and dispatches at most one dormant job. A latched circuit
/// performs no database calls. Store failures do not stop the remainder.
pub async fn recover_coordinated_exclusive_stores<'a>(
    stores: &mut [CoordinatedExclusiveRecoveryStore<'a>],
    release_limit: u32,
    accepting: bool,
) -> Result<Vec<(&'a str, CoordinatedExclusiveRecoveryState)>, Error> {
    validate_sweep(
        release_limit,
        stores
            .iter()
            .map(|binding| (binding.name, binding.inbox.inbox.destination.as_str())),
    )?;
    let mut outcomes = Vec::with_capacity(stores.len());
    for binding in stores {
        let state = if accepting {
            match binding.inbox.poll(release_limit).await {
                Ok(true) => CoordinatedExclusiveRecoveryState::Owned,
                Ok(false) => CoordinatedExclusiveRecoveryState::Standby,
                Err(error) => CoordinatedExclusiveRecoveryState::Failed(error),
            }
        } else {
            CoordinatedExclusiveRecoveryState::Latched
        };
        outcomes.push((binding.name, state));
    }
    Ok(outcomes)
}

fn validate_sweep<'a>(
    limit: u32,
    stores: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<(), Error> {
    if !(1..=256).contains(&limit) {
        return Err(Error::Invalid("invalid exclusive inbox sweep bound"));
    }
    let mut names = BTreeSet::new();
    let mut destination = None;
    for (name, bound) in stores {
        if raddle::SubscriptionName::try_new(name).is_err()
            || !names.insert(name)
            || *destination.get_or_insert(bound) != bound
        {
            return Err(Error::Invalid(
                "invalid store registration for exclusive listener",
            ));
        }
    }
    Ok(())
}

/// Host-driven listener using an endpoint assignment or a supplied leadership lease.
pub struct CoordinatedExclusiveInbox {
    inbox: ExclusiveInbox,
    cluster: Cluster,
    node: Node,
    activation: Activation,
}

enum Activation {
    Endpoint { agent: String, lease: Option<Lease> },
    LeaderPinned(watch::Receiver<Option<Lease>>),
}

impl Worker {
    /// Binds this worker's registered handlers to an exclusive inbox listener.
    /// Supply the tenant and destination from trusted listener configuration.
    /// The returned listener starts accepting; applications drive it explicitly.
    pub fn into_exclusive_inbox(
        self,
        tenant: &str,
        destination: &str,
    ) -> Result<ExclusiveInbox, Error> {
        if tenant.is_empty() || tenant.len() > 128 || tenant.contains('\0') {
            return Err(Error::Invalid("invalid exclusive inbox tenant"));
        }
        if !self.handlers.keys().any(|(name, _)| name == destination) {
            return Err(Error::Invalid(
                "exclusive listener has no endpoint handlers",
            ));
        }
        Ok(ExclusiveInbox {
            worker: self,
            tenant: tenant.into(),
            destination: destination.into(),
            accepting: true,
            contention_stop: None,
            kind: DeliveryKind::ExclusiveInbox,
        })
    }
}

impl ExclusiveInbox {
    /// Opt into waiting for a busy shard assignment during `poll_assigned`.
    /// Only the pre-handler fences retry. A stop during backoff ends the poll
    /// with `false`; an already committed claim then follows abandoned recovery.
    /// Handler, settlement and commit errors keep their usual meaning.
    pub fn wait_on_assignment_contention(&mut self, stopping: watch::Receiver<bool>) {
        self.contention_stop = Some(stopping);
    }

    async fn before_work(
        &self,
        assignment: Assignment<'_>,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<bool, Error> {
        let (Assignment::Shard(..), Some(mut stop)) = (assignment, self.contention_stop.clone())
        else {
            assignment.fence(tx).await?;
            return Ok(true);
        };
        loop {
            // NOWAIT aborts the SQL statement's transaction. Roll back just the
            // fence, retaining the endpoint lock and any already-issued claim.
            let mut fence = tx.begin().await?;
            match assignment.fence(&mut fence).await {
                Ok(()) => {
                    fence.commit().await?;
                    return Ok(true);
                }
                Err(ClusterError::Database(sqlx::Error::Database(e)))
                    if e.code().as_deref() == Some("55P03") =>
                {
                    fence.rollback().await?
                }
                Err(error) => return Err(error.into()),
            }
            tokio::select! {
                biased;
                _ = stop.wait_for(|stop| *stop) => return Ok(false),
                _ = tokio::time::sleep(std::time::Duration::from_millis(25)) => {}
            }
        }
    }

    /// Assignment name used by [`crate::cluster::AgentSpec::exclusive_inbox`].
    pub fn agent_name(destination: &str) -> Result<String, ClusterError> {
        exclusive_inbox_agent(destination)
    }

    pub(crate) fn store(&self) -> &crate::Store {
        &self.worker.store
    }

    /// Binds this inbox to the endpoint singleton configured with
    /// [`crate::cluster::AgentSpec::exclusive_inbox`]. The cluster and inbox
    /// must use the same database and schema, and all hosts of the endpoint
    /// must use the same cluster namespace. Do not mix this with Solo polling
    /// for the endpoint. The tenant limits which rows this listener dispatches;
    /// it is not part of the endpoint assignment. The Solo inbox must be
    /// accepting before it can be registered as a hosted listener.
    pub fn coordinated(
        self,
        cluster: Cluster,
        node: Node,
    ) -> Result<CoordinatedExclusiveInbox, Error> {
        if !self.accepting {
            return Err(Error::Invalid("cannot host a latched exclusive inbox"));
        }
        let agent = exclusive_inbox_agent(&self.destination)?;
        Ok(CoordinatedExclusiveInbox {
            inbox: self,
            cluster,
            node,
            activation: Activation::Endpoint { agent, lease: None },
        })
    }

    /// Pins this binding to the elected leader of the given cluster. Register the
    /// node first and use the same database and schema for the cluster and inbox.
    /// Stage these deliveries with [`DeliveryKind::LeaderPinnedInbox`].
    ///
    /// The application owns membership, observation, election, renewal and
    /// release. Publish this node's `_leader` lease to enable the listener, or
    /// `None` to put it on standby. A stale lease cannot authorize work.
    pub async fn coordinated_at_leader(
        mut self,
        cluster: Cluster,
        node: Node,
        leadership: watch::Receiver<Option<Lease>>,
    ) -> Result<CoordinatedExclusiveInbox, Error> {
        if !self.accepting {
            return Err(Error::Invalid("cannot host a latched exclusive inbox"));
        }
        let namespace = cluster.namespace_for(&node)?;
        let mut tx = self.worker.store.pool.begin().await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO raddle_leader_inboxes(tenant,destination,namespace) VALUES($1,$2,$3)
             ON CONFLICT DO NOTHING",
        )
        .bind(&self.tenant)
        .bind(&self.destination)
        .bind(namespace)
        .execute(&mut *tx)
        .await?;
        let configured: String = sqlx::query_scalar(
            "SELECT namespace FROM raddle_leader_inboxes WHERE tenant=$1 AND destination=$2",
        )
        .bind(&self.tenant)
        .bind(&self.destination)
        .fetch_one(&mut *tx)
        .await?;
        if configured != namespace {
            return Err(Error::Invalid("leader-pinned inbox namespace differs"));
        }
        tx.commit().await?;
        self.kind = DeliveryKind::LeaderPinnedInbox;
        Ok(CoordinatedExclusiveInbox {
            inbox: self,
            cluster,
            node,
            activation: Activation::LeaderPinned(leadership),
        })
    }

    /// Latches or resumes this listener between polls.
    pub fn set_accepting(&mut self, accepting: bool) {
        self.accepting = accepting;
    }

    /// Returns up to `limit` abandoned claims (1–256) for this binding to Ready.
    ///
    /// Only an accepting listener can release work. A busy endpoint or latched
    /// listener returns zero. With the endpoint lock held, this releases only
    /// Active claims whose lease has expired on the PostgreSQL clock, skipping
    /// rows still locked by an execution. Attempts, identity and the retained
    /// generation are unchanged; the next `run_once` issues a new generation
    /// or applies the usual expiry and attempt limits.
    pub async fn release_abandoned(&mut self, limit: u32) -> Result<u64, Error> {
        Ok(self
            .release_with_assignment(limit, None)
            .await?
            .unwrap_or(0))
    }

    pub(crate) async fn release_with_assignment(
        &self,
        limit: u32,
        assignment: Option<Assignment<'_>>,
    ) -> Result<Option<u64>, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid("invalid exclusive inbox release page size"));
        }
        if !self.accepting {
            return Ok(None);
        }

        let mut tx = Transaction::begin(
            self.worker.store.pool.acquire().await?,
            assignment.and_then(Assignment::begin_statement),
        )
        .await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *tx)
            .await?;
        let key = self.lock_key(&mut tx).await?;
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(key)
            .fetch_one(&mut *tx)
            .await?;
        if !acquired {
            tx.rollback().await?;
            return Ok(None);
        }
        if let Some(assignment) = assignment
            && !self.before_work(assignment, &mut tx).await?
        {
            tx.rollback().await?;
            return Ok(None);
        }

        let released = sqlx::query(
            "WITH abandoned AS MATERIALIZED (
                 SELECT j.id,j.owner,j.generation FROM raddle_jobs j
                 WHERE j.kind=$3 AND j.tenant=$1 AND j.destination=$2
                   AND j.status='active' AND j.owner IS NOT NULL
                   AND j.lease_until<=statement_timestamp()
                 ORDER BY j.lease_until,j.sequence LIMIT $4 FOR UPDATE OF j SKIP LOCKED
             )
             UPDATE raddle_jobs j SET status='ready',owner=NULL,lease_until=NULL
             FROM abandoned a
             WHERE j.id=a.id AND j.owner=a.owner AND j.generation=a.generation",
        )
        .bind(&self.tenant)
        .bind(&self.destination)
        .bind(self.kind.as_str())
        .bind(i64::from(limit))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(released.rows_affected()))
    }

    /// Observes at most one due, unowned inbox row for this listener and runs
    /// the ordinary durable handler. Returns false if latched, busy or empty;
    /// true can also mean a terminal row was disposed of without a handler.
    ///
    /// Dormant means Ready and unowned, not an abandoned Active claim.
    /// Use [`Self::release_abandoned`] separately to return expired claims to Ready.
    pub async fn run_once(&mut self) -> Result<bool, Error> {
        self.run_with_assignment(None).await
    }

    /// Recovers up to `release_limit` abandoned claims (1–256) and processes
    /// at most one delivery under the caller's exclusive inbox assignment.
    /// The caller owns renewal and must join this poll before transferring
    /// the assignment. Use the same database, schema and cluster namespace
    /// for every owner of this destination. Do not mix with Solo polling.
    ///
    /// Release, claim, execution and separate failure settlement each check
    /// the supplied lease. The execution transaction holds the assignment
    /// row through handler completion without locking the whole namespace.
    /// As with [`Self::run_once`], true includes terminal disposal. False
    /// means latched, busy or empty; it does not confirm a live grant.
    pub async fn poll_assigned(
        &mut self,
        cluster: &Cluster,
        lease: &Lease,
        release_limit: u32,
    ) -> Result<bool, Error> {
        if lease.agent() != Self::agent_name(&self.destination)? {
            return Err(ClusterError::StaleLease.into());
        }
        let assignment = Some(Assignment::Shard(cluster, lease));
        if self
            .release_with_assignment(release_limit, assignment)
            .await?
            .is_none()
        {
            return Ok(false);
        }
        self.run_with_assignment(assignment).await
    }

    pub(crate) async fn run_with_assignment(
        &self,
        assignment: Option<Assignment<'_>>,
    ) -> Result<bool, Error> {
        if !self.accepting {
            return Ok(false);
        }
        let mut connection = self.worker.store.pool.acquire().await?;
        // A cancelled acquisition can have won the session lock. Never return
        // the session to the pool, including when a handler future is dropped.
        connection.close_on_drop();
        sqlx::query("SET statement_timeout='2s'")
            .execute(&mut *connection)
            .await?;
        let key = self.lock_key(&mut connection).await?;
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(key)
            .fetch_one(&mut *connection)
            .await?;
        if !acquired {
            return Ok(false);
        }

        let row = if let Some(assignment) = assignment {
            let mut tx = Transaction::begin(&mut *connection, assignment.begin_statement()).await?;
            if !self.before_work(assignment, &mut tx).await? {
                tx.rollback().await?;
                return Ok(false);
            }
            let row = self.claim_one(&mut tx).await?;
            tx.commit().await?;
            row
        } else {
            self.claim_one(&mut connection).await?
        };
        let Some(row) = row else {
            connection.close().await?;
            return Ok(false);
        };
        if !row.try_get::<bool, _>("claimed")? {
            connection.close().await?;
            return Ok(true);
        }
        let claim = Claim::from_row(&row, None, None)?;
        // Keep ownership across the claim commit. On the same connection,
        // transfer the lock to the execution transaction before unlocking
        // the session. Commit or rollback then releases it with the work.
        let mut transaction =
            Transaction::begin(connection, assignment.and_then(Assignment::begin_statement))
                .await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(key)
            .execute(&mut *transaction)
            .await?;
        let released: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(key)
            .fetch_one(&mut *transaction)
            .await?;
        if !released {
            return Err(Error::StaleClaim);
        }
        // The assignment can change after the claim commits. Verify again
        // before the handler, holding the same fence through its transaction.
        if let Some(assignment) = assignment
            && !self.before_work(assignment, &mut transaction).await?
        {
            transaction.rollback().await?;
            return Ok(false);
        }
        let result = self
            .worker
            .process(claim, Some(transaction), assignment)
            .await;
        finish_batch(1, vec![result])?;
        Ok(true)
    }

    async fn claim_one(&self, connection: &mut PgConnection) -> Result<Option<PgRow>, Error> {
        let lease_ms = (self.worker.policy.timeout().as_millis() as i64) + 5000;
        Ok(sqlx::query(
            "WITH candidate AS MATERIALIZED (
                 SELECT j.id, CASE
                     WHEN j.expires_at<=statement_timestamp() THEN 'expired'
                     WHEN j.attempts>=j.max_attempts THEN 'attempts-exhausted'
                 END AS terminal
                 FROM raddle_jobs j
                 WHERE j.kind=$5 AND j.tenant=$1 AND j.destination=$2
                   AND j.status='ready' AND j.owner IS NULL AND j.lease_until IS NULL
                   AND j.available_at<=statement_timestamp()
                   AND NOT EXISTS (
                       SELECT 1 FROM raddle_jobs p
                       WHERE j.partition_key IS NOT NULL AND p.tenant=j.tenant
                         AND p.kind=j.kind AND p.destination=j.destination
                         AND p.partition_key=j.partition_key AND p.sequence<j.sequence
                         AND p.status NOT IN ('completed','dead','discarded'))
                 ORDER BY j.sequence LIMIT 1 FOR UPDATE OF j SKIP LOCKED
             )
             UPDATE raddle_jobs j SET
                 status=CASE WHEN c.terminal IS NULL THEN 'active' ELSE 'dead' END,
                 owner=CASE WHEN c.terminal IS NULL THEN $3 END,
                 lease_until=CASE WHEN c.terminal IS NULL
                     THEN clock_timestamp()+$4::bigint*interval '1 millisecond' END,
                 generation=j.generation+CASE WHEN c.terminal IS NULL THEN 1 ELSE 0 END,
                 attempts=j.attempts+CASE WHEN c.terminal IS NULL THEN 1 ELSE 0 END,
                 last_error=COALESCE(c.terminal,j.last_error)
             FROM candidate c WHERE j.id=c.id
             RETURNING j.id,j.owner,j.generation,j.envelope,j.source,j.tenant,j.destination,
                       j.attempts,j.max_attempts,j.kafka_topic,j.kafka_partition,j.kafka_offset,
                       j.status='active' AS claimed",
        )
        .bind(&self.tenant)
        .bind(&self.destination)
        .bind(Uuid::new_v4())
        .bind(lease_ms)
        .bind(self.kind.as_str())
        .fetch_optional(&mut *connection)
        .await?)
    }

    async fn lock_key(&self, connection: &mut PgConnection) -> Result<i64, Error> {
        // Relation identity avoids different keys for the same jobs table when
        // callers have different search paths.
        Ok(sqlx::query_scalar(
            "SELECT hashtextextended(
                 'raddle-exclusive-inbox:' || 'raddle_jobs'::regclass::oid::text || ':' ||
                 jsonb_build_array($1::text,$2::text)::text, 0)",
        )
        .bind(&self.tenant)
        .bind(&self.destination)
        .fetch_one(connection)
        .await?)
    }
}

impl CoordinatedExclusiveInbox {
    /// For an ordinary exclusive listener, heartbeats and renews or acquires
    /// the endpoint assignment. A leader-pinned listener uses its application's
    /// current leadership lease instead. The active listener releases a bounded
    /// page of abandoned claims and dispatches at most one dormant job.
    /// `true` means active even if the inbox was empty.
    pub async fn poll(&mut self, release_limit: u32) -> Result<bool, Error> {
        if !(1..=256).contains(&release_limit) {
            return Err(Error::Invalid("invalid exclusive inbox release page size"));
        }
        let lease = match &mut self.activation {
            Activation::Endpoint { agent, lease } => {
                self.cluster.heartbeat(&self.node).await?;
                if let Some(held) = lease.as_ref() {
                    match self.cluster.renew(held).await {
                        Ok(()) => {}
                        Err(ClusterError::StaleLease) => *lease = None,
                        Err(error) => return Err(error.into()),
                    }
                }
                if lease.is_none() {
                    *lease = self.cluster.acquire(&self.node, agent).await?;
                }
                lease.clone()
            }
            Activation::LeaderPinned(leadership) => {
                let current = leadership.borrow().clone();
                if let Some(lease) = &current {
                    self.cluster.verify_leadership_token(&self.node, lease)?;
                }
                current
            }
        };
        let Some(lease) = &lease else {
            return Ok(false);
        };
        let assignment = Some(Assignment::Namespace(&self.cluster, lease));
        let result = async {
            let released = self
                .inbox
                .release_with_assignment(release_limit, assignment)
                .await?;
            // A busy binding was not fenced. Do not report a supplied leader
            // lease as active until a poll has actually checked it in PostgreSQL.
            if released.is_none() && matches!(self.activation, Activation::LeaderPinned(_)) {
                return Ok(false);
            }
            self.inbox.run_with_assignment(assignment).await?;
            Ok(true)
        }
        .await;
        match result {
            Err(Error::Cluster(ClusterError::StaleLease)) => {
                if let Activation::Endpoint { lease, .. } = &mut self.activation {
                    *lease = None;
                }
                Ok(false)
            }
            result => result,
        }
    }

    /// Releases an endpoint assignment after the poll drains. Membership and
    /// any supplied leadership lease remain owned by the application.
    pub async fn deactivate(&mut self) -> Result<(), Error> {
        if let Activation::Endpoint { lease, .. } = &mut self.activation
            && let Some(held) = lease.as_ref()
        {
            match self.cluster.release(held).await {
                Ok(()) | Err(ClusterError::StaleLease) => *lease = None,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}
