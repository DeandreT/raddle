//! Database-clock membership and fenced, named singleton agents.
//!
//! This module owns no background tasks. Applications explicitly register each
//! process incarnation, heartbeat it, and release assignments on shutdown.
//! [`Scope::enforce_agent`] protects database work in that same transaction; it
//! cannot fence an HTTP request, a file write, or another external side effect.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use crate::Scope;
use crate::events::ProjectionVersion;

mod stale_nodes;
pub use stale_nodes::StaleNodeObserver;

mod authority;
mod handoff;
pub use handoff::{ListenerMove, MovePhase};
mod identity;
mod pin;
pub use identity::{NodeDiagnostic, NodeIdentity, NodeRecord};
pub use pin::AgentPin;

mod native_slot;
#[cfg(target_os = "linux")]
pub use native_slot::NativeSlotChild;
pub use native_slot::{NativeSlot, NativeSlotGrant, NativeSlotRetirement};

/// The reserved singleton used for leadership, not a separate election protocol.
pub const LEADER_AGENT: &str = "_leader";

pub(crate) const SHARD_TRANSACTION_START: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

/// One PostgreSQL event-store database and compatible deployment partition.
///
/// The application supplies stable store and physical database identities
/// (including the server if database names repeat). Tenant and individual
/// projection or subscription names are not part of this key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatabaseAgentGroup(String);

impl DatabaseAgentGroup {
    /// Builds a stable singleton identity for work that must run together.
    /// Use the same partition on hosts that run the same set of workers.
    pub fn new(store: &str, database: &str, partition: &str) -> Result<Self, ClusterError> {
        let mut hash = Sha256::new();
        for part in [store, database, partition] {
            if part.is_empty() || part.len() > 256 || part.chars().any(char::is_control) {
                return Err(ClusterError::Invalid(
                    "invalid database agent group identity",
                ));
            }
            hash.update((part.len() as u32).to_be_bytes());
            hash.update(part.as_bytes());
        }
        let key = format!("{:x}", hash.finalize());
        Ok(Self(format!("db.{}", &key[..60])))
    }

    /// Name of the single lease used by the group's complete factory.
    pub fn agent(&self) -> &str {
        &self.0
    }
}

/// A cluster operation failed. Database errors retain their SQLSTATE.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClusterError {
    /// Input exceeded a bound or used an unapproved name or role.
    #[error("invalid cluster input: {0}")]
    Invalid(&'static str),
    /// Another process configured this namespace differently.
    #[error("cluster namespace configuration differs")]
    ConfigurationConflict,
    /// The namespace has no capacity for another live member.
    #[error("cluster member capacity exhausted")]
    Capacity,
    /// The caller-supplied logical node already has a live incarnation.
    #[error("cluster node identity is already registered")]
    NodeAlreadyRegistered,
    /// A live assignment to another member must be joined before pinning.
    #[error("agent is still assigned to another member")]
    AgentPinBusy,
    /// Membership cannot be cleared while the namespace has a live node.
    #[error("cannot clear node records while cluster members are live")]
    LiveMembers,
    /// A node is expired, unknown, or belongs to another namespace.
    #[error("cluster member is not live")]
    DeadMember,
    /// The lease is expired, revoked, or replaced by a newer epoch.
    #[error("stale cluster lease")]
    StaleLease,
    /// The caller-side operation deadline elapsed, including pool acquisition.
    #[error("cluster operation timed out; reconcile mutations before retrying")]
    Timeout,
    /// A PostgreSQL operation failed, including server-side query/lock deadlines.
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

/// A configured named singleton and the role allowed to acquire it.
#[derive(Clone, Debug)]
pub struct AgentSpec {
    name: String,
    role: String,
    projection_view: bool,
}

impl AgentSpec {
    /// Defines an application agent using bounded lowercase ASCII identifiers.
    pub fn new(name: &str, required_role: &str) -> Result<Self, ClusterError> {
        identifier(name)?;
        Self::build(name, required_role)
    }

    /// Defines a singleton keyed by an absolute application URI, preserved
    /// exactly as supplied. Accepts up to 500 ASCII bytes without userinfo.
    pub fn from_uri(uri: &str, required_role: &str) -> Result<Self, ClusterError> {
        if uri.len() > 500 || !uri.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(ClusterError::Invalid("invalid agent URI"));
        }
        let parsed =
            url::Url::parse(uri).map_err(|_| ClusterError::Invalid("invalid agent URI"))?;
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(ClusterError::Invalid("agent URI carries userinfo"));
        }
        Self::build(uri, required_role)
    }

    /// Defines the singleton for a hosted PostgreSQL inbox endpoint.
    /// Its identity is the PostgreSQL transport plus endpoint name within
    /// the cluster namespace. All hosts of that endpoint use the same spec.
    pub fn exclusive_inbox(destination: &str, required_role: &str) -> Result<Self, ClusterError> {
        Self::new(&exclusive_inbox_agent(destination)?, required_role)
    }

    /// Defines the one assignment for a complete database group.
    pub fn database_group(
        group: &DatabaseAgentGroup,
        required_role: &str,
    ) -> Result<Self, ClusterError> {
        Self::build(group.agent(), required_role)
    }

    /// Defines the reserved leadership agent with an explicit eligible role.
    pub fn leader(required_role: &str) -> Result<Self, ClusterError> {
        Self::build(LEADER_AGENT, required_role)
    }

    /// Defines a versioned SQL view whose hosts advertise the exact view
    /// version as their role. Only this type of agent can warm up.
    pub fn projection_view(view: &ProjectionVersion) -> Self {
        let capability = view.agent_capability();
        Self {
            name: capability.clone(),
            role: capability,
            projection_view: true,
        }
    }

    fn build(name: &str, role: &str) -> Result<Self, ClusterError> {
        identifier(role)?;
        Ok(Self {
            name: name.into(),
            role: role.into(),
            projection_view: false,
        })
    }
}

pub(crate) fn exclusive_inbox_agent(destination: &str) -> Result<String, ClusterError> {
    raddle::SubscriptionName::try_new(destination)
        .map_err(|_| ClusterError::Invalid("invalid exclusive inbox destination"))?;
    let name = format!("listener.pg-inbox.{destination}");
    identifier(&name)?;
    Ok(name)
}

/// Validated namespace policy, shared by every process using that namespace.
#[derive(Clone, Debug)]
pub struct ClusterOptions {
    namespace: String,
    roles: BTreeSet<String>,
    agents: BTreeMap<String, String>,
    projection_views: BTreeSet<String>,
    max_members: u32,
    member_ttl: Duration,
    lease_ttl: Duration,
    operation_timeout: Duration,
    stale_after: Option<Duration>,
}

impl ClusterOptions {
    /// Allows 1–32 roles and 1–256 agents, with a default budget of 128 members.
    /// Identifiers are 1–64 lowercase ASCII letters, digits, dots, dashes or
    /// underscores, starting with a letter. Unknown roles are never admitted.
    pub fn new(
        namespace: &str,
        roles: &[&str],
        agents: Vec<AgentSpec>,
    ) -> Result<Self, ClusterError> {
        identifier(namespace)?;
        if !(1..=32).contains(&roles.len()) || !(1..=256).contains(&agents.len()) {
            return Err(ClusterError::Invalid("role or agent budget"));
        }
        let mut allowed = BTreeSet::new();
        for role in roles {
            identifier(role)?;
            if !allowed.insert((*role).to_owned()) {
                return Err(ClusterError::Invalid("duplicate role"));
            }
        }
        let mut definitions = BTreeMap::new();
        let mut projection_views = BTreeSet::new();
        for spec in agents {
            if spec.projection_view {
                projection_views.insert(spec.name.clone());
            }
            if !allowed.contains(&spec.role) || definitions.insert(spec.name, spec.role).is_some() {
                return Err(ClusterError::Invalid("unknown role or duplicate agent"));
            }
        }
        Ok(Self {
            namespace: namespace.into(),
            roles: allowed,
            agents: definitions,
            projection_views,
            max_members: 128,
            member_ttl: Duration::from_secs(60),
            lease_ttl: Duration::from_secs(15),
            operation_timeout: Duration::from_secs(5),
            stale_after: None,
        })
    }

    /// Sets the live-node budget (1–1024). With the stale-node policy, expired
    /// rows instead remain until a health check removes them.
    pub fn with_max_members(mut self, maximum: u32) -> Result<Self, ClusterError> {
        if !(1..=1024).contains(&maximum) {
            return Err(ClusterError::Invalid("member budget"));
        }
        self.max_members = maximum;
        Ok(self)
    }

    /// Sets membership and assignment TTLs (1 ms–2 h), and operation deadline
    /// (1 ms–30 s). Submillisecond values are rejected, not silently rounded.
    /// Each process may choose its own operation timeout; TTLs are shared policy.
    pub fn with_timing(
        mut self,
        membership: Duration,
        lease: Duration,
        timeout: Duration,
    ) -> Result<Self, ClusterError> {
        milliseconds(membership, 7_200_000)?;
        milliseconds(lease, 7_200_000)?;
        milliseconds(timeout, 30_000)?;
        if self.stale_after.is_some_and(|stale| stale >= membership) {
            return Err(ClusterError::Invalid(
                "stale timeout must precede membership expiry",
            ));
        }
        self.member_ttl = membership;
        self.lease_ttl = lease;
        self.operation_timeout = timeout;
        Ok(self)
    }

    /// Opts this namespace into observing stale heartbeats before removing
    /// expired members. `stale_after` must be a positive whole number of
    /// milliseconds, shorter than the membership TTL.
    ///
    /// Registration stops pruning expired rows and [`Cluster::expire_dead`]
    /// becomes unavailable. Run [`StaleNodeObserver::tick`] explicitly.
    pub fn with_stale_node_policy(mut self, stale_after: Duration) -> Result<Self, ClusterError> {
        milliseconds(stale_after, 7_200_000)?;
        if stale_after >= self.member_ttl {
            return Err(ClusterError::Invalid(
                "stale timeout must precede membership expiry",
            ));
        }
        self.stale_after = Some(stale_after);
        Ok(self)
    }

    fn configuration(&self) -> Value {
        let mut configuration = serde_json::json!({
            "roles": self.roles, "agents": self.agents, "max_members": self.max_members,
            "member_ms": self.member_ttl.as_millis(), "lease_ms": self.lease_ttl.as_millis(),
        });
        if !self.projection_views.is_empty() {
            configuration["projection_views"] = serde_json::json!(self.projection_views);
        }
        if let Some(stale_after) = self.stale_after {
            configuration["stale_after_ms"] = serde_json::json!(stale_after.as_millis());
        }
        configuration
    }
}

/// A registered process incarnation. Private fields prevent fabricating an owner.
/// Cloning retains the same incarnation; a restart must call `register` again.
#[derive(Clone, Debug)]
pub struct Node {
    namespace: String,
    instance: Uuid,
    mode: MemberMode,
}

/// Participation mode, fixed for the lifetime of a registered incarnation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemberMode {
    /// May take ordinary assignments and lead if it has the required role.
    Serving,
    /// Heartbeats without taking ordinary assignments or leadership.
    Warmup,
}

impl Node {
    /// Cluster namespace in which this process was registered.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// The random UUID generated for this particular registration.
    pub fn instance(&self) -> Uuid {
        self.instance
    }

    /// The mode selected at registration.
    pub fn mode(&self) -> MemberMode {
        self.mode
    }
}

/// An issued fencing capability. Not deserializable or constructible from strings.
#[derive(Clone, Debug)]
pub struct Lease {
    namespace: String,
    agent: String,
    owner: Uuid,
    epoch: i64,
}

impl Lease {
    /// Cluster namespace in which this lease was issued.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }
    /// The named singleton, including `_leader` for leadership.
    pub fn agent(&self) -> &str {
        &self.agent
    }
    /// Owning registration UUID; not a stable machine identity.
    pub fn owner(&self) -> Uuid {
        self.owner
    }
    /// A strictly increasing fence, retained across release and reacquisition.
    pub fn epoch(&self) -> i64 {
        self.epoch
    }
}

/// Payload-free membership diagnostics, not an ownership capability.
#[derive(Debug)]
pub struct Member {
    /// Process incarnation.
    pub instance: Uuid,
    /// Application-provided display label (not an identifier).
    pub label: String,
    /// Validated, allowlisted roles.
    pub roles: Vec<String>,
    /// Whether this incarnation is serving or warming up.
    pub mode: MemberMode,
    /// Registration time according to the database clock.
    pub registered_at: DateTime<Utc>,
    /// Last heartbeat according to the database clock.
    pub heartbeat_at: DateTime<Utc>,
    /// Membership deadline according to the database clock.
    pub expires_at: DateTime<Utc>,
}

/// The membership transition that produced a node event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
#[non_exhaustive]
pub enum NodeEventKind {
    /// A process incarnation was registered.
    Registered,
    /// A registered incarnation explicitly left the namespace.
    Departed,
}

/// A persisted membership transition. It is never an ownership capability.
#[derive(Debug, sqlx::FromRow)]
pub struct NodeEvent {
    /// Namespace in which the transition happened.
    pub namespace: String,
    /// Process incarnation, even after its membership row is gone.
    pub instance: Uuid,
    /// Display label captured from the membership row.
    pub label: String,
    /// Recorded membership transition.
    pub kind: NodeEventKind,
    /// Database clock at the transition, not a process start or exit timestamp.
    pub recorded_at: DateTime<Utc>,
}

/// Payload-free assignment diagnostics, never accepted as a fencing capability.
#[derive(Debug)]
pub struct Assignment {
    /// Named singleton.
    pub agent: String,
    /// Required eligible role.
    pub required_role: String,
    /// Last owner, possibly expired; `live` determines current assignment status.
    pub owner: Option<Uuid>,
    /// Last issued epoch, including released tombstones.
    pub epoch: i64,
    /// Last issued database-clock lease deadline.
    pub lease_until: Option<DateTime<Utc>>,
    /// Whether both owner membership and assignment remain live.
    pub live: bool,
}

/// Explicit PostgreSQL cluster coordinator. Cloning or dropping it changes no
/// membership, assignment, cancellation, or application task state.
#[derive(Clone)]
pub struct Cluster {
    pool: PgPool,
    options: ClusterOptions,
}

impl Cluster {
    /// The namespace selected when this coordinator was connected.
    pub fn namespace(&self) -> &str {
        &self.options.namespace
    }

    /// Checks that a store uses the coordinator's exact SQLx pool. Separate
    /// pools can have different effective databases or schemas.
    pub fn shares_store_pool(&self, store: &crate::Store) -> bool {
        std::sync::Arc::ptr_eq(&self.pool.connect_options(), &store.pool.connect_options())
    }

    /// The configured role required to take leadership.
    pub fn leadership_role(&self) -> Option<&str> {
        self.options.agents.get(LEADER_AGENT).map(String::as_str)
    }

    /// Whether this namespace defines the named ordinary agent.
    pub fn has_application_agent(&self, name: &str) -> bool {
        name != LEADER_AGENT && self.options.agents.contains_key(name)
    }

    /// Whether a named assignment was explicitly enrolled as a versioned view.
    pub fn is_projection_view(&self, agent: &str) -> bool {
        self.options.projection_views.contains(agent)
    }

    /// Initializes a namespace after the application's explicit migrations.
    /// Conflicting role, agent, budget or TTL policy is rejected, not overwritten.
    pub async fn connect(pool: PgPool, options: ClusterOptions) -> Result<Self, ClusterError> {
        let cluster = Self { pool, options };
        cluster.bounded(async {
            let mut tx = cluster.pool.begin().await?;
            cluster.deadlines(&mut tx).await?;
            let enrolled = sqlx::query("INSERT INTO raddle_cluster_namespaces(namespace,configuration) VALUES($1,$2) ON CONFLICT DO NOTHING")
                .bind(&cluster.options.namespace).bind(cluster.options.configuration()).execute(&mut *tx).await?.rows_affected() == 1;
            cluster.lock(&mut tx, false).await?;
            if enrolled {
                for (name, role) in &cluster.options.agents {
                    sqlx::query("INSERT INTO raddle_cluster_agents(namespace,name,required_role) VALUES($1,$2,$3)")
                        .bind(&cluster.options.namespace).bind(name).bind(role).execute(&mut *tx).await?;
                }
            } else {
                cluster.reconnect_agents(&mut tx).await?;
            }
            tx.commit().await?;
            Ok(())
        }).await?;
        Ok(cluster)
    }

    /// Registers a new UUID incarnation with a 1–128-byte, non-control label and
    /// at least one allowlisted role. Records the registration in the same
    /// transaction. Never restores an old registration.
    pub async fn register(&self, label: &str, roles: &[&str]) -> Result<Node, ClusterError> {
        self.register_with_mode(label, roles, MemberMode::Serving)
            .await
    }

    /// Registers a fresh incarnation with an explicit participation mode.
    /// Warm-up retains the advertised roles without making the member eligible
    /// for ordinary assignments or leadership.
    pub async fn register_with_mode(
        &self,
        label: &str,
        roles: &[&str],
        mode: MemberMode,
    ) -> Result<Node, ClusterError> {
        self.register_member(label, roles, mode, None).await
    }

    async fn register_member(
        &self,
        label: &str,
        roles: &[&str],
        mode: MemberMode,
        identity: Option<&NodeIdentity>,
    ) -> Result<Node, ClusterError> {
        if label.is_empty()
            || label.len() > 128
            || label.chars().any(char::is_control)
            || !(1..=32).contains(&roles.len())
        {
            return Err(ClusterError::Invalid("node label or roles"));
        }
        if roles.iter().any(|role| !self.options.roles.contains(*role)) {
            return Err(ClusterError::Invalid("unapproved role"));
        }
        let roles: Vec<_> = roles
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(str::to_owned)
            .collect();
        // Serving registration also works on the prior schema and takes the
        // migration's default on the new schema.
        let (mode_column, mode_value) = match mode {
            MemberMode::Serving => ("", ""),
            MemberMode::Warmup => (",warmup", ",true"),
        };
        let registration = format!(
            "WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS now),
             member AS (
                 INSERT INTO raddle_cluster_members
                     (namespace,instance,label,roles,registered_at,heartbeat_at,expires_at{mode_column})
                 SELECT $1,$2,$3,$4,now,now,now+$5::bigint*interval '1 millisecond'{mode_value} FROM instant
                 RETURNING namespace,instance,label,registered_at
             )
             INSERT INTO raddle_cluster_node_events(namespace,instance,label,kind,recorded_at)
             SELECT namespace,instance,label,'registered',registered_at FROM member"
        );
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            let prune = self.options.stale_after.is_none();
            if prune {
                sqlx::query("DELETE FROM raddle_cluster_members WHERE namespace=$1 AND expires_at<=clock_timestamp()")
                    .bind(&self.options.namespace).execute(&mut *tx).await?;
            }
            let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_cluster_members WHERE namespace=$1 AND ($2 OR expires_at>clock_timestamp())")
                .bind(&self.options.namespace).bind(prune).fetch_one(&mut *tx).await?;
            if count >= i64::from(self.options.max_members) { return Err(ClusterError::Capacity); }
            let node = Node { namespace: self.options.namespace.clone(), instance: Uuid::new_v4(), mode };
            let ttl = milliseconds(self.options.member_ttl, 7_200_000)?;
            if let Some(identity) = identity {
                self.write_identity(&mut tx, identity, label, &roles, &node, ttl).await?;
            } else {
                sqlx::query(&registration)
                    .bind(&node.namespace).bind(node.instance).bind(label).bind(&roles)
                    .bind(ttl).execute(&mut *tx).await?;
            }
            tx.commit().await?;
            Ok(node)
        }).await
    }

    /// Extends only a still-live incarnation; a heartbeat after expiry cannot revive it.
    pub async fn heartbeat(&self, node: &Node) -> Result<(), ClusterError> {
        self.node_namespace(node)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            let changed = sqlx::query("WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS now) UPDATE raddle_cluster_members SET heartbeat_at=instant.now,expires_at=instant.now+$3::bigint*interval '1 millisecond' FROM instant WHERE namespace=$1 AND instance=$2 AND expires_at>instant.now")
                .bind(&node.namespace).bind(node.instance).bind(milliseconds(self.options.member_ttl, 7_200_000)?).execute(&mut *tx).await?;
            if changed.rows_affected()!=1 { return Err(ClusterError::DeadMember); }
            tx.commit().await?;
            Ok(())
        }).await
    }

    /// Acquires a configured singleton or returns `None` while it is paused or
    /// its assignment is live. Each acquisition increments its retained epoch.
    /// A dead member cannot acquire even a currently unassigned agent.
    pub async fn acquire(&self, node: &Node, agent: &str) -> Result<Option<Lease>, ClusterError> {
        self.acquire_agent(node, agent, None).await
    }

    /// Acquires an ordinary agent for the named destination under current
    /// leadership. The leadership check and acquisition share the namespace
    /// lock; a delayed command cannot claim after the leader loses its lease.
    /// A live assignment, operator hold or incompatible pin blocks acquisition.
    pub async fn acquire_for_start(
        &self,
        leadership: &Lease,
        destination: &Node,
        agent: &str,
    ) -> Result<Option<Lease>, ClusterError> {
        self.lease_namespace(leadership)?;
        if leadership.agent != LEADER_AGENT || agent == LEADER_AGENT {
            return Err(ClusterError::Invalid(
                "leadership and an ordinary agent required",
            ));
        }
        self.acquire_agent(destination, agent, Some(leadership))
            .await
    }

    /// Acquires for an addressed start under an authenticated member's fence.
    /// The caller must authenticate the member in this cluster namespace.
    /// The database checks the current leadership and the assignment together.
    pub async fn acquire_for_start_from(
        &self,
        authenticated_leader: Uuid,
        leader_epoch: i64,
        destination: &Node,
        agent: &str,
    ) -> Result<Option<Lease>, ClusterError> {
        let leadership = Lease {
            namespace: self.options.namespace.clone(),
            agent: LEADER_AGENT.into(),
            owner: authenticated_leader,
            epoch: leader_epoch,
        };
        self.acquire_for_start(&leadership, destination, agent)
            .await
    }

    async fn acquire_agent(
        &self,
        node: &Node,
        agent: &str,
        leadership: Option<&Lease>,
    ) -> Result<Option<Lease>, ClusterError> {
        self.node_namespace(node)?;
        let warmup = node.mode == MemberMode::Warmup;
        if warmup && (leadership.is_none() || !self.is_projection_view(agent)) {
            return Err(ClusterError::Invalid(
                "warm-up member cannot acquire ordinary agents or leadership",
            ));
        }
        let role = self
            .options
            .agents
            .get(agent)
            .ok_or(ClusterError::Invalid("unconfigured agent"))?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            let roles = self.live_member(&mut tx, node.instance).await?;
            if !roles.contains(role) { return Err(ClusterError::Invalid("member lacks agent role")); }
            self.lock_agent_row(&mut tx, agent).await?;
            // Only the serving leader can start a version that no live serving
            // member declares. The namespace lock serializes registration here.
            let admitted = if warmup {
                !sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT 1 FROM raddle_cluster_members
                       WHERE namespace=$1 AND NOT warmup AND $2=ANY(roles)
                         AND expires_at>clock_timestamp())",
                )
                .bind(&node.namespace)
                .bind(role)
                .fetch_one(&mut *tx)
                .await?
            } else {
                true
            };
            // Gate the write at PostgreSQL's clock, not an earlier observation
            // of the issuing leader. Keep a no-op distinct from a stale command.
            let (authorized, epoch): (bool, Option<i64>) = sqlx::query_as(
                "WITH authorized AS MATERIALIZED (
                     SELECT $5::uuid IS NULL OR EXISTS (
                         SELECT 1 FROM raddle_cluster_agents leader
                         JOIN raddle_cluster_members m ON m.namespace=leader.namespace AND m.instance=leader.owner
                         WHERE leader.namespace=$1 AND leader.name='_leader' AND leader.owner=$5
                           AND leader.epoch=$6 AND leader.lease_until>clock_timestamp() AND m.expires_at>clock_timestamp()
                     ) AS live
                 ), acquired AS (
                     UPDATE raddle_cluster_agents a SET owner=$3,epoch=epoch+1,
                         lease_until=clock_timestamp()+$4::bigint*interval '1 millisecond'
                      WHERE namespace=$1 AND name=$2 AND NOT paused AND $7 AND (SELECT live FROM authorized)
                       AND (pinned_node IS NULL OR pinned_owner=$3)
                       AND EXISTS (SELECT 1 FROM raddle_cluster_members applicant
                           WHERE applicant.namespace=a.namespace AND applicant.instance=$3 AND applicant.expires_at>clock_timestamp())
                       AND (owner IS NULL OR lease_until<=clock_timestamp() OR NOT EXISTS (
                           SELECT 1 FROM raddle_cluster_members m
                           WHERE m.namespace=a.namespace AND m.instance=a.owner AND m.expires_at>clock_timestamp()
                       ))
                     RETURNING epoch
                 ) SELECT live, (SELECT epoch FROM acquired) FROM authorized",
            )
            .bind(&node.namespace).bind(agent).bind(node.instance)
            .bind(milliseconds(self.options.lease_ttl, 7_200_000)?)
            .bind(leadership.map(Lease::owner)).bind(leadership.map(Lease::epoch))
            .bind(admitted)
            .fetch_one(&mut *tx).await?;
            if !authorized { return Err(ClusterError::StaleLease); }
            tx.commit().await?;
            Ok(epoch.map(|epoch| Lease { namespace: node.namespace.clone(), agent: agent.into(), owner: node.instance, epoch }))
        }).await
    }

    /// Acquires the reserved named leadership agent, if configured and available.
    pub async fn acquire_leadership(&self, node: &Node) -> Result<Option<Lease>, ClusterError> {
        self.acquire(node, LEADER_AGENT).await
    }

    /// Persists a pause for a configured ordinary agent and revokes its lease,
    /// retaining the epoch. Requires the current leadership lease in this namespace.
    ///
    /// The pause waits for already fenced transactions in the namespace to end.
    /// On success, no new scope can use the revoked lease. Application tasks
    /// and effects outside the database are not stopped by this operation.
    pub async fn pause_agent(&self, leadership: &Lease, agent: &str) -> Result<(), ClusterError> {
        self.set_agent_paused(leadership, agent, true, None).await
    }

    /// Pauses the agent only if this lease still owns its assignment. A retry
    /// can reaffirm the pause while the same epoch remains paused. A lease for
    /// an earlier epoch cannot pause a successor. Requires current leadership
    /// in this namespace. This operation does not stop the owner's task.
    pub async fn pause_agent_if_owned(
        &self,
        leadership: &Lease,
        owner: &Lease,
    ) -> Result<(), ClusterError> {
        self.lease_namespace(owner)?;
        self.set_agent_paused(leadership, &owner.agent, true, Some(owner))
            .await
    }

    /// Persists a hold for the issued owner lease after checking the leader
    /// in the same transaction. The caller must authenticate the member.
    pub async fn pause_agent_if_owned_from(
        &self,
        authenticated_leader: Uuid,
        leader_epoch: i64,
        owner: &Lease,
    ) -> Result<(), ClusterError> {
        let leadership = Lease {
            namespace: self.options.namespace.clone(),
            agent: LEADER_AGENT.into(),
            owner: authenticated_leader,
            epoch: leader_epoch,
        };
        self.pause_agent_if_owned(&leadership, owner).await
    }

    /// Permits future acquisition of a paused agent. Requires the current
    /// leadership lease. Neither restores the revoked lease nor starts a task.
    pub async fn resume_agent(&self, leadership: &Lease, agent: &str) -> Result<(), ClusterError> {
        self.set_agent_paused(leadership, agent, false, None).await
    }

    /// Reads the persisted pause state of a configured ordinary agent.
    /// This diagnostic snapshot does not confer ownership.
    pub async fn is_agent_paused(&self, agent: &str) -> Result<bool, ClusterError> {
        self.pausable_agent(agent)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            let paused = sqlx::query_scalar(
                "SELECT paused FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2",
            )
            .bind(&self.options.namespace)
            .bind(agent)
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(paused)
        })
        .await
    }

    /// Reads the retained epoch of a held agent, if the hold still exists.
    pub async fn paused_agent_epoch(&self, agent: &str) -> Result<Option<i64>, ClusterError> {
        self.pausable_agent(agent)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            let epoch = sqlx::query_scalar(
                "SELECT epoch FROM raddle_cluster_agents
                 WHERE namespace=$1 AND name=$2 AND paused",
            )
            .bind(&self.options.namespace)
            .bind(agent)
            .fetch_optional(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(epoch)
        })
        .await
    }

    async fn set_agent_paused(
        &self,
        leadership: &Lease,
        agent: &str,
        paused: bool,
        expected: Option<&Lease>,
    ) -> Result<(), ClusterError> {
        self.pausable_agent(agent)?;
        self.lease_namespace(leadership)?;
        if leadership.agent != LEADER_AGENT {
            return Err(ClusterError::Invalid("leadership lease required"));
        }
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            self.lock_agent_row(&mut tx, agent).await?;
            let changed = sqlx::query(
                "UPDATE raddle_cluster_agents a
                 SET paused=$6, owner=CASE WHEN $6 THEN NULL ELSE a.owner END,
                     lease_until=CASE WHEN $6 THEN NULL ELSE a.lease_until END
                 WHERE a.namespace=$1 AND a.name=$5
                   AND ($7::uuid IS NULL OR (a.epoch=$8 AND (a.paused OR (
                     a.owner=$7 AND a.lease_until>clock_timestamp() AND EXISTS (
                         SELECT 1 FROM raddle_cluster_members owner
                         WHERE owner.namespace=a.namespace AND owner.instance=$7
                             AND owner.expires_at>clock_timestamp()
                     )
                   ))))
                   AND EXISTS (
                     SELECT 1 FROM raddle_cluster_agents leader
                     JOIN raddle_cluster_members m
                         ON m.namespace=leader.namespace AND m.instance=leader.owner
                     WHERE leader.namespace=a.namespace AND leader.name=$2
                         AND leader.owner=$3 AND leader.epoch=$4
                         AND leader.lease_until>clock_timestamp() AND m.expires_at>clock_timestamp()
                 )",
            )
            .bind(&leadership.namespace)
            .bind(LEADER_AGENT)
            .bind(leadership.owner)
            .bind(leadership.epoch)
            .bind(agent)
            .bind(paused)
            .bind(expected.map(Lease::owner))
            .bind(expected.map(Lease::epoch))
            .execute(&mut *tx)
            .await?;
            if changed.rows_affected() != 1 {
                return Err(ClusterError::StaleLease);
            }
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    fn pausable_agent(&self, agent: &str) -> Result<(), ClusterError> {
        if agent == LEADER_AGENT || !self.options.agents.contains_key(agent) {
            return Err(ClusterError::Invalid(
                "pause requires a configured ordinary agent",
            ));
        }
        Ok(())
    }

    /// Renews a live assignment only when owner, epoch, membership and unexpired
    /// lease all match. An expired owner cannot revive its lease even without takeover.
    pub async fn renew(&self, lease: &Lease) -> Result<(), ClusterError> {
        self.change_lease(lease, false).await
    }

    /// Releases a live matching assignment without deleting its epoch tombstone.
    pub async fn release(&self, lease: &Lease) -> Result<(), ClusterError> {
        self.change_lease(lease, true).await
    }

    /// Verifies that the exact source and leader still own their leases and
    /// the destination is a live serving member allowed by the role and pin.
    pub async fn validate_relocation(
        &self,
        leadership: &Lease,
        source: &Lease,
        destination: &Node,
    ) -> Result<(), ClusterError> {
        self.relocate(leadership, source, destination, false, None)
            .await?;
        Ok(())
    }

    /// Replaces an exact live lease with its successor in one transaction.
    /// The caller must have joined the source task before calling this method.
    /// Holds, node pins, expired authority and newer generations take precedence.
    pub async fn transfer_joined_agent(
        &self,
        leadership: &Lease,
        source: &Lease,
        destination: &Node,
    ) -> Result<Lease, ClusterError> {
        let epoch = self
            .relocate(leadership, source, destination, true, None)
            .await?
            .ok_or(ClusterError::StaleLease)?;
        Ok(Lease {
            namespace: source.namespace.clone(),
            agent: source.agent.clone(),
            owner: destination.instance,
            epoch,
        })
    }

    async fn relocate(
        &self,
        leadership: &Lease,
        source: &Lease,
        destination: &Node,
        transfer: bool,
        step: Option<handoff::Step<'_>>,
    ) -> Result<Option<i64>, ClusterError> {
        self.lease_namespace(leadership)?;
        self.lease_namespace(source)?;
        self.node_namespace(destination)?;
        if leadership.agent != LEADER_AGENT
            || !self.has_application_agent(&source.agent)
            || source.owner == destination.instance
            || destination.mode != MemberMode::Serving
        {
            return Err(ClusterError::Invalid("invalid ordinary agent relocation"));
        }
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            if transfer {
                if step.is_some() {
                    // Never queue the namespace behind a busy shard transaction.
                    sqlx::query("SELECT 1 FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2 FOR NO KEY UPDATE NOWAIT")
                        .bind(self.namespace()).bind(source.agent()).execute(&mut *tx).await?;
                } else {
                    self.lock_agent_row(&mut tx, &source.agent).await?;
                }
            }
            if let Some(step) = step {
                step.apply(&mut tx, leadership, source, destination).await?;
            }
            let (eligible, epoch): (bool, Option<i64>) = sqlx::query_as(
                "WITH matched AS MATERIALIZED (
                    SELECT a.name FROM raddle_cluster_agents a
                    JOIN raddle_cluster_members src ON src.namespace=a.namespace AND src.instance=a.owner
                    JOIN raddle_cluster_members dst ON dst.namespace=a.namespace AND dst.instance=$7
                    WHERE a.namespace=$1 AND a.name=$2 AND a.owner=$3 AND a.epoch=$4
                        AND NOT a.paused AND a.lease_until>clock_timestamp()
                        AND (a.pinned_node IS NULL OR a.pinned_owner=$7)
                        AND src.expires_at>clock_timestamp()
                        AND dst.expires_at>clock_timestamp() AND NOT dst.warmup
                        AND a.required_role=ANY(dst.roles)
                        AND EXISTS (
                            SELECT 1 FROM raddle_cluster_agents leader
                            JOIN raddle_cluster_members m ON m.namespace=leader.namespace AND m.instance=leader.owner
                            WHERE leader.namespace=a.namespace AND leader.name='_leader'
                                AND leader.owner=$5 AND leader.epoch=$6
                                AND leader.lease_until>clock_timestamp() AND m.expires_at>clock_timestamp()
                        )
                 ), moved AS (
                    UPDATE raddle_cluster_agents SET owner=$7,epoch=epoch+1,
                        lease_until=clock_timestamp()+$8::bigint*interval '1 millisecond'
                    WHERE namespace=$1 AND name IN (SELECT name FROM matched) AND $9
                    RETURNING epoch
                 ) SELECT EXISTS(SELECT 1 FROM matched), (SELECT epoch FROM moved)",
            )
            .bind(&source.namespace)
            .bind(&source.agent)
            .bind(source.owner)
            .bind(source.epoch)
            .bind(leadership.owner)
            .bind(leadership.epoch)
            .bind(destination.instance)
            .bind(milliseconds(self.options.lease_ttl, 7_200_000)?)
            .bind(transfer)
            .fetch_one(&mut *tx)
            .await?;
            if !eligible {
                return Err(ClusterError::StaleLease);
            }
            tx.commit().await?;
            Ok(epoch)
        })
        .await
    }

    async fn change_lease(&self, lease: &Lease, release: bool) -> Result<(), ClusterError> {
        self.lease_namespace(lease)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            if release {
                self.live_member(&mut tx, lease.owner).await.map_err(|error| match error { ClusterError::DeadMember => ClusterError::StaleLease, other => other })?;
            } else {
                // Renewal must coexist with sibling handlers' member KEY SHARE
                // locks. The agent row below still serializes this exact lease.
                sqlx::query("SELECT 1 FROM raddle_cluster_members WHERE namespace=$1 AND instance=$2 AND expires_at>clock_timestamp() FOR NO KEY UPDATE")
                    .bind(&lease.namespace).bind(lease.owner)
                    .fetch_optional(&mut *tx).await?.ok_or(ClusterError::StaleLease)?;
            }
            self.lock_agent_row(&mut tx, &lease.agent).await?;
            let changed = sqlx::query("UPDATE raddle_cluster_agents a SET owner=CASE WHEN $5 THEN NULL ELSE owner END,lease_until=CASE WHEN $5 THEN NULL ELSE clock_timestamp()+$6::bigint*interval '1 millisecond' END WHERE namespace=$1 AND name=$2 AND owner=$3 AND epoch=$4 AND lease_until>clock_timestamp() AND EXISTS(SELECT 1 FROM raddle_cluster_members m WHERE m.namespace=a.namespace AND m.instance=$3 AND m.expires_at>clock_timestamp())")
                .bind(&lease.namespace).bind(&lease.agent).bind(lease.owner).bind(lease.epoch).bind(release).bind(milliseconds(self.options.lease_ttl, 7_200_000)?).execute(&mut *tx).await?;
            if changed.rows_affected()!=1 { return Err(ClusterError::StaleLease); }
            tx.commit().await?;
            Ok(())
        }).await
    }

    /// Gracefully releases this live node's agents, removes its membership and
    /// records its departure in one transaction. No task is stopped. Assignment
    /// epochs remain retained.
    pub async fn leave(&self, node: &Node) -> Result<(), ClusterError> {
        self.node_namespace(node)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            self.live_member(&mut tx, node.instance).await?;
            sqlx::query("UPDATE raddle_cluster_agents SET owner=NULL,lease_until=NULL WHERE namespace=$1 AND owner=$2")
                .bind(&node.namespace).bind(node.instance).execute(&mut *tx).await?;
            // Missing placements cannot fire the normal authority trigger.
            // Release only this live incarnation, retaining logical pins.
            sqlx::query(
                "UPDATE raddle_cluster_agent_authority a SET owner=NULL,lease_until=NULL
                 WHERE a.namespace=$1 AND a.owner=$2 AND NOT EXISTS (
                    SELECT 1 FROM raddle_cluster_agents p WHERE p.namespace=a.namespace AND p.name=a.name
                 )",
            )
                .bind(&node.namespace).bind(node.instance).execute(&mut *tx).await?;
            sqlx::query(
                "WITH member AS (
                     DELETE FROM raddle_cluster_members WHERE namespace=$1 AND instance=$2
                     RETURNING namespace,instance,label
                 )
                 INSERT INTO raddle_cluster_node_events(namespace,instance,label,kind,recorded_at)
                 SELECT namespace,instance,label,'departed',clock_timestamp() FROM member",
            )
                .bind(&node.namespace).bind(node.instance).execute(&mut *tx).await?;
            self.reconnect_agents(&mut tx).await?;
            tx.commit().await?;
            Ok(())
        }).await
    }

    /// Removes at most 1024 expired members. Agents become eligible immediately
    /// when their member expires, unless paused, even without this maintenance call.
    /// Namespaces with the stale-node policy must use [`StaleNodeObserver::tick`].
    pub async fn expire_dead(&self, limit: u32) -> Result<u64, ClusterError> {
        page(limit, 1024)?;
        if self.options.stale_after.is_some() {
            return Err(ClusterError::Invalid("use the stale-node observer"));
        }
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            let changed = sqlx::query("WITH expired AS (SELECT instance FROM raddle_cluster_members WHERE namespace=$1 AND expires_at<=clock_timestamp() ORDER BY instance LIMIT $2) DELETE FROM raddle_cluster_members m USING expired e WHERE m.namespace=$1 AND m.instance=e.instance")
                .bind(&self.options.namespace).bind(i64::from(limit)).execute(&mut *tx).await?;
            tx.commit().await?;
            Ok(changed.rows_affected())
        }).await
    }

    /// Reads a bounded live-membership snapshot, ordered by incarnation UUID.
    /// Diagnostic reads are not ownership checks or fencing capabilities.
    pub async fn members(&self, limit: u32) -> Result<Vec<Member>, ClusterError> {
        page(limit, 1024)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            let rows = sqlx::query("SELECT instance,label,roles,registered_at,heartbeat_at,expires_at,warmup FROM raddle_cluster_members WHERE namespace=$1 AND expires_at>clock_timestamp() ORDER BY instance LIMIT $2")
                .bind(&self.options.namespace).bind(i64::from(limit)).fetch_all(&mut *tx).await?;
            let members = rows.into_iter().map(|row| {
                let mode = if row.try_get("warmup")? {
                    MemberMode::Warmup
                } else {
                    MemberMode::Serving
                };
                Ok(Member {
                    instance: row.try_get("instance")?,
                    label: row.try_get("label")?,
                    roles: row.try_get("roles")?,
                    mode,
                    registered_at: row.try_get("registered_at")?,
                    heartbeat_at: row.try_get("heartbeat_at")?,
                    expires_at: row.try_get("expires_at")?,
                })
            }).collect::<Result<Vec<_>, sqlx::Error>>()?;
            tx.commit().await?;
            Ok(members)
        }).await
    }

    /// Reads the most recent 1–1024 requested events in this namespace, ordered
    /// by descending insertion sequence, not timestamp. History survives
    /// membership removal. Heartbeats and expiry do not emit events.
    pub async fn recent_node_events(&self, limit: u32) -> Result<Vec<NodeEvent>, ClusterError> {
        page(limit, 1024)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            let events = sqlx::query_as(
                "SELECT namespace,instance,label,kind,recorded_at FROM raddle_cluster_node_events
                 WHERE namespace=$1 ORDER BY id DESC LIMIT $2",
            )
            .bind(&self.options.namespace)
            .bind(i64::from(limit))
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(events)
        })
        .await
    }

    /// Removes one bounded page of the oldest history for this namespace,
    /// keeping at least `retain` events. Zero retain disables cleanup.
    /// Membership, assignments and histories of peers are unaffected.
    pub async fn prune_old_node_events(
        &self,
        retain: u32,
        limit: u32,
    ) -> Result<u64, ClusterError> {
        self.prune_event_page(retain, limit, None).await
    }

    /// Applies the same count floor and namespace lock as [`Self::prune_old_node_events`].
    /// Only events strictly older than `age` on PostgreSQL's clock qualify.
    /// Supply a positive whole number of microseconds. Zero retain disables cleanup.
    pub async fn prune_node_events_older_than(
        &self,
        age: Duration,
        retain: u32,
        limit: u32,
    ) -> Result<u64, ClusterError> {
        let interval =
            crate::store::retention_interval(age).ok_or(ClusterError::Invalid("retention age"))?;
        self.prune_event_page(retain, limit, Some(interval)).await
    }

    async fn prune_event_page(
        &self,
        retain: u32,
        limit: u32,
        age: Option<sqlx::postgres::types::PgInterval>,
    ) -> Result<u64, ClusterError> {
        if retain == 0 {
            return Ok(0);
        }
        page(limit, 1024)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            let removed = sqlx::query(
                "WITH oldest AS (
                    SELECT id FROM raddle_cluster_node_events
                    WHERE namespace=$1 AND id<(
                        SELECT id FROM raddle_cluster_node_events
                        WHERE namespace=$1 ORDER BY id DESC LIMIT 1 OFFSET $2
                    )
                    AND ($4::interval IS NULL OR recorded_at < statement_timestamp() - $4)
                    ORDER BY id LIMIT $3
                 )
                 DELETE FROM raddle_cluster_node_events e USING oldest o
                 WHERE e.namespace=$1 AND e.id=o.id",
            )
            .bind(&self.options.namespace)
            .bind(i64::from(retain) - 1)
            .bind(i64::from(limit))
            .bind(age)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            tx.commit().await?;
            Ok(removed)
        })
        .await
    }

    /// Reads at most 256 assignments, including persistent released tombstones.
    pub async fn assignments(&self, limit: u32) -> Result<Vec<Assignment>, ClusterError> {
        Ok(self
            .assignments_with_pins(limit)
            .await?
            .into_iter()
            .map(|(assignment, _)| assignment)
            .collect())
    }

    /// Reads the same bounded assignment page with each agent's stable pin,
    /// if any. These are observations; authorization is checked when claiming.
    pub async fn assignments_with_pins(
        &self,
        limit: u32,
    ) -> Result<Vec<(Assignment, Option<AgentPin>)>, ClusterError> {
        page(limit, 256)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            let rows = sqlx::query(
                "SELECT a.name,a.required_role,a.owner,a.epoch,a.lease_until,
                        (a.lease_until>clock_timestamp() AND m.expires_at>clock_timestamp()) IS TRUE AS live,
                        a.pinned_node,p.instance AS pinned_instance
                 FROM raddle_cluster_agents a
                 LEFT JOIN raddle_cluster_members m ON m.namespace=a.namespace AND m.instance=a.owner
                 LEFT JOIN raddle_cluster_members p ON p.namespace=a.namespace
                     AND p.instance=a.pinned_owner AND p.expires_at>clock_timestamp()
                 WHERE a.namespace=$1 ORDER BY a.name LIMIT $2",
            )
            .bind(&self.options.namespace)
            .bind(i64::from(limit))
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            rows.into_iter()
                .map(|row| {
                    let assignment = Assignment {
                        agent: row.try_get("name")?,
                        required_role: row.try_get("required_role")?,
                        owner: row.try_get("owner")?,
                        epoch: row.try_get("epoch")?,
                        lease_until: row.try_get("lease_until")?,
                        live: row.try_get("live")?,
                    };
                    let logical_node: Option<Uuid> = row.try_get("pinned_node")?;
                    let instance = row.try_get("pinned_instance")?;
                    let pin = logical_node.map(|logical_node| AgentPin {
                        logical_node,
                        instance,
                    });
                    Ok((assignment, pin))
                })
                .collect::<Result<_, sqlx::Error>>()
                .map_err(ClusterError::from)
        })
        .await
    }

    async fn bounded<T>(
        &self,
        future: impl Future<Output = Result<T, ClusterError>>,
    ) -> Result<T, ClusterError> {
        tokio::time::timeout(self.options.operation_timeout, future)
            .await
            .map_err(|_| ClusterError::Timeout)?
    }

    async fn deadlines(&self, connection: &mut PgConnection) -> Result<(), ClusterError> {
        // Server deadlines outlive cancellation of the Rust future. LOCAL avoids
        // contaminating application pool connections after commit or rollback.
        let timeout = format!("{}ms", self.options.operation_timeout.as_millis());
        sqlx::query("SELECT set_config('statement_timeout',$1,true),set_config('lock_timeout',$1,true),set_config('idle_in_transaction_session_timeout',$1,true)")
            .bind(timeout).execute(connection).await?;
        Ok(())
    }

    async fn lock(
        &self,
        connection: &mut PgConnection,
        fail_fast: bool,
    ) -> Result<(), ClusterError> {
        let query = if fail_fast {
            "SELECT configuration FROM raddle_cluster_namespaces WHERE namespace=$1 FOR UPDATE NOWAIT"
        } else {
            "SELECT configuration FROM raddle_cluster_namespaces WHERE namespace=$1 FOR UPDATE"
        };
        let config: Option<Value> = sqlx::query_scalar(query)
            .bind(&self.options.namespace)
            .fetch_optional(&mut *connection)
            .await?;
        if config.as_ref() != Some(&self.options.configuration()) {
            return Err(ClusterError::ConfigurationConflict);
        }
        // A tuple-version write also fences Repeatable Read snapshots. Without
        // it a stale scope could lock the root yet read pre-takeover agent data.
        sqlx::query(
            "UPDATE raddle_cluster_namespaces SET configuration=configuration WHERE namespace=$1",
        )
        .bind(&self.options.namespace)
        .execute(connection)
        .await?;
        Ok(())
    }

    async fn live_member(
        &self,
        connection: &mut PgConnection,
        instance: Uuid,
    ) -> Result<Vec<String>, ClusterError> {
        sqlx::query_scalar("SELECT roles FROM raddle_cluster_members WHERE namespace=$1 AND instance=$2 AND expires_at>clock_timestamp() FOR UPDATE")
            .bind(&self.options.namespace).bind(instance).fetch_optional(connection).await?.ok_or(ClusterError::DeadMember)
    }

    fn node_namespace(&self, node: &Node) -> Result<(), ClusterError> {
        if node.namespace != self.options.namespace {
            return Err(ClusterError::DeadMember);
        }
        Ok(())
    }

    pub(crate) fn namespace_for(&self, node: &Node) -> Result<&str, ClusterError> {
        self.node_namespace(node)?;
        Ok(&self.options.namespace)
    }

    pub(crate) fn verify_leadership_token(
        &self,
        node: &Node,
        lease: &Lease,
    ) -> Result<(), ClusterError> {
        self.node_namespace(node)?;
        self.lease_namespace(lease)?;
        if lease.agent != LEADER_AGENT || lease.owner != node.instance {
            return Err(ClusterError::StaleLease);
        }
        Ok(())
    }

    fn lease_namespace(&self, lease: &Lease) -> Result<(), ClusterError> {
        if lease.namespace != self.options.namespace {
            return Err(ClusterError::StaleLease);
        }
        Ok(())
    }

    pub(crate) async fn fence(
        &self,
        connection: &mut PgConnection,
        lease: &Lease,
        fail_fast: bool,
    ) -> Result<(), ClusterError> {
        self.bounded(async {
            self.lease_namespace(lease)?;
            self.deadlines(connection).await?;
            self.lock(connection, fail_fast).await?;
            self.require_locked_lease(connection, lease).await
        })
        .await
    }

    // A shard transaction can hold this row without the namespace lock. Wait
    // here, before testing any time-sensitive predicates for a control write.
    async fn lock_agent_row(
        &self,
        connection: &mut PgConnection,
        agent: &str,
    ) -> Result<(), ClusterError> {
        sqlx::query(
            "SELECT 1 FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2 FOR NO KEY UPDATE",
        )
        .bind(&self.options.namespace)
        .bind(agent)
        .fetch_optional(connection)
        .await?;
        Ok(())
    }

    /// Only for fresh, provider-owned READ COMMITTED transactions.
    pub(crate) async fn fence_shard(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        lease: &Lease,
    ) -> Result<(), ClusterError> {
        self.bounded(async {
            self.lease_namespace(lease)?;
            self.deadlines(tx).await?;
            // The persisted configuration is immutable. A plain read avoids
            // contending with the namespace version write used by control.
            let config: Option<Value> = sqlx::query_scalar(
                "SELECT configuration FROM raddle_cluster_namespaces WHERE namespace=$1",
            )
            .bind(&lease.namespace)
            .fetch_optional(&mut **tx)
            .await?;
            if config.as_ref() != Some(&self.options.configuration()) {
                return Err(ClusterError::ConfigurationConflict);
            }
            // Match the member-before-agent order of control operations, and
            // fail fast on a conflicting change. KEY SHARE prevents removal
            // of the incarnation but permits non-key heartbeat updates.
            let member: Option<i32> = sqlx::query_scalar(
                "SELECT 1 FROM raddle_cluster_members
                 WHERE namespace=$1 AND instance=$2 FOR KEY SHARE NOWAIT",
            )
            .bind(&lease.namespace)
            .bind(lease.owner)
            .fetch_optional(&mut **tx)
            .await?;
            if member.is_none() {
                return Err(ClusterError::StaleLease);
            }
            // SHARE conflicts with owner/epoch, pause and deadline writes, even
            // though those writes do not change the assignment's primary key.
            let agent: Option<i32> = sqlx::query_scalar(
                "SELECT 1 FROM raddle_cluster_agents
                 WHERE namespace=$1 AND name=$2 AND owner=$3 AND epoch=$4 AND NOT paused
                 FOR SHARE NOWAIT",
            )
            .bind(&lease.namespace)
            .bind(&lease.agent)
            .bind(lease.owner)
            .bind(lease.epoch)
            .fetch_optional(&mut **tx)
            .await?;
            if agent.is_none() {
                return Err(ClusterError::StaleLease);
            }
            // Check the database clock after obtaining both locks. As with
            // the namespace fence, expiry allows takeover only after commit
            // or rollback releases the conflicting assignment lock.
            let live: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM raddle_cluster_agents a
                     JOIN raddle_cluster_members m ON m.namespace=a.namespace AND m.instance=a.owner
                     WHERE a.namespace=$1 AND a.name=$2 AND a.lease_until>clock_timestamp()
                       AND m.expires_at>clock_timestamp()
                 )",
            )
            .bind(&lease.namespace)
            .bind(&lease.agent)
            .fetch_one(&mut **tx)
            .await?;
            if !live {
                return Err(ClusterError::StaleLease);
            }
            Ok(())
        })
        .await
    }

    // The caller already holds the namespace lock in this transaction.
    async fn require_locked_lease(
        &self,
        connection: &mut PgConnection,
        lease: &Lease,
    ) -> Result<(), ClusterError> {
        self.live_member(connection, lease.owner)
            .await
            .map_err(|error| match error {
                ClusterError::DeadMember => ClusterError::StaleLease,
                other => other,
            })?;
        self.lock_agent_row(connection, &lease.agent).await?;
        self.recheck_locked_lease(connection, lease).await
    }

    // Both the member and assignment are locked. Check both deadlines last.
    async fn recheck_locked_lease(
        &self,
        connection: &mut PgConnection,
        lease: &Lease,
    ) -> Result<(), ClusterError> {
        let epoch: Option<i64> = sqlx::query_scalar(
            "SELECT epoch FROM raddle_cluster_agents a
             WHERE namespace=$1 AND name=$2 AND owner=$3 AND epoch=$4 AND lease_until>clock_timestamp()
               AND EXISTS(SELECT 1 FROM raddle_cluster_members m
                 WHERE m.namespace=a.namespace AND m.instance=$3 AND m.expires_at>clock_timestamp())",
        )
        .bind(&lease.namespace)
        .bind(&lease.agent)
        .bind(lease.owner)
        .bind(lease.epoch)
        .fetch_optional(connection)
        .await?;
        epoch.map(|_| ()).ok_or(ClusterError::StaleLease)
    }
}

impl Scope<'_> {
    /// Fence a short exclusive admission, failing immediately with SQLSTATE
    /// `55P03` on a conflicting namespace, member or assignment row lock.
    /// Roll back and retry in a fresh scope after contention. In particular,
    /// never wait for a same-slot retry from inside the running handler.
    ///
    /// A pre-pull check must end before broker I/O. It cannot authorize a later
    /// write: [`Self::stage_received_exclusive`] repeats this check and holds
    /// the fence through the custody transaction. Do not hold it over a handler.
    pub async fn enforce_exclusive_admission(
        &mut self,
        cluster: &Cluster,
        lease: &Lease,
        destination: &str,
    ) -> Result<(), ClusterError> {
        let mut validation = Validation {
            scope: self,
            accepted: false,
        };
        let connection = validation.scope.connection();
        let result = cluster
            .bounded(async {
                cluster.lease_namespace(lease)?;
                if lease.agent != exclusive_inbox_agent(destination)? {
                    return Err(ClusterError::StaleLease);
                }
                cluster.deadlines(connection).await?;
                // Keep the namespace version write for enrolled RR/serializable
                // snapshots. Unlike control writes, never wait behind dispatch.
                cluster.lock(connection, true).await?;
                // Protect member fields and deletion while allowing the KEY SHARE
                // of a sibling handler running on the same registration.
                sqlx::query(
                    "SELECT 1 FROM raddle_cluster_members
                         WHERE namespace=$1 AND instance=$2 FOR NO KEY UPDATE NOWAIT",
                )
                .bind(&lease.namespace)
                .bind(lease.owner)
                .fetch_optional(&mut *connection)
                .await?
                .ok_or(ClusterError::StaleLease)?;
                sqlx::query(
                    "SELECT 1 FROM raddle_cluster_agents
                         WHERE namespace=$1 AND name=$2 AND owner=$3 AND epoch=$4 AND NOT paused
                         FOR NO KEY UPDATE NOWAIT",
                )
                .bind(&lease.namespace)
                .bind(&lease.agent)
                .bind(lease.owner)
                .bind(lease.epoch)
                .fetch_optional(&mut *connection)
                .await?
                .ok_or(ClusterError::StaleLease)?;
                cluster.recheck_locked_lease(connection, lease).await
            })
            .await;
        validation.accepted = result.is_ok();
        result
    }

    /// Validates a private lease capability and holds its database fence until
    /// this SAME scope commits or rolls back. Call before touching business rows.
    /// A failed validation poisons the scope, including caller-side timeouts.
    /// Namespace contention fails fast (`55P03`); retry the entire transaction.
    ///
    /// The namespace lock serializes all its agents and membership mutations.
    /// Keep work short: LOCAL statement, lock and idle-transaction deadlines are
    /// set to the coordinator's operation budget for the rest of this scope.
    /// Takeover may occur after the lease deadline but never before this fence's
    /// transaction ends. External actions are not protected by this database lock.
    pub async fn enforce_agent(
        &mut self,
        cluster: &Cluster,
        lease: &Lease,
    ) -> Result<(), ClusterError> {
        self.enforce_agent_from(cluster, lease, None).await
    }

    /// Fences a command's active owner and validates its authenticated sender
    /// under the same namespace lock and in the same transaction.
    pub async fn enforce_agent_command(
        &mut self,
        cluster: &Cluster,
        lease: &Lease,
        sender: Uuid,
    ) -> Result<(), ClusterError> {
        self.enforce_agent_from(cluster, lease, Some(sender)).await
    }

    async fn enforce_agent_from(
        &mut self,
        cluster: &Cluster,
        lease: &Lease,
        sender: Option<Uuid>,
    ) -> Result<(), ClusterError> {
        // Drop also poisons the scope when the caller cancels this future while
        // PostgreSQL is processing a statement. Partial validation is never success.
        let mut validation = Validation {
            scope: self,
            accepted: false,
        };
        let connection = validation.scope.connection();
        let result = async {
            cluster.fence(connection, lease, true).await?;
            if let Some(sender) = sender.filter(|sender| *sender != lease.owner) {
                cluster.live_member(connection, sender).await?;
            }
            Ok(())
        }
        .await;
        validation.accepted = result.is_ok();
        result
    }

    /// Alias for [`Scope::enforce_agent`]; validation holds the same transaction fence.
    pub async fn validate_lease(
        &mut self,
        cluster: &Cluster,
        lease: &Lease,
    ) -> Result<(), ClusterError> {
        self.enforce_agent(cluster, lease).await
    }
}

struct Validation<'scope, 'connection> {
    scope: &'scope mut Scope<'connection>,
    accepted: bool,
}

impl Drop for Validation<'_, '_> {
    fn drop(&mut self) {
        if !self.accepted {
            self.scope.mark_rollback_only();
        }
    }
}

fn identifier(value: &str) -> Result<(), ClusterError> {
    if value.is_empty()
        || value.len() > 64
        || !value.as_bytes()[0].is_ascii_lowercase()
        || !value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-' | b'.')
        })
    {
        return Err(ClusterError::Invalid("identifier"));
    }
    Ok(())
}

fn milliseconds(duration: Duration, maximum: u64) -> Result<i64, ClusterError> {
    if !duration.subsec_nanos().is_multiple_of(1_000_000)
        || duration < Duration::from_millis(1)
        || duration > Duration::from_millis(maximum)
    {
        return Err(ClusterError::Invalid("duration"));
    }
    Ok(duration.as_millis() as i64)
}

fn page(limit: u32, maximum: u32) -> Result<(), ClusterError> {
    if !(1..=maximum).contains(&limit) {
        return Err(ClusterError::Invalid("page size"));
    }
    Ok(())
}
