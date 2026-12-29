//! Short transactions between independent, caller-driven placement passes.
use super::*;

/// A database observation, never a lease or proof of provider attachment.
#[derive(Clone, Debug)]
pub struct ListenerMove {
    plan: Uuid,
    leader: Lease,
    source: Lease,
    destination: Node,
    phase: MovePhase,
}

/// Progress through the two participating hosts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
pub enum MovePhase {
    /// The leader selected the destination.
    Offered,
    /// The destination has reserved its local mailbox.
    Reserved,
    /// The source confirmed successful joined withdrawal.
    Joined,
}

impl ListenerMove {
    /// The ordinary agent to move.
    pub fn agent(&self) -> &str {
        self.source.agent()
    }

    /// Compare attempts, including replans involving the same two members.
    pub fn same_plan(&self, other: &Self) -> bool {
        self.plan == other.plan
    }

    /// The phase at the time of observation.
    pub fn phase(&self) -> MovePhase {
        self.phase
    }

    /// Whether this registration is the selected destination.
    pub fn incoming(&self, node: &Node) -> bool {
        node.namespace == self.destination.namespace && node.instance == self.destination.instance
    }

    /// Whether the issued source lease matches this plan.
    pub fn matches_source(&self, lease: &Lease) -> bool {
        self.source.namespace == lease.namespace
            && self.source.agent == lease.agent
            && self.source.owner == lease.owner
            && self.source.epoch == lease.epoch
    }
}

pub(super) enum Step<'a> {
    Offer(i64),
    Reserve(&'a ListenerMove),
    Check(&'a ListenerMove),
    Join(&'a ListenerMove),
    Take(&'a ListenerMove),
}

impl Step<'_> {
    // All adjustments roll back if the shared relocation predicate fails.
    pub(super) async fn apply(
        self,
        tx: &mut PgConnection,
        leader: &Lease,
        source: &Lease,
        target: &Node,
    ) -> Result<(), ClusterError> {
        let result = match self {
            // Under the namespace lock, don't spend the same surplus or
            // destination capacity twice. Same-agent redirects use the
            // conflict predicate below, including a departed reservation.
            Self::Offer(ttl) => sqlx::query(
                "INSERT INTO raddle_listener_moves AS m
                 (namespace,name,plan,leader,leader_epoch,source,source_epoch,destination,expires_at,phase)
                 SELECT $1,$2,$3,$4,$5,$6,$7,$8,clock_timestamp()+$9::bigint*interval '1 millisecond','offered'
                 WHERE NOT EXISTS (
                    SELECT 1 FROM raddle_listener_moves p
                    JOIN raddle_cluster_agents a USING(namespace,name)
                    JOIN raddle_cluster_members s ON s.namespace=p.namespace AND s.instance=p.source
                    JOIN raddle_cluster_members d ON d.namespace=p.namespace AND d.instance=p.destination
                    WHERE p.namespace=$1 AND p.name<>$2 AND p.leader=$4 AND p.leader_epoch=$5
                      AND (p.source=$6 OR p.destination=$8)
                      AND a.owner=p.source AND a.epoch=p.source_epoch AND NOT a.paused
                      AND least(p.expires_at,a.lease_until,s.expires_at,d.expires_at)>clock_timestamp())
                 ON CONFLICT (namespace,name) DO UPDATE SET
                    plan=excluded.plan,leader=excluded.leader,leader_epoch=excluded.leader_epoch,
                    source=excluded.source,source_epoch=excluded.source_epoch,destination=excluded.destination,
                    expires_at=excluded.expires_at,phase=excluded.phase
                 WHERE m.expires_at<=clock_timestamp() OR m.leader_epoch<>excluded.leader_epoch
                    OR m.source_epoch<>excluded.source_epoch
                    OR (m.phase<>'joined' AND NOT EXISTS (
                        SELECT 1 FROM raddle_cluster_members d
                        WHERE d.namespace=m.namespace AND d.instance=m.destination
                          AND d.expires_at>clock_timestamp()))")
                .bind(source.namespace()).bind(source.agent()).bind(Uuid::new_v4())
                .bind(leader.owner()).bind(leader.epoch()).bind(source.owner()).bind(source.epoch())
                .bind(target.instance()).bind(ttl).execute(tx).await?,
            Self::Take(plan) => sqlx::query(
                "DELETE FROM raddle_listener_moves WHERE namespace=$1 AND name=$2 AND plan=$3
                 AND expires_at>clock_timestamp() AND phase='joined'")
                .bind(source.namespace()).bind(source.agent()).bind(plan.plan).execute(tx).await?,
            step => {
                let (plan, from, to) = match step {
                    Self::Reserve(p) => (p, MovePhase::Offered, MovePhase::Reserved),
                    Self::Check(p) => (p, MovePhase::Reserved, MovePhase::Reserved),
                    Self::Join(p) => (p, MovePhase::Reserved, MovePhase::Joined),
                    _ => unreachable!(),
                };
                sqlx::query("UPDATE raddle_listener_moves SET phase=$5
                    WHERE namespace=$1 AND name=$2 AND plan=$3 AND phase=$4 AND expires_at>clock_timestamp()")
                    .bind(source.namespace()).bind(source.agent()).bind(plan.plan)
                    .bind(from).bind(to).execute(tx).await?
            }
        };
        if result.rows_affected() != 1 {
            return Err(ClusterError::StaleLease);
        }
        Ok(())
    }
}

impl Cluster {
    /// Offer a bounded move. The observation selects an exact source; only
    /// the current leader can authorize it. No assignment changes here.
    pub async fn offer_listener_move(
        &self,
        leadership: &Lease,
        observed: &Assignment,
        destination: &Member,
        ttl: Duration,
    ) -> Result<(), ClusterError> {
        if !observed.live || self.is_projection_view(&observed.agent) {
            return Err(ClusterError::StaleLease);
        }
        let source = Lease {
            namespace: self.namespace().into(),
            agent: observed.agent.clone(),
            owner: observed.owner.ok_or(ClusterError::StaleLease)?,
            epoch: observed.epoch,
        };
        let target = Node {
            namespace: self.namespace().into(),
            instance: destination.instance,
            mode: destination.mode,
        };
        self.relocate(
            leadership,
            &source,
            &target,
            false,
            Some(Step::Offer(milliseconds(ttl, 3_600_000)?)),
        )
        .await?;
        Ok(())
    }

    /// Read this incarnation's live offers. Discard local reservations absent
    /// from a successful read; all transitions independently recheck authority.
    pub async fn listener_moves(&self, node: &Node) -> Result<Vec<ListenerMove>, ClusterError> {
        self.node_namespace(node)?;
        self.bounded(async {
            let rows = sqlx::query(
                "SELECT p.* FROM raddle_listener_moves p
                 JOIN raddle_cluster_agents a USING(namespace,name)
                 JOIN raddle_cluster_agents l ON l.namespace=p.namespace AND l.name='_leader'
                 JOIN raddle_cluster_members s ON s.namespace=p.namespace AND s.instance=p.source
                 JOIN raddle_cluster_members d ON d.namespace=p.namespace AND d.instance=p.destination
                 JOIN raddle_cluster_members m ON m.namespace=p.namespace AND m.instance=p.leader
                 WHERE p.namespace=$1 AND $2 IN (p.source,p.destination)
                   AND a.owner=p.source AND a.epoch=p.source_epoch AND NOT a.paused
                   AND l.owner=p.leader AND l.epoch=p.leader_epoch
                   AND (a.pinned_node IS NULL OR a.pinned_owner=p.destination)
                   AND least(p.expires_at,a.lease_until,l.lease_until,s.expires_at,d.expires_at,m.expires_at)>clock_timestamp()")
                .bind(self.namespace()).bind(node.instance).fetch_all(&self.pool).await?;
            rows.into_iter().map(|row| {
                let namespace = self.namespace().to_owned();
                Ok(ListenerMove {
                    plan: row.try_get("plan")?,
                    leader: Lease { namespace: namespace.clone(), agent: LEADER_AGENT.into(), owner: row.try_get("leader")?, epoch: row.try_get("leader_epoch")? },
                    source: Lease { namespace: namespace.clone(), agent: row.try_get("name")?, owner: row.try_get("source")?, epoch: row.try_get("source_epoch")? },
                    destination: Node { namespace, instance: row.try_get("destination")?, mode: MemberMode::Serving },
                    phase: row.try_get("phase")?,
                })
            }).collect()
        }).await
    }

    /// Call only while holding the destination's unused START mailbox.
    pub async fn reserve_listener_move(
        &self,
        plan: &ListenerMove,
        node: &Node,
    ) -> Result<(), ClusterError> {
        if !plan.incoming(node) {
            return Err(ClusterError::StaleLease);
        }
        self.relocate(
            &plan.leader,
            &plan.source,
            node,
            false,
            Some(Step::Reserve(plan)),
        )
        .await?;
        Ok(())
    }

    /// Validate immediately before requesting local cooperative withdrawal.
    pub async fn validate_listener_stop(
        &self,
        plan: &ListenerMove,
        lease: &Lease,
    ) -> Result<(), ClusterError> {
        if !plan.matches_source(lease) {
            return Err(ClusterError::StaleLease);
        }
        self.relocate(
            &plan.leader,
            lease,
            &plan.destination,
            false,
            Some(Step::Check(plan)),
        )
        .await?;
        Ok(())
    }

    /// The caller must have observed successful withdrawal and task join for
    /// this exact registration. Timeouts, lease expiry and disconnection do not qualify.
    pub async fn confirm_listener_stop(
        &self,
        plan: &ListenerMove,
        lease: &Lease,
    ) -> Result<(), ClusterError> {
        if !plan.matches_source(lease) {
            return Err(ClusterError::StaleLease);
        }
        self.relocate(
            &plan.leader,
            lease,
            &plan.destination,
            false,
            Some(Step::Join(plan)),
        )
        .await?;
        Ok(())
    }

    /// Consume a joined plan and replace the exact source assignment atomically.
    pub async fn accept_listener_move(
        &self,
        plan: &ListenerMove,
        node: &Node,
    ) -> Result<Lease, ClusterError> {
        if !plan.incoming(node) {
            return Err(ClusterError::StaleLease);
        }
        let epoch = self
            .relocate(
                &plan.leader,
                &plan.source,
                node,
                true,
                Some(Step::Take(plan)),
            )
            .await?
            .ok_or(ClusterError::StaleLease)?;
        Ok(Lease {
            namespace: node.namespace.clone(),
            agent: plan.agent().into(),
            owner: node.instance,
            epoch,
        })
    }
}
