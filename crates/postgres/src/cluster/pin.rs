use uuid::Uuid;

use super::{Cluster, ClusterError, LEADER_AGENT, Lease};

/// A stable assignment pin and its observed eligible incarnation, if live.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AgentPin {
    /// The logical node UUID, retained while the node is offline.
    pub logical_node: Uuid,
    /// The current live incarnation eligible to claim the agent, if any.
    pub instance: Option<Uuid>,
}

impl Cluster {
    /// Sets or removes an ordinary agent's restriction to an identified node.
    /// The current leader must hold authority. A pin to an offline node keeps
    /// the agent unassigned until that identity returns with a new incarnation.
    ///
    /// A live assignment to another incarnation must be drained before
    /// changing the pin. Removing a pin does not change a live lease or pause.
    pub async fn set_agent_pin(
        &self,
        leadership: &Lease,
        agent: &str,
        logical_node: Option<Uuid>,
    ) -> Result<(), ClusterError> {
        let role = self.pin_role(agent)?;
        self.lease_namespace(leadership)?;
        if leadership.agent != LEADER_AGENT {
            return Err(ClusterError::Invalid("leadership lease required"));
        }
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            self.require_locked_lease(&mut tx, leadership).await?;

            let namespace = &self.options.namespace;
            let pinned_owner = if let Some(logical_node) = logical_node {
                let target = sqlx::query_scalar::<_, Option<Uuid>>(
                    "SELECT m.instance FROM raddle_cluster_node_profiles p
                     LEFT JOIN raddle_cluster_members m ON m.namespace=p.namespace
                         AND m.node_id=p.node_id AND m.expires_at>clock_timestamp()
                     WHERE p.namespace=$1 AND p.node_id=$2 AND $3=ANY(p.roles)",
                )
                .bind(namespace)
                .bind(logical_node)
                .bind(role)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(ClusterError::Invalid(
                    "unregistered or ineligible pin target",
                ))?;
                let current: Option<Uuid> = sqlx::query_scalar(
                    "SELECT a.owner FROM raddle_cluster_agents a
                     JOIN raddle_cluster_members m ON m.namespace=a.namespace AND m.instance=a.owner
                     WHERE a.namespace=$1 AND a.name=$2 AND a.lease_until>clock_timestamp()
                         AND m.expires_at>clock_timestamp()",
                )
                .bind(namespace)
                .bind(agent)
                .fetch_optional(&mut *tx)
                .await?;
                if current.is_some() && current != target {
                    return Err(ClusterError::AgentPinBusy);
                }
                target
            } else {
                None
            };
            let changed = sqlx::query(
                "UPDATE raddle_cluster_agents SET pinned_node=$3,pinned_owner=$4,
                    owner=CASE WHEN $3 IS NULL OR owner=$4 THEN owner END,
                    lease_until=CASE WHEN $3 IS NULL OR owner=$4 THEN lease_until END
                 WHERE namespace=$1 AND name=$2",
            )
            .bind(namespace)
            .bind(agent)
            .bind(logical_node)
            .bind(pinned_owner)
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

    /// Reads the stable pin target, if configured. This is not a lease.
    pub async fn agent_pin(&self, agent: &str) -> Result<Option<Uuid>, ClusterError> {
        self.pin_role(agent)?;
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            let target = sqlx::query_scalar(
                "SELECT pinned_node FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2",
            )
            .bind(&self.options.namespace)
            .bind(agent)
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(target)
        })
        .await
    }

    fn pin_role(&self, agent: &str) -> Result<&str, ClusterError> {
        self.options
            .agents
            .get(agent)
            .filter(|_| agent != LEADER_AGENT)
            .map(String::as_str)
            .ok_or(ClusterError::Invalid(
                "pin requires a configured ordinary agent",
            ))
    }
}
