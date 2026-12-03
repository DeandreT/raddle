use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{Cluster, ClusterError, LEADER_AGENT, Node, milliseconds};

/// An explicitly ticked health check belonging to one registered incarnation.
/// Keep one observer per node across ticks. A new observer starts with no
/// observations, and observers never combine their evidence.
pub struct StaleNodeObserver {
    cluster: Cluster,
    node: Node,
    stale_ms: i64,
    observed: BTreeMap<Uuid, DateTime<Utc>>,
}

impl Cluster {
    /// Creates an observer in a namespace opted into the stale-node policy.
    /// The supplied node must still be live on each call to `tick`.
    pub fn stale_node_observer(&self, node: &Node) -> Result<StaleNodeObserver, ClusterError> {
        self.node_namespace(node)?;
        let stale_after = self
            .options
            .stale_after
            .ok_or(ClusterError::Invalid("stale-node policy is disabled"))?;
        Ok(StaleNodeObserver {
            cluster: self.clone(),
            node: node.clone(),
            stale_ms: milliseconds(stale_after, 7_200_000)?,
            observed: BTreeMap::new(),
        })
    }
}

impl StaleNodeObserver {
    /// Samples up to 1024 stale peers in expiry order. Removes and reports
    /// only expired peers with the same stale heartbeat on two consecutive
    /// successful ticks. A renewed heartbeat breaks the streak.
    ///
    /// The recorded `_leader` owner is protected even after its lease lapses.
    /// Fenced acquisition replaces the owner, and explicit release clears it.
    /// This operation does not renew membership, change assignments, or recover
    /// messages.
    pub async fn tick(&mut self) -> Result<Vec<Uuid>, ClusterError> {
        let cluster = &self.cluster;
        let (sample, removed) = cluster
            .bounded(async {
                let mut tx = cluster.pool.begin().await?;
                cluster.deadlines(&mut tx).await?;
                cluster.lock(&mut tx, false).await?;
                cluster.live_member(&mut tx, self.node.instance).await?;

                // Use the recorded owner, including during the gap before a
                // successor acquires the lapsed lease. The namespace fence
                // keeps heartbeat, release and takeover out of this decision.
                let sample: Vec<(Uuid, DateTime<Utc>, bool)> = sqlx::query_as(
                    "WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS now)
                     SELECT m.instance, m.heartbeat_at,
                            m.expires_at <= instant.now AND NOT EXISTS (
                                SELECT 1 FROM raddle_cluster_agents a
                                WHERE a.namespace = m.namespace AND a.name = $4
                                  AND a.owner = m.instance
                            )
                     FROM raddle_cluster_members m CROSS JOIN instant
                     WHERE m.namespace = $1 AND m.instance <> $2
                       AND m.heartbeat_at < instant.now - $3::bigint * interval '1 millisecond'
                     ORDER BY m.expires_at, m.instance LIMIT 1024",
                )
                .bind(&self.node.namespace)
                .bind(self.node.instance)
                .bind(self.stale_ms)
                .bind(LEADER_AGENT)
                .fetch_all(&mut *tx)
                .await?;

                let eligible: Vec<Uuid> = sample
                    .iter()
                    .filter(|(id, heartbeat, removable)| {
                        *removable && self.observed.get(id) == Some(heartbeat)
                    })
                    .map(|(id, _, _)| *id)
                    .collect();
                let removed = if eligible.is_empty() {
                    Vec::new()
                } else {
                    sqlx::query_scalar(
                        "DELETE FROM raddle_cluster_members
                         WHERE namespace = $1 AND instance = ANY($2) RETURNING instance",
                    )
                    .bind(&self.node.namespace)
                    .bind(&eligible)
                    .fetch_all(&mut *tx)
                    .await?
                };
                tx.commit().await?;
                Ok((sample, removed))
            })
            .await?;

        self.observed = sample
            .into_iter()
            .map(|(id, heartbeat, _)| (id, heartbeat))
            .collect();
        for id in &removed {
            self.observed.remove(id);
        }
        Ok(removed)
    }
}
