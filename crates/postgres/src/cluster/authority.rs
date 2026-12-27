use super::{Cluster, ClusterError, Lease, PgConnection, milliseconds};

impl Cluster {
    // The caller holds the namespace lock. Only a known vacancy can be
    // reconstructed without first joining a registered task.
    pub(super) async fn reconnect_agents(&self, tx: &mut PgConnection) -> Result<(), ClusterError> {
        let unknown: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM raddle_cluster_namespaces n,
                    LATERAL jsonb_each_text(n.configuration->'agents') spec
                WHERE n.namespace=$1 AND NOT EXISTS (
                    SELECT 1 FROM raddle_cluster_agent_authority a
                    WHERE a.namespace=n.namespace AND a.name=spec.key AND a.required_role=spec.value
                )
             )",
        )
        .bind(self.namespace())
        .fetch_one(&mut *tx)
        .await?;
        if unknown {
            return Err(ClusterError::ConfigurationConflict);
        }
        sqlx::query(
            "INSERT INTO raddle_cluster_agents
                (namespace,name,required_role,epoch,paused,pinned_node,pinned_owner)
             SELECT a.namespace,a.name,a.required_role,a.epoch,a.paused,a.pinned_node,m.instance
             FROM raddle_cluster_agent_authority a
             LEFT JOIN raddle_cluster_members m ON m.namespace=a.namespace
                 AND m.node_id=a.pinned_node AND m.expires_at>clock_timestamp()
                 AND NOT m.warmup AND a.required_role=ANY(m.roles)
             WHERE a.namespace=$1 AND a.owner IS NULL AND NOT EXISTS (
                SELECT 1 FROM raddle_cluster_agents p WHERE p.namespace=a.namespace AND p.name=a.name
             )",
        )
        .bind(self.namespace())
        .execute(tx)
        .await?;
        Ok(())
    }

    /// Checks whether the exact serving registration still owns a live fence
    /// but has lost its placement. This observation alone cannot start work.
    pub async fn can_restore_agent(&self, previous: &Lease) -> Result<bool, ClusterError> {
        Ok(self.lost_agent(previous, false).await?.is_some())
    }

    /// Restores an ordinary placement only after the caller has joined the
    /// obsolete task. Rechecks the retained owner, generation, deadline, pin,
    /// role and membership and issues a strictly newer lease in one transaction.
    pub async fn restore_joined_agent(&self, previous: &Lease) -> Result<Lease, ClusterError> {
        let epoch = self
            .lost_agent(previous, true)
            .await?
            .ok_or(ClusterError::StaleLease)?;
        Ok(Lease {
            epoch,
            ..previous.clone()
        })
    }

    async fn lost_agent(
        &self,
        previous: &Lease,
        restore: bool,
    ) -> Result<Option<i64>, ClusterError> {
        self.lease_namespace(previous)?;
        if !self.has_application_agent(previous.agent())
            || self.is_projection_view(previous.agent())
        {
            return Err(ClusterError::Invalid(
                "expected an ordinary application agent",
            ));
        }
        self.bounded(async {
            let mut tx = self.pool.begin().await?;
            self.deadlines(&mut tx).await?;
            self.lock(&mut tx, false).await?;
            let epoch = sqlx::query_scalar(
                "WITH eligible AS MATERIALIZED (
                    SELECT a.* FROM raddle_cluster_agent_authority a
                    JOIN raddle_cluster_members m ON m.namespace=a.namespace AND m.instance=a.owner
                    WHERE a.namespace=$1 AND a.name=$2 AND a.owner=$3 AND a.epoch=$4
                      AND a.lease_until>clock_timestamp() AND NOT a.paused
                      AND m.expires_at>clock_timestamp() AND NOT m.warmup
                      AND a.required_role=ANY(m.roles)
                      AND (a.pinned_node IS NULL OR m.node_id=a.pinned_node)
                      AND NOT EXISTS (SELECT 1 FROM raddle_cluster_agents p
                                      WHERE p.namespace=a.namespace AND p.name=a.name)
                ), restored AS (
                    INSERT INTO raddle_cluster_agents
                        (namespace,name,required_role,epoch,owner,lease_until,pinned_node,pinned_owner)
                    SELECT namespace,name,required_role,epoch+1,owner,
                           clock_timestamp()+$6::bigint*interval '1 millisecond',
                           pinned_node,CASE WHEN pinned_node IS NOT NULL THEN owner END
                    FROM eligible WHERE $5 RETURNING epoch
                )
                SELECT epoch FROM restored UNION ALL SELECT epoch FROM eligible WHERE NOT $5",
            )
            .bind(self.namespace()).bind(previous.agent()).bind(previous.owner())
            .bind(previous.epoch()).bind(restore).bind(milliseconds(self.options.lease_ttl, 7_200_000)?)
            .fetch_optional(&mut *tx).await?;
            tx.commit().await?;
            Ok(epoch)
        }).await
    }
}
