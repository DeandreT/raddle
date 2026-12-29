use super::*;
use sqlx::Connection;

/// Exclusive execution custody for an external native-ack listener. Dropping
/// this capability leaves custody in place, including on process or SQL loss.
pub struct NativeSlotGrant {
    cluster: Cluster,
    lease: Lease,
    token: Uuid,
}

#[cfg(target_os = "linux")]
fn process_domain() -> Option<String> {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let ns = std::fs::read_link("/proc/self/ns/pid").ok()?;
    Some(format!(
        "{}:{}",
        Uuid::parse_str(boot.trim()).ok()?,
        ns.to_str()?
    ))
}

impl Cluster {
    /// Acquire before attaching a physical receiver. Even the same lease
    /// cannot mint a second grant. A busy slot returns `None`.
    pub async fn claim_native_slot(
        &self,
        lease: &Lease,
    ) -> Result<Option<NativeSlotGrant>, ClusterError> {
        if !lease.agent().starts_with("native.") || !self.has_application_agent(lease.agent()) {
            return Err(ClusterError::Invalid("expected a native slot assignment"));
        }
        #[cfg(target_os = "linux")]
        let domain = process_domain();
        #[cfg(not(target_os = "linux"))]
        let domain = None::<String>;
        self.bounded(async {
            let token = Uuid::new_v4();
            let mut connection = self.pool.acquire().await?;
            let mut tx = connection.begin_with(SHARD_TRANSACTION_START).await?;
            self.fence_shard(&mut tx, lease).await?;
            let result = sqlx::query(
                "INSERT INTO raddle_native_slot_grants
                (namespace,agent,owner,epoch,token,process_id,process_domain)
                VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING",
            )
            .bind(self.namespace())
            .bind(lease.agent())
            .bind(lease.owner())
            .bind(lease.epoch())
            .bind(token)
            .bind(i64::from(std::process::id()))
            .bind(domain)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok((result.rows_affected() == 1).then(|| NativeSlotGrant {
                cluster: self.clone(),
                lease: lease.clone(),
                token,
            }))
        })
        .await
    }
}

impl NativeSlotGrant {
    /// Revalidate the exact live assignment and grant after a delayed receive
    /// or local wait. No transaction survives the return from this method.
    pub async fn check(&self) -> Result<(), ClusterError> {
        self.cluster
            .bounded(async {
                let mut connection = self.cluster.pool.acquire().await?;
                let mut tx = connection.begin_with(SHARD_TRANSACTION_START).await?;
                self.cluster.fence_shard(&mut tx, &self.lease).await?;
                let valid: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM raddle_native_slot_grants
                WHERE namespace=$1 AND agent=$2 AND owner=$3 AND epoch=$4 AND token=$5)",
                )
                .bind(self.cluster.namespace())
                .bind(self.lease.agent())
                .bind(self.lease.owner())
                .bind(self.lease.epoch())
                .bind(self.token)
                .fetch_one(&mut *tx)
                .await?;
                tx.commit().await?;
                valid.then_some(()).ok_or(ClusterError::StaleLease)
            })
            .await
    }

    /// Consume only after the receiver has closed and all admitted callbacks
    /// and settlements have joined. A stale worker can retire only its own token.
    pub async fn withdraw(self) -> Result<(), ClusterError> {
        release(&self.cluster, self.lease.agent(), self.token).await
    }
}

async fn release(cluster: &Cluster, agent: &str, token: Uuid) -> Result<(), ClusterError> {
    cluster
        .bounded(async {
            let removed = sqlx::query(
                "DELETE FROM raddle_native_slot_grants
            WHERE namespace=$1 AND agent=$2 AND token=$3",
            )
            .bind(cluster.namespace())
            .bind(agent)
            .bind(token)
            .execute(&cluster.pool)
            .await?;
            if removed.rows_affected() != 1 {
                return Err(ClusterError::StaleLease);
            }
            Ok(())
        })
        .await
}

/// A directly supervised Linux child and its exact observed grant. The
/// borrow prevents swapping the child between observation and reaping.
#[cfg(target_os = "linux")]
pub struct NativeSlotChild<'a> {
    cluster: Cluster,
    agent: String,
    token: Uuid,
    child: &'a mut std::process::Child,
}

#[cfg(target_os = "linux")]
impl<'a> NativeSlotChild<'a> {
    /// Observe while the child is alive. Requires the same Linux boot and PID
    /// namespace, a direct child (no launcher), and a single-process worker.
    pub async fn observe(
        cluster: &Cluster,
        agent: &str,
        child: &'a mut std::process::Child,
    ) -> Result<Self, ClusterError> {
        let domain = process_domain().ok_or(ClusterError::Invalid("process domain unavailable"))?;
        let token: Uuid = cluster
            .bounded(async {
                sqlx::query_scalar(
                    "SELECT token FROM raddle_native_slot_grants
                WHERE namespace=$1 AND agent=$2 AND process_id=$3 AND process_domain=$4",
                )
                .bind(cluster.namespace())
                .bind(agent)
                .bind(i64::from(child.id()))
                .bind(domain)
                .fetch_optional(&cluster.pool)
                .await?
                .ok_or(ClusterError::StaleLease)
            })
            .await?;
        if !matches!(child.try_wait(), Ok(None)) {
            return Err(ClusterError::Invalid("native slot child not live"));
        }
        Ok(Self {
            cluster: cluster.clone(),
            agent: agent.into(),
            token,
            child,
        })
    }

    /// Access the supervised child for signalling without replacing its identity.
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// Request termination. This does not authorize takeover.
    pub fn kill(&mut self) -> std::io::Result<()> {
        self.child.kill()
    }

    /// Wait for actual process exit. This blocks; call away from runtime workers.
    pub fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.child.wait()
    }

    /// Release only the observed token after the OS confirms this child's death.
    pub async fn release_after_exit(&mut self) -> Result<(), ClusterError> {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            return Err(ClusterError::Invalid("native slot child exit unconfirmed"));
        }
        release(&self.cluster, &self.agent, self.token).await
    }
}
