use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterError, Lease, MemberMode, Node};

use crate::{Host, HostError, PostgresAgentStart, ServiceContext, ServiceFailure};

type AgentFuture = Pin<Box<dyn Future<Output = Result<(), ServiceFailure>> + Send>>;
type Factory = Arc<dyn Fn(ServiceContext, Lease) -> AgentFuture + Send + Sync>;

struct Registration {
    role: String,
    spec: AgentSpec,
    factory: Factory,
}

/// A finite application family of typed ordinary PostgreSQL agent factories.
/// Members use the same specifications for the namespace and enroll only the
/// factories supported by their registered serving capabilities.
#[derive(Default)]
pub struct PostgresAgentFamily {
    agents: BTreeMap<String, Registration>,
}

/// A family configuration or live registration could not be used.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresAgentFamilyError {
    /// The Host refused a service registration.
    #[error(transparent)]
    Host(#[from] HostError),
    /// The registered PostgreSQL namespace or member could not be verified.
    #[error(transparent)]
    Cluster(#[from] ClusterError),
}

impl PostgresAgentFamily {
    /// Enrolls one bounded unique name, required capability and factory.
    pub fn add<F, Fut>(
        &mut self,
        name: &str,
        required_role: &str,
        factory: F,
    ) -> Result<(), PostgresAgentFamilyError>
    where
        F: Fn(ServiceContext, Lease) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        if self.agents.len() >= 256 || self.agents.contains_key(name) {
            return Err(HostError::Invalid("duplicate family agent or capacity exceeded").into());
        }
        let spec = AgentSpec::new(name, required_role)?;
        self.agents.insert(
            name.into(),
            Registration {
                role: required_role.into(),
                spec,
                factory: Arc::new(move |context, lease| Box::pin(factory(context, lease))),
            },
        );
        Ok(())
    }

    /// Lists the family's known names and required roles, in name order.
    pub fn agents(&self) -> impl Iterator<Item = (&str, &str)> {
        self.agents
            .iter()
            .map(|(name, entry)| (name.as_str(), entry.role.as_str()))
    }

    /// Supplies the corresponding specifications for `ClusterOptions`.
    pub fn specifications(&self) -> impl Iterator<Item = AgentSpec> + '_ {
        self.agents.values().map(|entry| entry.spec.clone())
    }

    /// Installs this serving member's supported factories as ordinary START
    /// routes, without taking custody or starting a task. Rechecks registered
    /// capabilities, configured names and roles, and refuses a conflicting
    /// batch before modifying the Host.
    pub async fn install(
        &self,
        host: &mut Host,
        cluster: &Cluster,
        member: &Node,
    ) -> Result<Vec<PostgresAgentStart>, PostgresAgentFamilyError> {
        if !host.mode().starts_cluster_services() {
            return Err(HostError::ModeDisallows {
                mode: host.mode(),
                service_kind: "cluster",
            }
            .into());
        }
        if cluster.namespace() != member.namespace() {
            return Err(ClusterError::DeadMember.into());
        }
        let assignments = cluster.assignments(256).await?;
        if self.agents().any(|(name, role)| {
            cluster.is_projection_view(name)
                || !assignments
                    .iter()
                    .any(|row| row.agent == name && row.required_role == role)
        }) {
            return Err(HostError::Invalid("family differs from the configured cluster").into());
        }
        let registered = cluster
            .members(1024)
            .await?
            .into_iter()
            .find(|entry| entry.instance == member.instance())
            .ok_or(ClusterError::DeadMember)?;
        let supported: Vec<_> = self
            .agents
            .iter()
            .filter(|(_, entry)| {
                registered.mode == MemberMode::Serving && registered.roles.contains(&entry.role)
            })
            .collect();
        let names: Vec<_> = supported.iter().map(|(name, _)| name.as_str()).collect();
        host.validate_service_names(&names)?;
        let mut routes = Vec::with_capacity(names.len());
        for (name, entry) in supported {
            let factory = Arc::clone(&entry.factory);
            routes.push(host.postgres_startable_agent(
                cluster.clone(),
                member.clone(),
                name,
                move |context, lease| factory(context, lease),
            )?);
        }
        Ok(routes)
    }
}
