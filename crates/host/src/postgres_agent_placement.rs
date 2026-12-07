use std::collections::BTreeMap;

use raddle_postgres::cluster::{Cluster, ClusterError, LEADER_AGENT, Lease, MemberMode, Node};

use crate::{HostError, PostgresAgentStart};

/// One placement pass. Queued starts are not readiness reports.
#[derive(Debug, Default)]
pub struct PostgresAgentPlacementPass {
    /// Whether this member obtained or renewed leadership for the pass.
    pub leader: bool,
    /// Number of registered factories that accepted a start.
    pub queued: usize,
    /// Start errors by agent. Reobserve their assignments on the next pass.
    pub unconfirmed: Vec<(String, ClusterError)>,
}

/// Fills vacancies among explicitly registered ordinary PostgreSQL factories.
///
/// The application calls [`Self::tick`] on its own schedule. Live assignments,
/// including those whose factories have not reported ready, are left in place.
pub struct PostgresAgentPlacement {
    cluster: Cluster,
    member: Node,
    leadership: Option<Lease>,
    routes: BTreeMap<String, Vec<PostgresAgentStart>>,
    companions: BTreeMap<String, String>,
}

impl PostgresAgentPlacement {
    /// Routes are in-process START handles; input order breaks equal-load ties.
    pub fn new(cluster: Cluster, member: Node, routes: Vec<PostgresAgentStart>) -> Self {
        let mut by_agent = BTreeMap::<String, Vec<_>>::new();
        for route in routes {
            let (agent, _) = route.placement_target();
            by_agent.entry(agent.to_owned()).or_default().push(route);
        }
        Self {
            cluster,
            member,
            leadership: None,
            routes: by_agent,
            companions: BTreeMap::new(),
        }
    }

    /// Prefer the companion's live owner when filling an ordinary vacancy.
    /// The preferred owner still needs an eligible route. Existing assignments
    /// are not moved.
    pub fn prefer_companion(&mut self, agent: &str, companion: &str) -> Result<(), HostError> {
        if agent == companion
            || !self.routes.contains_key(agent)
            || !self.cluster.has_application_agent(agent)
            || !self.cluster.has_application_agent(companion)
        {
            return Err(HostError::Invalid(
                "affinity needs distinct configured ordinary agents and a destination route",
            ));
        }
        self.companions.insert(agent.into(), companion.into());
        Ok(())
    }

    /// Heartbeats this member and fills vacancies only while elected.
    /// Warming members and members without the leadership role do not contend.
    /// The destination rechecks the leadership lease and its own eligibility
    /// in the existing START transaction before a factory is queued.
    pub async fn tick(&mut self) -> Result<PostgresAgentPlacementPass, ClusterError> {
        self.cluster.heartbeat(&self.member).await?;
        if self.member.mode() == MemberMode::Warmup {
            return Ok(PostgresAgentPlacementPass::default());
        }
        let members: BTreeMap<_, _> = self
            .cluster
            .members(1024)
            .await?
            .into_iter()
            .filter(|member| member.mode == MemberMode::Serving)
            .map(|member| (member.instance, member.roles))
            .collect();
        let leader_role = self
            .cluster
            .leadership_role()
            .ok_or(ClusterError::Invalid("unconfigured leadership"))?;
        let local_roles = members
            .get(&self.member.instance())
            .ok_or(ClusterError::DeadMember)?;
        if !local_roles.iter().any(|role| role == leader_role) {
            return Ok(PostgresAgentPlacementPass::default());
        }
        if let Some(leadership) = &self.leadership {
            match self.cluster.renew(leadership).await {
                Ok(()) => {}
                Err(ClusterError::StaleLease) => self.leadership = None,
                Err(error) => return Err(error),
            }
        }
        if self.leadership.is_none() {
            self.leadership = self.cluster.acquire_leadership(&self.member).await?;
        }
        let Some(leadership) = &self.leadership else {
            return Ok(PostgresAgentPlacementPass::default());
        };

        let assignments = self.cluster.assignments(256).await?;
        let mut load = BTreeMap::<_, usize>::new();
        for row in assignments
            .iter()
            .filter(|row| row.live && row.agent != LEADER_AGENT)
        {
            if let Some(owner) = row.owner {
                *load.entry(owner).or_default() += 1;
            }
        }
        let mut pass = PostgresAgentPlacementPass {
            leader: true,
            ..Default::default()
        };
        for row in assignments
            .iter()
            .filter(|row| !row.live && row.agent != LEADER_AGENT)
        {
            let Some(routes) = self.routes.get(&row.agent) else {
                continue;
            };
            if self.cluster.is_agent_paused(&row.agent).await? {
                continue;
            }
            let preferred_owner = self
                .companions
                .get(&row.agent)
                .and_then(|name| {
                    assignments
                        .iter()
                        .find(|companion| companion.live && &companion.agent == name)
                })
                .and_then(|companion| companion.owner);
            let mut eligible: Vec<_> = routes
                .iter()
                .filter_map(|route| {
                    let (_, destination) = route.placement_target();
                    let instance = destination.instance();
                    members
                        .get(&instance)
                        .is_some_and(|roles| roles.contains(&row.required_role))
                        .then_some((instance, route))
                })
                .collect();
            eligible.sort_by_key(|(instance, _)| {
                (
                    Some(*instance) != preferred_owner,
                    load.get(instance).copied().unwrap_or_default(),
                )
            });
            for (instance, route) in eligible {
                match route.request(leadership).await {
                    Ok(true) => {
                        *load.entry(instance).or_default() += 1;
                        pass.queued += 1;
                        break;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        // Reobserve on the next tick before trying another route.
                        pass.unconfirmed.push((row.agent.clone(), error));
                        break;
                    }
                }
            }
        }
        Ok(pass)
    }
}
