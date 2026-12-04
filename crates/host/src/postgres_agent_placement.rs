use std::{collections::BTreeMap, time::Duration};

use raddle::{RegistrationError, Request, RuntimeBuilder, wire::WireMessage};
use raddle_grpc::{Authenticated, ClientError, GrpcClient};
use raddle_postgres::cluster::{Cluster, ClusterError, LEADER_AGENT, Lease, MemberMode, Node};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{HostError, PostgresAgentStart};

/// Starts an explicitly registered name on the addressed node incarnation.
/// The authenticated principal supplies the requesting incarnation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartPostgresAgent {
    namespace: String,
    destination: Uuid,
    agent: String,
    leader_epoch: i64,
}

impl WireMessage for StartPostgresAgent {
    const NAME: &'static str = "raddle.postgres-agent.start";
    const VERSION: u32 = 1;
}

impl Request for StartPostgresAgent {
    type Reply = bool;
    type Error = StartRequestRefused;
}

/// The endpoint did not authorize or could not complete the requested start.
#[derive(Debug, thiserror::Error)]
#[error("registered PostgreSQL agent start refused")]
pub struct StartRequestRefused;

/// The explicit allowlist of named factories at one node endpoint.
pub struct PostgresStartEndpoint {
    namespace: String,
    destination: Uuid,
    routes: BTreeMap<String, PostgresAgentStart>,
}

impl PostgresStartEndpoint {
    /// Registers only factories from the same namespace and node incarnation.
    pub fn new(starts: Vec<PostgresAgentStart>) -> Result<Self, HostError> {
        let Some(first) = starts.first() else {
            return Err(HostError::Invalid(
                "a start endpoint needs a registered factory",
            ));
        };
        let namespace = first.cluster.namespace().to_owned();
        let destination = first.destination.instance();
        let mut routes = BTreeMap::new();
        for route in starts {
            if route.cluster.namespace() != namespace
                || route.destination.instance() != destination
                || routes.insert(route.agent.clone(), route).is_some()
            {
                return Err(HostError::Invalid(
                    "start factories must name distinct agents on one member",
                ));
            }
        }
        Ok(Self {
            namespace,
            destination,
            routes,
        })
    }

    /// Binds the typed handler. Expose it explicitly with
    /// `GrpcBuilder::request` and a dedicated permission. The authenticator
    /// must bind the principal's subject to that member's incarnation UUID.
    pub fn register(self, runtime: &mut RuntimeBuilder) -> Result<(), RegistrationError> {
        runtime.handle(move |request: Authenticated<StartPostgresAgent>| {
            let target = request.message();
            let leader = request.principal().subject().parse::<Uuid>();
            let route = self.routes.get(&target.agent).cloned();
            let allowed = request.principal().tenant() == self.namespace
                && target.namespace == self.namespace
                && target.destination == self.destination;
            let epoch = target.leader_epoch;
            async move {
                let (true, Some(route), Ok(leader)) = (allowed, route, leader) else {
                    return Err(StartRequestRefused);
                };
                route
                    .queue(route.cluster.acquire_for_start_from(
                        leader,
                        epoch,
                        &route.destination,
                        &route.agent,
                    ))
                    .await
                    .map_err(|_| StartRequestRefused)
            }
        })?;
        Ok(())
    }
}

/// One application-configured address for a named factory at a node incarnation.
pub struct RemotePostgresAgentStart {
    destination: Uuid,
    agent: String,
    client: GrpcClient,
}

impl RemotePostgresAgentStart {
    /// The channel must authenticate the intended endpoint outside local fixtures.
    pub fn new(destination: Uuid, agent: &str, client: GrpcClient) -> Self {
        Self {
            destination,
            agent: agent.to_owned(),
            client,
        }
    }

    async fn request(
        &mut self,
        namespace: &str,
        leadership: &Lease,
        bearer: &str,
        timeout: Duration,
    ) -> Result<bool, ClientError> {
        self.client
            .invoke(
                &StartPostgresAgent {
                    namespace: namespace.to_owned(),
                    destination: self.destination,
                    agent: self.agent.clone(),
                    leader_epoch: leadership.epoch(),
                },
                bearer,
                timeout,
            )
            .await
    }
}

/// One scheduled placement pass. Queued starts are not readiness reports.
#[derive(Debug, Default)]
pub struct PostgresAgentPlacementPass {
    /// Whether this member was leader at the beginning of the pass.
    pub leader: bool,
    /// Number of destinations that confirmed queuing a start.
    pub queued: usize,
    /// Ambiguous or refused RPCs by agent. Reobserve placement next tick.
    pub unconfirmed: Vec<(String, ClientError)>,
}

/// The application-owned evaluator for configured named PostgreSQL agents.
/// It fills unplaced work and leaves existing live leases in place, including
/// those whose factory has not reported ready. It does not spawn a loop.
pub struct PostgresAgentPlacement {
    cluster: Cluster,
    member: Node,
    leadership: Option<Lease>,
    routes: BTreeMap<String, Vec<RemotePostgresAgentStart>>,
    companions: BTreeMap<String, String>,
}

impl PostgresAgentPlacement {
    /// Routes are explicit allowlists; their input order breaks equal-load ties.
    pub fn new(cluster: Cluster, member: Node, routes: Vec<RemotePostgresAgentStart>) -> Self {
        let mut by_agent = BTreeMap::<_, Vec<_>>::new();
        for route in routes {
            by_agent.entry(route.agent.clone()).or_default().push(route);
        }
        Self {
            cluster,
            member,
            leadership: None,
            routes: by_agent,
            companions: BTreeMap::new(),
        }
    }

    /// When placing a vacancy for `agent`, prefer the live owner of the
    /// configured `companion`. This names related work, not a particular node.
    /// The owner must still have an eligible route for `agent`; otherwise the
    /// usual least-loaded choice applies. Existing assignments are not moved.
    pub fn prefer_companion(&mut self, agent: &str, companion: &str) -> Result<(), HostError> {
        if !self.routes.contains_key(agent)
            || !self.cluster.has_application_agent(agent)
            || !self.cluster.has_application_agent(companion)
            || agent == companion
        {
            return Err(HostError::Invalid(
                "affinity needs distinct configured ordinary agents and a destination route",
            ));
        }
        self.companions
            .insert(agent.to_owned(), companion.to_owned());
        Ok(())
    }

    /// Heartbeats this member. Warm-up and serving members without the
    /// configured leadership role do not contend. Only the
    /// elected evaluator reads the desired names and attempts placements.
    /// `rpc_timeout` bounds each call. The bearer represents this member.
    pub async fn tick(
        &mut self,
        bearer: &str,
        rpc_timeout: Duration,
    ) -> Result<PostgresAgentPlacementPass, ClusterError> {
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
        let Some(leader_role) = self.cluster.leadership_role() else {
            return Err(ClusterError::Invalid("unconfigured leadership"));
        };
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
        let mut load = BTreeMap::<Uuid, usize>::new();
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
            let Some(routes) = self.routes.get_mut(&row.agent) else {
                continue;
            };
            if self.cluster.is_agent_paused(&row.agent).await? {
                continue;
            }
            let preferred = self
                .companions
                .get(&row.agent)
                .and_then(|companion| {
                    assignments
                        .iter()
                        .find(|row| row.live && row.agent == *companion)
                })
                .and_then(|row| row.owner);
            let mut eligible: Vec<_> = routes
                .iter_mut()
                .filter(|route| {
                    members
                        .get(&route.destination)
                        .is_some_and(|roles| roles.contains(&row.required_role))
                })
                .collect();
            eligible.sort_by_key(|route| {
                (
                    Some(route.destination) != preferred,
                    load.get(&route.destination).copied().unwrap_or_default(),
                )
            });
            for route in eligible {
                match route
                    .request(self.cluster.namespace(), leadership, bearer, rpc_timeout)
                    .await
                {
                    Ok(true) => {
                        *load.entry(route.destination).or_default() += 1;
                        pass.queued += 1;
                        break;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        // The recipient could have committed before losing its
                        // response. Observe the database again before re-routing.
                        pass.unconfirmed.push((row.agent.clone(), error));
                        break;
                    }
                }
            }
        }
        Ok(pass)
    }
}
