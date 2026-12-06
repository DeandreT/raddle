use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use raddle::{RegistrationError, Request, RuntimeBuilder, wire::WireMessage};
use raddle_grpc::{Authenticated, ClientError, GrpcClient};
use raddle_postgres::cluster::{
    Assignment, Cluster, ClusterError, LEADER_AGENT, Lease, MemberMode, Node,
};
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    relocation: Option<RelocationStart>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum RelocationStart {
    Probe,
    AfterRelease(i64),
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

/// Requests joined relinquishment of one observed running generation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelinquishPostgresAgent {
    namespace: String,
    owner: Uuid,
    agent: String,
    epoch: i64,
    leader_epoch: i64,
}

impl WireMessage for RelinquishPostgresAgent {
    const NAME: &'static str = "raddle.postgres-agent.relinquish";
    const VERSION: u32 = 1;
}

impl Request for RelinquishPostgresAgent {
    type Reply = ();
    type Error = RelinquishRequestRefused;
}

/// No matching live registration was successfully joined and released.
#[derive(Debug, thiserror::Error)]
#[error("registered PostgreSQL agent relinquishment unconfirmed")]
pub struct RelinquishRequestRefused;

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
            let relocation = target.relocation;
            async move {
                let (true, Some(route), Ok(leader)) = (allowed, route, leader) else {
                    return Err(StartRequestRefused);
                };
                match relocation {
                    Some(RelocationStart::Probe) => {
                        route
                            .cluster
                            .validate_relocation_target(
                                leader,
                                epoch,
                                &route.destination,
                                &route.agent,
                            )
                            .await
                            .map_err(|_| StartRequestRefused)?;
                        Ok(route.available())
                    }
                    Some(RelocationStart::AfterRelease(released)) => route
                        .queue(route.cluster.acquire_after_relinquish(
                            leader,
                            epoch,
                            &route.destination,
                            &route.agent,
                            released,
                        ))
                        .await
                        .map_err(|_| StartRequestRefused),
                    None => route
                        .queue(route.cluster.acquire_for_start_from(
                            leader,
                            epoch,
                            &route.destination,
                            &route.agent,
                        ))
                        .await
                        .map_err(|_| StartRequestRefused),
                }
            }
        })?;
        Ok(())
    }

    /// Adds the distinct relinquish handler for these same named factories.
    /// Expose it with its own permission; it neither sets nor clears a hold.
    pub fn register_relinquish(
        &self,
        runtime: &mut RuntimeBuilder,
    ) -> Result<(), RegistrationError> {
        let (namespace, owner, routes) = (
            self.namespace.clone(),
            self.destination,
            self.routes.clone(),
        );
        runtime.handle(move |request: Authenticated<RelinquishPostgresAgent>| {
            let target = request.message();
            let leader = request.principal().subject().parse::<Uuid>();
            let route = routes.get(&target.agent).cloned();
            let allowed = request.principal().tenant() == namespace
                && target.namespace == namespace
                && target.owner == owner;
            let (epoch, leader_epoch) = (target.epoch, target.leader_epoch);
            async move {
                let (true, Some(route), Ok(leader)) = (allowed, route, leader) else {
                    return Err(RelinquishRequestRefused);
                };
                let lease = route
                    .active
                    .borrow()
                    .clone()
                    .filter(|lease| lease.epoch() == epoch)
                    .ok_or(RelinquishRequestRefused)?;
                route
                    .cluster
                    .authorize_relinquish(leader, leader_epoch, &lease)
                    .await
                    .map_err(|_| RelinquishRequestRefused)?;
                // This signal can only reach the one-shot factory that
                // received this exact lease, never a later registration.
                route.stop.send_replace(true);
                let mut joined = route.joined.clone();
                if !matches!(
                    joined.wait_for(Option::is_some).await.as_deref(),
                    Ok(Some(Ok(())))
                ) {
                    return Err(RelinquishRequestRefused);
                }
                route
                    .cluster
                    .release_after_relinquish(leader, leader_epoch, &lease)
                    .await
                    .map_err(|_| RelinquishRequestRefused)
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
        relocation: Option<RelocationStart>,
    ) -> Result<bool, ClientError> {
        self.client
            .invoke(
                &StartPostgresAgent {
                    namespace: namespace.to_owned(),
                    destination: self.destination,
                    agent: self.agent.clone(),
                    leader_epoch: leadership.epoch(),
                    relocation,
                },
                bearer,
                timeout,
            )
            .await
    }

    /// Asks this explicitly configured route to join and release the exact
    /// observed lease. The caller must observe any timeout as unconfirmed.
    /// Success does not grant a destination lease.
    pub async fn relinquish(
        &mut self,
        namespace: &str,
        leadership: &Lease,
        assignment: &Assignment,
        bearer: &str,
        timeout: Duration,
    ) -> Result<(), ClientError> {
        if !assignment.live
            || assignment.owner != Some(self.destination)
            || assignment.agent != self.agent
            || leadership.agent() != LEADER_AGENT
            || leadership.namespace() != namespace
        {
            return Err(ClientError::InvalidInput);
        }
        self.client
            .invoke(
                &RelinquishPostgresAgent {
                    namespace: namespace.to_owned(),
                    owner: self.destination,
                    agent: self.agent.clone(),
                    epoch: assignment.epoch,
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
    /// Source leases successfully joined and relinquished during this pass.
    pub relinquished: usize,
    /// Ambiguous or refused RPCs by agent. Reobserve placement next tick.
    pub unconfirmed: Vec<(String, ClientError)>,
}

/// The application-owned evaluator for configured named PostgreSQL agents.
/// It fills unplaced work. Live moves require an explicit per-agent opt-in.
/// It does not spawn a loop.
pub struct PostgresAgentPlacement {
    cluster: Cluster,
    member: Node,
    leadership: Option<Lease>,
    routes: BTreeMap<String, Vec<RemotePostgresAgentStart>>,
    companions: BTreeMap<String, String>,
    projection_stores: BTreeMap<String, String>,
    durability_stores: BTreeMap<String, String>,
    relocatable: BTreeSet<String>,
    balance_live: BTreeSet<String>,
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
            projection_stores: BTreeMap::new(),
            durability_stores: BTreeMap::new(),
            relocatable: BTreeSet::new(),
            balance_live: BTreeSet::new(),
        }
    }

    /// Adds a control route for a newly enrolled member without resetting
    /// the current evaluator or its leadership lease.
    pub fn add_route(&mut self, route: RemotePostgresAgentStart) -> Result<(), HostError> {
        if !self.cluster.has_application_agent(&route.agent) {
            return Err(HostError::Invalid(
                "route needs a configured ordinary agent",
            ));
        }
        let routes = self.routes.entry(route.agent.clone()).or_default();
        if routes
            .iter()
            .any(|existing| existing.destination == route.destination)
        {
            return Err(HostError::Invalid("duplicate agent route for member"));
        }
        routes.push(route);
        Ok(())
    }

    /// Allows ordinary work to move to a less loaded serving member, such as
    /// one that just joined. A move must reduce the load gap by transferring
    /// from a member with at least two more assignments.
    ///
    /// Configured store and companion affinity take precedence. The source
    /// must offer joined relinquishment and the destination must have an
    /// available start registration for this name.
    pub fn allow_live_rebalance(&mut self, agent: &str) -> Result<(), HostError> {
        if !self.cluster.has_application_agent(agent) || !self.routes.contains_key(agent) {
            return Err(HostError::Invalid(
                "rebalancing needs a configured ordinary agent route",
            ));
        }
        self.balance_live.insert(agent.to_owned());
        Ok(())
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

    /// Associates a configured projection factory name with a store identity.
    /// Use an application-wide stable key for the physical store, not merely
    /// a database name that could be repeated on another server.
    pub fn register_projection_store(&mut self, agent: &str, store: &str) -> Result<(), HostError> {
        if self.durability_stores.contains_key(agent) {
            return Err(HostError::Invalid(
                "durability agent cannot count as a projection",
            ));
        }
        Self::register_store(&self.cluster, &mut self.projection_stores, agent, store)
    }

    /// When this durability name is vacant, prefer the member holding the
    /// most live registered projection leases for the same store. Ties use
    /// member registration order (UUID breaks identical timestamps).
    /// If that member is not eligible, fall back to the ordinary placement
    /// rule. This does not move a live durability lease.
    pub fn prefer_projection_store(&mut self, agent: &str, store: &str) -> Result<(), HostError> {
        if !self.routes.contains_key(agent) || self.projection_stores.contains_key(agent) {
            return Err(HostError::Invalid(
                "store affinity needs a configured durability route",
            ));
        }
        Self::register_store(&self.cluster, &mut self.durability_stores, agent, store)
    }

    /// Allows moving a live durability task when a different eligible member
    /// has a strictly higher matching projection count. Configure the source's
    /// relinquish endpoint and an unused destination start registration.
    pub fn relocate_for_projection_store(&mut self, agent: &str) -> Result<(), HostError> {
        if !self.durability_stores.contains_key(agent) {
            return Err(HostError::Invalid(
                "relocation requires a store affinity registration",
            ));
        }
        self.relocatable.insert(agent.to_owned());
        Ok(())
    }

    fn register_store(
        cluster: &Cluster,
        registrations: &mut BTreeMap<String, String>,
        agent: &str,
        store: &str,
    ) -> Result<(), HostError> {
        if !cluster.has_application_agent(agent)
            || store.is_empty()
            || store.len() > 256
            || store.chars().any(char::is_control)
            || registrations
                .get(agent)
                .is_some_and(|registered| registered != store)
        {
            return Err(HostError::Invalid(
                "store affinity needs a configured name and stable store identity",
            ));
        }
        registrations.insert(agent.to_owned(), store.to_owned());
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
            .map(|member| (member.instance, member))
            .collect();
        let Some(leader_role) = self.cluster.leadership_role() else {
            return Err(ClusterError::Invalid("unconfigured leadership"));
        };
        let local = members
            .get(&self.member.instance())
            .ok_or(ClusterError::DeadMember)?;
        if !local.roles.iter().any(|role| role == leader_role) {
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
        let mut projection_counts = BTreeMap::<&str, BTreeMap<Uuid, usize>>::new();
        for row in assignments
            .iter()
            .filter(|row| row.live && row.agent != LEADER_AGENT)
        {
            if let Some(owner) = row.owner {
                *load.entry(owner).or_default() += 1;
                if let Some(store) = self.projection_stores.get(&row.agent) {
                    *projection_counts
                        .entry(store)
                        .or_default()
                        .entry(owner)
                        .or_default() += 1;
                }
            }
        }
        let mut pass = PostgresAgentPlacementPass {
            leader: true,
            ..Default::default()
        };
        for row in assignments.iter().filter(|row| {
            row.agent != LEADER_AGENT
                && (!row.live
                    || self.relocatable.contains(&row.agent)
                    || self.balance_live.contains(&row.agent))
        }) {
            let Some(routes) = self.routes.get_mut(&row.agent) else {
                continue;
            };
            if self.cluster.is_agent_paused(&row.agent).await? {
                continue;
            }
            let counts = self
                .durability_stores
                .get(&row.agent)
                .and_then(|store| projection_counts.get(store.as_str()));
            let strongest = counts.and_then(|counts| {
                counts
                    .iter()
                    .filter_map(|(owner, count)| {
                        members
                            .get(owner)
                            .map(|member| (*owner, *count, member.registered_at))
                    })
                    .min_by_key(|(owner, count, since)| (std::cmp::Reverse(*count), *since, *owner))
                    .map(|(owner, _, _)| owner)
            });
            let preferred = if self.durability_stores.contains_key(&row.agent) {
                strongest
            } else {
                self.companions
                    .get(&row.agent)
                    .and_then(|companion| {
                        assignments
                            .iter()
                            .find(|row| row.live && row.agent == *companion)
                    })
                    .and_then(|row| row.owner)
            };
            let mut eligible: Vec<_> = routes
                .iter_mut()
                .filter(|route| {
                    members
                        .get(&route.destination)
                        .is_some_and(|member| member.roles.contains(&row.required_role))
                })
                .collect();
            if row.live {
                let Some(owner) = row.owner else {
                    continue;
                };
                let Some(source) = eligible.iter().position(|route| route.destination == owner)
                else {
                    continue;
                };
                let member_load = |member| load.get(&member).copied().unwrap_or_default();
                let mut destinations: Vec<usize> = eligible
                    .iter()
                    .enumerate()
                    .filter(|(_, route)| {
                        let target = route.destination;
                        if self.relocatable.contains(&row.agent) {
                            return preferred == Some(target)
                                && counts.is_some_and(|counts| {
                                    counts.get(&target) > counts.get(&owner)
                                });
                        }
                        !self.durability_stores.contains_key(&row.agent)
                            && !self.projection_stores.contains_key(&row.agent)
                            && !self.companions.contains_key(&row.agent)
                            && member_load(owner).saturating_sub(member_load(target)) >= 2
                    })
                    .map(|(index, _)| index)
                    .collect();
                destinations.sort_by_key(|&index| member_load(eligible[index].destination));
                let namespace = self.cluster.namespace();
                let outcome = async {
                    for destination in destinations {
                        if !eligible[destination]
                            .request(
                                namespace,
                                leadership,
                                bearer,
                                rpc_timeout,
                                Some(RelocationStart::Probe),
                            )
                            .await?
                        {
                            continue;
                        }
                        eligible[source]
                            .relinquish(namespace, leadership, row, bearer, rpc_timeout)
                            .await?;
                        pass.relinquished += 1;
                        if let Some(existing) = load.get_mut(&owner) {
                            *existing = existing.saturating_sub(1);
                        }
                        if eligible[destination]
                            .request(
                                namespace,
                                leadership,
                                bearer,
                                rpc_timeout,
                                Some(RelocationStart::AfterRelease(row.epoch)),
                            )
                            .await?
                        {
                            *load.entry(eligible[destination].destination).or_default() += 1;
                            pass.queued += 1;
                        }
                        break;
                    }
                    Ok::<_, ClientError>(())
                }
                .await;
                if let Err(error) = outcome {
                    pass.unconfirmed.push((row.agent.clone(), error));
                }
                continue;
            }
            eligible.sort_by_key(|route| {
                (
                    Some(route.destination) != preferred,
                    load.get(&route.destination).copied().unwrap_or_default(),
                )
            });
            for route in eligible {
                match route
                    .request(
                        self.cluster.namespace(),
                        leadership,
                        bearer,
                        rpc_timeout,
                        None,
                    )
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
