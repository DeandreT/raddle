use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use raddle_postgres::cluster::{
    Cluster, ClusterError, DatabaseAgentGroup, LEADER_AGENT, Lease, MemberMode, Node,
};

use crate::{HostError, PostgresAgentHandle, PostgresAgentStart, PostgresAgentStopError};

mod handoff;

fn improves_balance(source: usize, destination: usize) -> bool {
    destination + 1 < source
}

/// One placement pass. Queued starts are not readiness reports.
#[derive(Debug, Default)]
pub struct PostgresAgentPlacementPass {
    /// Whether this member obtained or renewed leadership for the pass.
    pub leader: bool,
    /// Number of registered factories that accepted a start.
    pub queued: usize,
    /// Queued starts whose previous owner joined before transfer.
    pub relocated: usize,
    /// Joined transfers prompted by a monitored overload.
    pub shed: usize,
    /// Start errors by agent. Reobserve their assignments on the next pass.
    pub unconfirmed: Vec<(String, ClusterError)>,
    /// Moves that did not establish a confirmed joined transfer and enqueue.
    pub relocation_unconfirmed: Vec<(String, PostgresAgentStopError)>,
    /// Why a configured vacancy could not be placed under monitored admission.
    pub unplaced: Vec<(String, UnplacedAgent)>,
}

/// Capacity disposition for a vacancy with configured routes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum UnplacedAgent {
    /// No configured live serving destination has the required role.
    NoCapableNode,
    /// At least one eligible destination reported load, but none can admit.
    AwaitingCapacity,
    /// No eligible destination supplied a load measurement.
    MissingMonitor,
}

type LoadMonitor = dyn Fn(&Node) -> Option<u32> + Send + Sync;

struct CapacityAdmission {
    resume_at: u32,
    block_at: u32,
    monitor: Box<LoadMonitor>,
    blocked: BTreeSet<String>,
    shedding: Option<CapacityShedding>,
}

#[derive(Clone, Copy)]
struct CapacityShedding {
    per_owner: usize,
    confirm: Duration,
}

#[derive(Clone, Copy)]
struct CapacityReading {
    accepts: bool,
    overloaded: bool,
    ready_for_shedding: bool,
}

impl CapacityAdmission {
    fn observe(&mut self, member: &Node) -> Option<CapacityReading> {
        let load = (self.monitor)(member)?;
        let key = member.instance().to_string();
        let overloaded = load >= self.block_at;
        let ready_for_shedding = load <= self.resume_at;
        if overloaded {
            self.blocked.insert(key.clone());
        } else if ready_for_shedding {
            self.blocked.remove(&key);
        }
        Some(CapacityReading {
            accepts: !self.blocked.contains(&key),
            overloaded,
            ready_for_shedding,
        })
    }
}

/// Places ordinary PostgreSQL factories through explicitly registered routes.
///
/// The application calls [`Self::tick`] on its own schedule. Live assignments,
/// including unready factories, stay in place unless opted into joined store
/// affinity relocation, ordinary load balancing or monitored overload shedding.
pub struct PostgresAgentPlacement {
    cluster: Cluster,
    member: Node,
    leadership: Option<Lease>,
    routes: BTreeMap<String, Vec<PostgresAgentStart>>,
    companions: BTreeMap<String, String>,
    projection_stores: BTreeMap<String, String>,
    durability_stores: BTreeMap<String, String>,
    group_sizes: BTreeMap<String, usize>,
    relocation: BTreeMap<String, Duration>,
    balancing: BTreeMap<String, Duration>,
    relocation_sources: Vec<PostgresAgentHandle>,
    capacity: Option<CapacityAdmission>,
    handoffs: BTreeMap<String, handoff::Participant>,
}

impl PostgresAgentPlacement {
    fn weight(&self, agent: &str) -> usize {
        self.group_sizes.get(agent).copied().unwrap_or(1)
    }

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
            projection_stores: BTreeMap::new(),
            durability_stores: BTreeMap::new(),
            group_sizes: BTreeMap::new(),
            relocation: BTreeMap::new(),
            balancing: BTreeMap::new(),
            relocation_sources: Vec::new(),
            capacity: None,
            handoffs: BTreeMap::new(),
        }
    }

    /// Includes a database group's worker count in placement. Each route
    /// for the group names one factory that owns and joins all its workers.
    /// A host unable to run every worker should not register that route.
    pub fn register_database_group(
        &mut self,
        group: &DatabaseAgentGroup,
        workers: u16,
    ) -> Result<(), HostError> {
        let agent = group.agent();
        if !self.cluster.has_application_agent(agent)
            || !self.routes.contains_key(agent)
            || workers == 0
            || self.group_sizes.contains_key(agent)
        {
            return Err(HostError::Invalid("invalid or duplicate database group"));
        }
        self.group_sizes.insert(agent.into(), usize::from(workers));
        Ok(())
    }

    /// Adds a route to a new member incarnation without replacing the
    /// evaluator or its current leadership lease.
    pub fn register_route(&mut self, route: PostgresAgentStart) -> Result<(), HostError> {
        let (agent, node) = route.placement_target();
        if node.namespace() != self.member.namespace() || !self.cluster.has_application_agent(agent)
        {
            return Err(HostError::Invalid(
                "route is not in this placement namespace",
            ));
        }
        let routes = self.routes.entry(agent.to_owned()).or_default();
        if routes
            .iter()
            .any(|existing| existing.placement_target().1.instance() == node.instance())
        {
            return Err(HostError::Invalid("duplicate placement route for member"));
        }
        routes.push(route);
        Ok(())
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

    /// Associates a configured projection agent with an application-wide store identity.
    pub fn register_projection_store(&mut self, agent: &str, store: &str) -> Result<(), HostError> {
        if self.durability_stores.contains_key(agent) {
            return Err(HostError::Invalid(
                "durability agent cannot count as a projection",
            ));
        }
        Self::register_store(&self.cluster, &mut self.projection_stores, agent, store)
    }

    /// Prefers the owner of the most projections for this store (live by default).
    /// Ties use registration time and then incarnation UUID. If the preferred
    /// owner is ineligible, the usual load order applies.
    pub fn prefer_projection_store(&mut self, agent: &str, store: &str) -> Result<(), HostError> {
        if !self.routes.contains_key(agent) || self.projection_stores.contains_key(agent) {
            return Err(HostError::Invalid(
                "store affinity needs a configured durability route",
            ));
        }
        Self::register_store(&self.cluster, &mut self.durability_stores, agent, store)
    }

    /// Allows this durability agent to move to strictly stronger store
    /// affinity, waiting at most the supplied duration for its source to join.
    pub fn relocate_for_projection_store(
        &mut self,
        agent: &str,
        confirmation_timeout: Duration,
    ) -> Result<(), HostError> {
        if !self.durability_stores.contains_key(agent)
            || !(Duration::from_millis(1)..=Duration::from_secs(3600))
                .contains(&confirmation_timeout)
        {
            return Err(HostError::Invalid(
                "relocation requires a store preference and a bounded join",
            ));
        }
        self.relocation.insert(agent.into(), confirmation_timeout);
        Ok(())
    }

    /// Opts one ordinary, unit-weight agent into joined live balancing.
    /// A tick may transfer it only when the source has at least two more
    /// units of work than an eligible destination. Group and store bindings
    /// and companion preferences exclude the agent from this policy.
    pub fn balance_live_agent(
        &mut self,
        agent: &str,
        confirmation_timeout: Duration,
    ) -> Result<(), HostError> {
        if !self.routes.contains_key(agent)
            || !self.cluster.has_application_agent(agent)
            || self.cluster.is_projection_view(agent)
            || !(Duration::from_millis(1)..=Duration::from_secs(3600))
                .contains(&confirmation_timeout)
        {
            return Err(HostError::Invalid(
                "live balancing needs an ordinary route and a bounded join",
            ));
        }
        self.balancing.insert(agent.into(), confirmation_timeout);
        Ok(())
    }

    /// Supplies the issued local registration of an already running agent.
    /// Startable factories registered with this evaluator supply it automatically.
    pub fn register_relocation_source(
        &mut self,
        source: PostgresAgentHandle,
    ) -> Result<(), HostError> {
        if source.lease.namespace() != self.member.namespace()
            || !(self.relocation.contains_key(source.lease.agent())
                || self.balancing.contains_key(source.lease.agent()))
            || self.relocation_sources.len() >= 256
            || self.relocation_sources.iter().any(|existing| {
                existing.lease.agent() == source.lease.agent()
                    && existing.lease.owner() == source.lease.owner()
                    && existing.lease.epoch() == source.lease.epoch()
            })
        {
            return Err(HostError::Invalid("invalid or duplicate relocation source"));
        }
        self.relocation_sources.push(source);
        Ok(())
    }

    /// Requires a caller-supplied load observation for each considered
    /// destination. At `block_at`, admission closes until a later measurement
    /// reaches `resume_at`; a missing measurement refuses new work.
    ///
    /// This filters new START destinations, including relocation destinations.
    /// Live assignments move only through an explicitly configured joined
    /// relocation. Replacing the monitor resets admission and shedding settings.
    pub fn monitor_capacity(
        &mut self,
        resume_at: u32,
        block_at: u32,
        monitor: impl Fn(&Node) -> Option<u32> + Send + Sync + 'static,
    ) -> Result<(), HostError> {
        if resume_at >= block_at {
            return Err(HostError::Invalid(
                "capacity resume threshold must be below the block threshold",
            ));
        }
        self.capacity = Some(CapacityAdmission {
            resume_at,
            block_at,
            monitor: Box::new(monitor),
            blocked: BTreeSet::new(),
            shedding: None,
        });
        Ok(())
    }

    /// Enables bounded joined transfers from overloaded owners. At most
    /// `per_owner` assignments per source are attempted in one evaluation.
    /// Only a different eligible START route with a measured load at or
    /// below the resume threshold can receive the work.
    pub fn shed_overloaded(
        &mut self,
        per_owner: usize,
        confirmation_timeout: Duration,
    ) -> Result<(), HostError> {
        let Some(capacity) = &mut self.capacity else {
            return Err(HostError::Invalid("shedding requires monitored capacity"));
        };
        if !(1..=256).contains(&per_owner)
            || !(Duration::from_millis(1)..=Duration::from_secs(3600))
                .contains(&confirmation_timeout)
        {
            return Err(HostError::Invalid(
                "shedding requires a bounded batch and join",
            ));
        }
        capacity.shedding = Some(CapacityShedding {
            per_owner,
            confirm: confirmation_timeout,
        });
        Ok(())
    }

    fn register_store(
        cluster: &Cluster,
        bindings: &mut BTreeMap<String, String>,
        agent: &str,
        store: &str,
    ) -> Result<(), HostError> {
        if !cluster.has_application_agent(agent)
            || store.is_empty()
            || store.len() > 256
            || store.chars().any(char::is_control)
            || bindings.get(agent).is_some_and(|bound| bound != store)
        {
            return Err(HostError::Invalid(
                "store affinity needs a configured name and stable store identity",
            ));
        }
        bindings.insert(agent.into(), store.into());
        Ok(())
    }

    /// Heartbeats this member, advances opted-in listener moves, and places
    /// vacancies only while elected.
    /// Warming members and members without the leadership role do not contend.
    /// The destination rechecks the leadership lease and its own eligibility
    /// in the existing START transaction before a factory is queued.
    pub async fn tick(&mut self) -> Result<PostgresAgentPlacementPass, ClusterError> {
        self.evaluate(None).await
    }

    /// Uses the projection planner's desired assignments for store affinity
    /// in this pass only. Supply one `(registered projection, serving node)`
    /// per assigned projection. Omitted projections cast no vote, even if live.
    ///
    /// The plan is a preference, not a lease or a request to move projections.
    /// Actual leases still determine load and ownership. Moving live durability
    /// work still requires [`Self::relocate_for_projection_store`] and a joined stop.
    pub async fn tick_with_projection_plan(
        &mut self,
        plan: &[(&str, &Node)],
    ) -> Result<PostgresAgentPlacementPass, ClusterError> {
        self.evaluate(Some(plan)).await
    }

    async fn evaluate(
        &mut self,
        plan: Option<&[(&str, &Node)]>,
    ) -> Result<PostgresAgentPlacementPass, ClusterError> {
        self.cluster.heartbeat(&self.member).await?;
        if self.member.mode() == MemberMode::Warmup {
            return Ok(PostgresAgentPlacementPass::default());
        }
        // Followers also drive their own reservations and joined receipts.
        let mut pass = PostgresAgentPlacementPass::default();
        self.advance_listener_moves(&mut pass).await?;
        let (members, warming): (BTreeMap<_, _>, BTreeMap<_, _>) = self
            .cluster
            .members(1024)
            .await?
            .into_iter()
            .map(|member| (member.instance, member))
            .partition(|(_, member)| member.mode == MemberMode::Serving);
        let leader_role = self
            .cluster
            .leadership_role()
            .ok_or(ClusterError::Invalid("unconfigured leadership"))?;
        let local = members
            .get(&self.member.instance())
            .ok_or(ClusterError::DeadMember)?;
        if !local.roles.iter().any(|role| role == leader_role) {
            return Ok(pass);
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
            return Ok(pass);
        };

        let mut admission = BTreeMap::new();
        if let Some(capacity) = &mut self.capacity {
            let registered: BTreeSet<_> = members
                .keys()
                .chain(warming.keys())
                .map(ToString::to_string)
                .collect();
            capacity.blocked.retain(|key| registered.contains(key));
            for route in self.routes.values().flatten() {
                let (agent, member) = route.placement_target();
                if members.contains_key(&member.instance())
                    || (warming.contains_key(&member.instance())
                        && self.cluster.is_projection_view(agent))
                {
                    admission
                        .entry(member.instance())
                        .or_insert_with(|| capacity.observe(member));
                }
            }
        }

        let mut assignments = self.cluster.assignments_with_pins(256).await?;
        let size_of = |agent: &str| self.weight(agent);
        assignments.sort_by_key(|(row, _)| Reverse(size_of(&row.agent)));
        let mut load = BTreeMap::<_, usize>::new();
        let mut projection_counts = BTreeMap::<&str, BTreeMap<_, usize>>::new();
        for row in assignments
            .iter()
            .map(|(row, _)| row)
            .filter(|row| row.live && row.agent != LEADER_AGENT)
        {
            if let Some(owner) = row.owner {
                *load.entry(owner).or_default() += size_of(&row.agent);
                if plan.is_none()
                    && let Some(store) = self.projection_stores.get(&row.agent)
                {
                    *projection_counts
                        .entry(store)
                        .or_default()
                        .entry(owner)
                        .or_default() += 1;
                }
            }
        }
        if let Some(plan) = plan {
            let mut seen = BTreeSet::new();
            for &(agent, node) in plan {
                let Some(store) = self.projection_stores.get(agent) else {
                    return Err(ClusterError::Invalid("unknown planned projection"));
                };
                let owner = node.instance();
                if !seen.insert(agent)
                    || node.namespace() != self.member.namespace()
                    || !assignments.iter().any(|(row, pin)| {
                        row.agent == agent
                            && pin.is_none_or(|pin| pin.instance == Some(owner))
                            && members
                                .get(&owner)
                                .is_some_and(|member| member.roles.contains(&row.required_role))
                    })
                    || self.cluster.is_agent_paused(agent).await?
                {
                    return Err(ClusterError::Invalid("invalid planned projection"));
                }
                *projection_counts
                    .entry(store)
                    .or_default()
                    .entry(owner)
                    .or_default() += 1;
            }
        }
        pass.leader = true;
        let shedding = self
            .capacity
            .as_ref()
            .and_then(|capacity| capacity.shedding);
        let mut attempted_shedding = BTreeMap::<_, usize>::new();
        for (row, pin) in assignments
            .iter()
            .filter(|(row, _)| row.agent != LEADER_AGENT)
        {
            let Some(routes) = self.routes.get(&row.agent) else {
                continue;
            };
            let group_vacancy = !row.live && self.group_sizes.contains_key(&row.agent);
            let shed = shedding.filter(|_| {
                row.owner
                    .filter(|owner| members.contains_key(owner))
                    .and_then(|owner| admission.get(&owner).copied().flatten())
                    .is_some_and(|reading| reading.overloaded)
            });
            let balance = self.balancing.get(&row.agent).filter(|_| {
                !self.group_sizes.contains_key(&row.agent)
                    && !self.companions.contains_key(&row.agent)
                    && !self.projection_stores.contains_key(&row.agent)
                    && !self.durability_stores.contains_key(&row.agent)
            });
            if row.live
                && shed.is_none()
                && balance.is_none()
                && !self.relocation.contains_key(&row.agent)
            {
                continue;
            }
            if self.cluster.is_agent_paused(&row.agent).await? {
                continue;
            }
            let preferred_owner = if let Some(store) = self.durability_stores.get(&row.agent) {
                projection_counts.get(store.as_str()).and_then(|counts| {
                    counts
                        .iter()
                        .filter_map(|(owner, count)| {
                            members
                                .get(owner)
                                .map(|member| (*owner, *count, member.registered_at))
                        })
                        .min_by_key(|(owner, count, since)| (Reverse(*count), *since, *owner))
                        .map(|(owner, _, _)| owner)
                })
            } else {
                self.companions
                    .get(&row.agent)
                    .and_then(|name| {
                        assignments.iter().find_map(|(companion, _)| {
                            (companion.live && &companion.agent == name).then_some(companion)
                        })
                    })
                    .and_then(|companion| companion.owner)
            };
            let destinations = if !row.live
                && self.cluster.is_projection_view(&row.agent)
                && !members
                    .values()
                    .any(|member| member.roles.contains(&row.required_role))
            {
                &warming
            } else {
                &members
            };
            let mut eligible: Vec<_> = routes
                .iter()
                .filter_map(|route| {
                    let (_, destination) = route.placement_target();
                    let instance = destination.instance();
                    if pin.is_some_and(|pin| pin.instance != Some(instance)) {
                        return None;
                    }
                    destinations
                        .get(&instance)
                        .is_some_and(|member| member.roles.contains(&row.required_role))
                        .then_some((instance, route))
                })
                .collect();
            if self.capacity.is_some() {
                let unavailable = if eligible.is_empty() {
                    UnplacedAgent::NoCapableNode
                } else if eligible
                    .iter()
                    .any(|(instance, _)| admission[instance].is_some())
                {
                    UnplacedAgent::AwaitingCapacity
                } else {
                    UnplacedAgent::MissingMonitor
                };
                eligible.retain(|(instance, _)| {
                    admission[instance].is_some_and(|reading| reading.accepts || group_vacancy)
                });
                if eligible.is_empty() {
                    if !row.live {
                        pass.unplaced.push((row.agent.clone(), unavailable));
                    }
                    continue;
                }
            }
            if row.live {
                let Some(owner) = row.owner else {
                    continue;
                };
                let confirm = if let Some(shed) = shed {
                    if attempted_shedding.get(&owner).copied().unwrap_or_default() == shed.per_owner
                    {
                        continue;
                    }
                    eligible.retain(|(instance, _)| {
                        *instance != owner
                            && admission[instance].is_some_and(|reading| reading.ready_for_shedding)
                    });
                    eligible.sort_by_key(|(instance, _)| {
                        load.get(instance).copied().unwrap_or_default()
                    });
                    shed.confirm
                } else if let Some(confirm) = balance {
                    let source_load = load.get(&owner).copied().unwrap_or_default();
                    eligible.retain(|(instance, _)| {
                        improves_balance(
                            source_load,
                            load.get(instance).copied().unwrap_or_default(),
                        )
                    });
                    eligible.sort_by_key(|(instance, _)| {
                        load.get(instance).copied().unwrap_or_default()
                    });
                    *confirm
                } else {
                    let (Some(confirm), Some(counts)) = (
                        self.relocation.get(&row.agent),
                        self.durability_stores
                            .get(&row.agent)
                            .and_then(|store| projection_counts.get(store.as_str())),
                    ) else {
                        continue;
                    };
                    let source_count = counts.get(&owner).copied().unwrap_or_default();
                    eligible.retain(|(instance, _)| {
                        counts.get(instance).copied().unwrap_or_default() > source_count
                    });
                    eligible.sort_by_key(|(instance, _)| {
                        (
                            Reverse(counts[instance]),
                            members[instance].registered_at,
                            *instance,
                        )
                    });
                    *confirm
                };
                if eligible.is_empty() {
                    continue;
                }
                let matches_source = |handle: &PostgresAgentHandle| {
                    handle.lease.agent() == row.agent
                        && handle.lease.owner() == owner
                        && handle.lease.epoch() == row.epoch
                };
                let source = self
                    .relocation_sources
                    .iter()
                    .find(|handle| matches_source(handle))
                    .cloned()
                    .or_else(|| {
                        routes
                            .iter()
                            .filter_map(PostgresAgentStart::active)
                            .find(matches_source)
                    });
                let Some(source) = source else {
                    continue;
                };
                if shed.is_some() {
                    *attempted_shedding.entry(owner).or_default() += 1;
                }
                for (instance, route) in eligible {
                    match route.receive_relocation(leadership, &source, confirm).await {
                        Ok(true) => {
                            if let Some(load) = load.get_mut(&owner) {
                                *load -= size_of(&row.agent);
                            }
                            *load.entry(instance).or_default() += size_of(&row.agent);
                            pass.queued += 1;
                            pass.relocated += 1;
                            pass.shed += usize::from(shed.is_some());
                            break;
                        }
                        Ok(false) => {}
                        Err(error) => {
                            pass.relocation_unconfirmed.push((row.agent.clone(), error));
                            break;
                        }
                    }
                }
                continue;
            }
            eligible.sort_by_key(|(instance, _)| {
                (
                    group_vacancy
                        && admission
                            .get(instance)
                            .copied()
                            .flatten()
                            .is_some_and(|reading| !reading.accepts),
                    Some(*instance) != preferred_owner,
                    load.get(instance).copied().unwrap_or_default(),
                )
            });
            for (instance, route) in eligible {
                match route.request(leadership).await {
                    Ok(true) => {
                        *load.entry(instance).or_default() += size_of(&row.agent);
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
