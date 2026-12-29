use super::*;
use crate::postgres_agent_start::ReservedStart;
use raddle_postgres::cluster::{Assignment, ListenerMove, Member, MovePhase};

pub(super) struct Participant {
    route: PostgresAgentStart,
    reserved: Option<(ListenerMove, ReservedStart)>,
    draining: Option<ListenerMove>,
}

impl PostgresAgentPlacement {
    /// Let this member participate in directed moves for one local,
    /// one-shot listener. Both endpoints must opt in before the move.
    pub fn enable_listener_handoff(&mut self, agent: &str) -> Result<(), HostError> {
        let route = self
            .routes
            .get(agent)
            .and_then(|routes| {
                routes.iter().find(|route| {
                    let (_, node) = route.placement_target();
                    route.listener
                        && node.instance() == self.member.instance()
                        && node.namespace() == self.member.namespace()
                })
            })
            .ok_or(HostError::Invalid("expected a local startable listener"))?;
        if self.member.mode() != MemberMode::Serving
            || self.cluster.is_projection_view(agent)
            || self.handoffs.contains_key(agent)
        {
            return Err(HostError::Invalid("invalid or duplicate listener handoff"));
        }
        self.handoffs.insert(
            agent.into(),
            Participant {
                route: route.clone(),
                reserved: None,
                draining: None,
            },
        );
        Ok(())
    }

    /// Offer a single unpinned listener to a caller-selected destination
    /// only if the live weighted load gap is at least two. The database
    /// validates role, pins and both lease epochs.
    /// Success only offers a move. Continue ticking on both participants.
    pub async fn direct_listener(
        &mut self,
        source: &Assignment,
        destination: &Member,
        ttl: Duration,
    ) -> Result<(), ClusterError> {
        let leadership = self.leadership.as_ref().ok_or(ClusterError::StaleLease)?;
        if self.group_sizes.contains_key(&source.agent)
            || self.companions.contains_key(&source.agent)
            || self.projection_stores.contains_key(&source.agent)
            || self.durability_stores.contains_key(&source.agent)
        {
            return Err(ClusterError::Invalid("expected an ordinary listener"));
        }
        let assignments = self.cluster.assignments_with_pins(256).await?;
        let owner = source.owner.ok_or(ClusterError::StaleLease)?;
        if !assignments.iter().any(|(row, pin)| {
            row.live
                && row.agent == source.agent
                && row.owner == Some(owner)
                && row.epoch == source.epoch
                && pin.is_none()
        }) {
            return Err(ClusterError::StaleLease);
        }
        let load = |instance| {
            assignments
                .iter()
                .map(|(row, _)| row)
                .filter(|row| row.live && row.agent != LEADER_AGENT && row.owner == Some(instance))
                .map(|row| self.weight(&row.agent))
                .sum::<usize>()
        };
        if !improves_balance(load(owner), load(destination.instance)) {
            return Err(ClusterError::Invalid(
                "listener move would not improve balance",
            ));
        }
        if let Some(capacity) = &mut self.capacity {
            let reading = self
                .routes
                .get(&source.agent)
                .into_iter()
                .flatten()
                .map(|route| route.placement_target().1)
                .find(|node| node.instance() == destination.instance)
                .and_then(|node| capacity.observe(node));
            if reading.is_none_or(|r| !r.accepts) {
                return Err(ClusterError::Invalid(
                    "destination cannot accept a listener",
                ));
            }
        }
        self.cluster
            .offer_listener_move(leadership, source, destination, ttl)
            .await
    }

    pub(super) async fn advance_listener_moves(
        &mut self,
        pass: &mut PostgresAgentPlacementPass,
    ) -> Result<(), ClusterError> {
        if self.handoffs.is_empty() {
            return Ok(());
        }
        let plans = self.cluster.listener_moves(&self.member).await?;
        for (name, participant) in &mut self.handoffs {
            let plan = plans.iter().find(|p| p.agent() == name);
            if participant
                .reserved
                .as_ref()
                .is_some_and(|(held, _)| plan.is_none_or(|p| !p.same_plan(held)))
            {
                participant.reserved = None;
            }
            if participant
                .draining
                .as_ref()
                .is_some_and(|held| plan.is_none_or(|p| !p.same_plan(held)))
            {
                participant.draining = None;
            }
            let Some(plan) = plan else { continue };
            if plan.incoming(&self.member)
                && let Some(capacity) = &mut self.capacity
                && capacity.observe(&self.member).is_none_or(|r| !r.accepts)
            {
                pass.unplaced
                    .push((name.clone(), UnplacedAgent::AwaitingCapacity));
                continue;
            }
            match participant.advance(&self.cluster, &self.member, plan).await {
                Ok(true) => {
                    pass.queued += 1;
                    pass.relocated += 1;
                }
                Ok(false) => {}
                Err(error) => pass.relocation_unconfirmed.push((name.clone(), error)),
            }
        }
        Ok(())
    }
}

impl Participant {
    async fn advance(
        &mut self,
        cluster: &Cluster,
        member: &Node,
        plan: &ListenerMove,
    ) -> Result<bool, PostgresAgentStopError> {
        if plan.incoming(member) {
            match plan.phase() {
                MovePhase::Offered => {
                    self.reserved = None;
                    let Some(slot) = self.route.reserve() else {
                        return Ok(false);
                    };
                    self.reserved = Some((plan.clone(), slot));
                    cluster.reserve_listener_move(plan, member).await?;
                }
                MovePhase::Joined => {
                    let Some((_, slot)) = &self.reserved else {
                        return Err(PostgresAgentStopError::Unconfirmed);
                    };
                    if !slot.open() {
                        return Err(PostgresAgentStopError::Unconfirmed);
                    }
                    let lease = cluster.accept_listener_move(plan, member).await?;
                    let (_, slot) = self
                        .reserved
                        .take()
                        .ok_or(PostgresAgentStopError::Unconfirmed)?;
                    if !slot.queue(cluster, lease).await? {
                        return Err(PostgresAgentStopError::Unconfirmed);
                    }
                    return Ok(true);
                }
                MovePhase::Reserved => {}
            }
            return Ok(false);
        }
        if plan.phase() != MovePhase::Reserved {
            return Ok(false);
        }
        let Some(source) = self
            .route
            .active()
            .filter(|source| plan.matches_source(&source.lease))
        else {
            return Ok(false);
        };
        if self.draining.is_none() {
            if *source.stop.borrow() || source.joined.borrow().is_some() {
                return Err(PostgresAgentStopError::Unconfirmed);
            }
            cluster.validate_listener_stop(plan, &source.lease).await?;
            self.draining = Some(plan.clone());
            source.stop.send_replace(true);
        }
        // Never wait for a handler here. The Host publishes the outcome only
        // after the task exits, including its awaited provider withdrawal.
        let result = *source.joined.borrow();
        match result {
            Some(Ok(())) => cluster.confirm_listener_stop(plan, &source.lease).await?,
            Some(Err(reason)) => return Err(PostgresAgentStopError::TaskFailed(reason)),
            None if source.joined.has_changed().is_err() => {
                return Err(PostgresAgentStopError::Unconfirmed);
            }
            None => {}
        }
        Ok(false)
    }
}
