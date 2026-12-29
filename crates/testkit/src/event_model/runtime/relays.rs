//! Offline relationships between PostgreSQL folds, relays and outbound bindings.

use std::collections::BTreeMap;

use raddle::SubscriptionName;
use raddle_messaging::MessageBus;
use raddle_postgres::events::{Aggregate, EventRelay};
use serde::Serialize;

use super::Contract;

/// An invalid or ambiguous application fold declaration.
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum Error {
    /// The aggregate name is not a stable subscription identifier.
    #[error("invalid aggregate name")]
    InvalidName,
    /// PostgreSQL aggregate epochs must fit a positive signed integer.
    #[error("invalid aggregate epoch")]
    InvalidEpoch,
    /// The fold's event type has no valid wire identity.
    #[error("invalid aggregate event contract")]
    InvalidEvent,
    /// The same aggregate and epoch were supplied more than once.
    #[error("duplicate aggregate fold")]
    DuplicateFold,
}

/// The event accepted by an application aggregate, independent of producers.
#[derive(Debug, Serialize)]
pub struct Fold {
    aggregate: &'static str,
    epoch: u32,
    event: Contract,
}

impl Fold {
    /// Reads the typed PostgreSQL fold without constructing state or calling `apply`.
    pub fn of<A: Aggregate>() -> Result<Self, Error> {
        SubscriptionName::try_new(A::NAME).map_err(|_| Error::InvalidName)?;
        if !(1..=i32::MAX as u32).contains(&A::EPOCH) {
            return Err(Error::InvalidEpoch);
        }
        Ok(Self {
            aggregate: A::NAME,
            epoch: A::EPOCH,
            event: Contract::of::<A::Event>().map_err(|_| Error::InvalidEvent)?,
        })
    }
}

/// Comparison with the relay's typed decoder target, before any mapping.
#[derive(Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FoldMatch {
    /// Aggregate, epoch and event contract agree.
    Exact,
    /// No fold for this aggregate was supplied.
    UnknownAggregate,
    /// Only other aggregate epochs were supplied.
    DifferentEpoch,
    /// This fold accepts another event name.
    DifferentEvent,
    /// The event name agrees but its wire version differs.
    DifferentVersion,
}

/// A configured route match, never an assertion that an event was delivered.
#[derive(Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outbound<'a> {
    /// No usable remote publisher at the relay's destination.
    Unbound,
    /// The exact output contract has no registered publication plan.
    UnknownOutput,
    /// Plans exist only for other versions of the output.
    DifferentVersion,
    /// The plan has no route to the relay's destination.
    NoDirectRoute,
    /// Only a transformed contract reaches the destination.
    Projected,
    /// An exact direct publisher exists but has no external system name.
    Unnamed,
    /// The explicit system belongs to this exact direct publisher.
    Named {
        /// Validated application identifier from the endpoint registration.
        system: &'a str,
    },
}

/// One typed mapping attached to a registered stream relay.
#[derive(Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Relationship<'a> {
    /// Subscription name, without checkpoint or tenant data.
    pub relay: &'a str,
    /// Stable stream contract.
    pub aggregate: &'a str,
    /// Stream epoch, independent of the event version.
    pub epoch: u32,
    /// Mapping input after decoding.
    pub input: Contract,
    /// Nominal successful mapping result.
    pub output: Contract,
    /// Configured remote outbox alias.
    pub destination: &'a str,
    /// Whether this mapping consumes the supplied fold contract.
    pub fold: FoldMatch,
    /// Independent evidence about the destination.
    pub outbound: Outbound<'a>,
}

/// Separate from the slice model: a fold or relay cannot establish which
/// command, if any, emitted an event.
#[derive(Debug, Serialize)]
pub struct Report<'a> {
    /// Typed application declarations, including folds without relays.
    pub folds: Vec<&'a Fold>,
    /// All observed mappings, retaining identical projections across scopes.
    pub relationships: Vec<Relationship<'a>>,
}

/// Compares supplied folds and actual registrations without running a mapper,
/// opening a provider or consulting the application for additional bindings.
pub fn describe<'a>(
    bus: &'a MessageBus,
    folds: &'a [Fold],
    relays: impl IntoIterator<Item = &'a EventRelay>,
) -> Result<Report<'a>, Error> {
    let mut index: BTreeMap<(&'a str, u32), &'a Fold> = BTreeMap::new();
    for fold in folds {
        if index.insert((fold.aggregate, fold.epoch), fold).is_some() {
            return Err(Error::DuplicateFold);
        }
    }
    let mut relationships = Vec::new();
    for relay in relays {
        let (aggregate, epoch) = relay.aggregate();
        let destination = relay.destination();
        for pair in relay.contracts() {
            let input = Contract {
                name: pair.input.0,
                version: pair.input.1,
            };
            let output = Contract {
                name: pair.output.0,
                version: pair.output.1,
            };
            let fold = match index.get(&(aggregate, epoch)) {
                Some(fold) if fold.event.name != input.name => FoldMatch::DifferentEvent,
                Some(fold) if fold.event.version != input.version => FoldMatch::DifferentVersion,
                Some(_) => FoldMatch::Exact,
                None if index.keys().any(|(name, _)| *name == aggregate) => {
                    FoldMatch::DifferentEpoch
                }
                None => FoldMatch::UnknownAggregate,
            };
            relationships.push(Relationship {
                relay: relay.name(),
                aggregate,
                epoch,
                input,
                outbound: outbound(bus, &output, destination),
                output,
                destination,
                fold,
            });
        }
    }
    relationships.sort_unstable();
    Ok(Report {
        folds: index.into_values().collect(),
        relationships,
    })
}

fn outbound<'a>(bus: &'a MessageBus, output: &Contract, destination: &str) -> Outbound<'a> {
    let Ok(system) = bus.publisher_system(destination) else {
        return Outbound::Unbound;
    };
    let Some(plan) = bus.explain_contract(output.name, output.version) else {
        return if bus.routing_plans().any(|plan| plan.contract == output.name) {
            Outbound::DifferentVersion
        } else {
            Outbound::UnknownOutput
        };
    };
    let mut unmatched = Outbound::NoDirectRoute;
    for route in &plan.routes {
        if route.endpoint != destination {
            continue;
        }
        if !route.projections.is_empty()
            || route.contract != output.name
            || route.version != output.version
        {
            unmatched = Outbound::Projected;
            continue;
        }
        return match system {
            Some(system) => Outbound::Named { system },
            None => Outbound::Unnamed,
        };
    }
    unmatched
}
