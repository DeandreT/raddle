//! Compare declared request slices with the actual native runtime registry.

use std::collections::{BTreeMap, btree_map::Entry};

use raddle::routing::{RoutingError, WireMessageType};
use raddle::wire::WireMessage;
use raddle::{Request, Runtime, SubscriptionName};
use serde::Serialize;

/// Contract identity projected from a validated `WireMessage`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Contract {
    name: &'static str,
    version: u32,
}

impl Contract {
    /// Uses the route registry's validation and exact stable version.
    pub fn of<M: WireMessage>() -> Result<Self, RoutingError> {
        let contract = WireMessageType::of::<M>()?;
        Ok(Self {
            name: M::NAME,
            version: contract.version().get(),
        })
    }
}

/// Request semantics supplied by the application. A `Request` implementation
/// alone cannot distinguish a command from a read-only query.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Role {
    /// Command registered on the request runtime.
    Command {
        /// Exact input contract.
        input: Contract,
    },
    /// Query returning one typed read model.
    Query {
        /// Exact input contract.
        input: Contract,
        /// Contract of the registered request's typed reply.
        read_model: Contract,
    },
}

/// A declared slice's request role before inspecting the runtime.
pub struct Declared<'a> {
    /// Exact model identity, also used by specification bindings.
    pub slice: &'a str,
    /// Stable application module label.
    pub module: &'a str,
    /// Application's declared command or query.
    pub role: Role,
}

/// One request verified against the actual runtime registry. The slice and
/// module are explicit application labels, not inferred from Rust type paths.
pub struct Registered<'a> {
    slice: &'a str,
    module: &'a str,
    role: Role,
}

impl<'a> Registered<'a> {
    /// Checks the normal runtime registry without invoking the command, opening
    /// a connection, or claiming that an erased event is emitted.
    pub fn command<M: Request + WireMessage>(
        runtime: &Runtime,
        slice: &'a str,
        module: &'a str,
    ) -> Result<Option<Self>, RoutingError> {
        if !runtime.has_request::<M>() {
            return Ok(None);
        }
        let role = Role::Command {
            input: Contract::of::<M>()?,
        };
        Ok(Some(Self {
            slice,
            module,
            role,
        }))
    }

    /// Checks a normal query registration and derives its exact reply contract
    /// from `Request::Reply`. Queries with erased or untyped replies are not inferred.
    pub fn query<M: Request + WireMessage>(
        runtime: &Runtime,
        slice: &'a str,
        module: &'a str,
    ) -> Result<Option<Self>, RoutingError>
    where
        M::Reply: WireMessage,
    {
        if !runtime.has_request::<M>() {
            return Ok(None);
        }
        let role = Role::Query {
            input: Contract::of::<M>()?,
            read_model: Contract::of::<M::Reply>()?,
        };
        Ok(Some(Self {
            slice,
            module,
            role,
        }))
    }
}

/// Both views are retained, so a diagnostic never replaces a declaration with
/// inferred values.
#[derive(Serialize)]
pub struct SliceReport<'a> {
    /// Exact model identity.
    pub slice: &'a str,
    /// The source declaration, if present.
    pub declared: Option<Snapshot<'a>>,
    /// The checked native registration, if present.
    pub registered: Option<Snapshot<'a>>,
    /// Why the views disagree, absent when both views align.
    pub disagreement: Option<Disagreement>,
}

/// One source's request role and module, usable in offline JSON exports.
#[derive(Eq, PartialEq, Serialize)]
pub struct Snapshot<'a> {
    /// Stable application module label.
    pub module: &'a str,
    /// Known request role; emitted events and aggregate effects are not inferred.
    pub role: &'a Role,
}

/// A request-slice comparison result.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Disagreement {
    /// No supplied registration matched this declaration.
    Unregistered,
    /// An actual registration has no model declaration.
    Undeclared,
    /// The module, role, exact input or exact reply differs.
    Different,
}

/// Invalid or ambiguous inputs must be corrected before the views can be joined.
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error<'a> {
    /// The slice or module label violates the stable native name grammar.
    #[error("invalid runtime model identity: {0}")]
    InvalidIdentity(&'a str),
    /// One source provided multiple records for a single exact slice.
    #[error("ambiguous runtime model slice: {0}")]
    DuplicateSlice(&'a str),
}

/// Joins explicit model slices and checked native registrations by stable ID.
/// An optional exact module filter includes disagreements where either source
/// names that module. This operation does not execute registered handlers.
pub fn describe<'a>(
    declared: &'a [Declared<'a>],
    registered: &'a [Registered<'a>],
    module: Option<&str>,
) -> Result<Vec<SliceReport<'a>>, Error<'a>> {
    let declared = index(
        declared
            .iter()
            .map(|item| (item.slice, item.module, &item.role)),
    )?;
    let mut registered = index(
        registered
            .iter()
            .map(|item| (item.slice, item.module, &item.role)),
    )?;
    let mut reports = BTreeMap::new();
    for (slice, expected) in declared {
        let actual = registered.remove(slice);
        let disagreement = match &actual {
            Some(actual) if actual == &expected => None,
            Some(_) => Some(Disagreement::Different),
            None => Some(Disagreement::Unregistered),
        };
        reports.insert(
            slice,
            SliceReport {
                slice,
                declared: Some(expected),
                registered: actual,
                disagreement,
            },
        );
    }
    for (slice, actual) in registered {
        reports.insert(
            slice,
            SliceReport {
                slice,
                declared: None,
                registered: Some(actual),
                disagreement: Some(Disagreement::Undeclared),
            },
        );
    }
    Ok(reports
        .into_values()
        .filter(|report| {
            module.is_none_or(|module| {
                report
                    .declared
                    .iter()
                    .chain(&report.registered)
                    .any(|item| item.module == module)
            })
        })
        .collect())
}

fn index<'a>(
    items: impl Iterator<Item = (&'a str, &'a str, &'a Role)>,
) -> Result<BTreeMap<&'a str, Snapshot<'a>>, Error<'a>> {
    let mut indexed = BTreeMap::new();
    for (slice, module, role) in items {
        for label in [slice, module] {
            if SubscriptionName::try_new(label).is_err() {
                return Err(Error::InvalidIdentity(label));
            }
        }
        match indexed.entry(slice) {
            Entry::Vacant(entry) => {
                entry.insert(Snapshot { module, role });
            }
            Entry::Occupied(_) => return Err(Error::DuplicateSlice(slice)),
        }
    }
    Ok(indexed)
}
