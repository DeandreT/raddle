//! Scaffold declared Rust slices without editing registered or existing code.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::path::Path;

use raddle::SubscriptionName;
use serde::Serialize;
use tempfile::NamedTempFile;

use super::Slice;

/// Explicit application entry point. The scaffold does not choose a transport.
#[derive(Clone, Copy)]
pub enum Trigger {
    /// A message handled by the bus.
    Message,
    /// An HTTP endpoint the application must register.
    Http,
}

/// Declared role of a slice whose production behavior has not been written.
#[non_exhaustive]
pub enum Shape<'a> {
    /// Mutating command with an explicit trigger.
    Command(Option<Trigger>),
    /// Read-only query with an explicit trigger.
    Query(Option<Trigger>),
    /// One automation handler for all declared event contracts.
    Automation(&'a [&'a str]),
    /// Aggregate skeleton with strongly typed identity and event dispatch.
    Aggregate(&'a [&'a str]),
}

/// A scaffold request for one slice in the specification model.
pub struct Declaration<'a> {
    /// Exact model slice, independent of module and filename.
    pub slice: &'a Slice<'a>,
    /// Explicit scaffold shape.
    pub shape: Shape<'a>,
}

impl<'a> Declaration<'a> {
    /// Lists aggregate events for which the application reports no `apply`
    /// implementation on this slice. Supply the implemented event IDs for this
    /// aggregate only. Valid extra IDs are ignored; duplicates count once.
    ///
    /// Returns sorted, exact IDs without inspecting files or invoking code.
    /// An empty difference establishes no runtime registration. Rejects
    /// non-aggregates, missing declarations and invalid native identifiers.
    pub fn missing_aggregate_events(&self, implemented: &[&str]) -> Result<Vec<&'a str>, Status> {
        let Shape::Aggregate(events) = &self.shape else {
            return Err(Status::NotAggregate);
        };
        if SubscriptionName::try_new(self.slice.id).is_err() {
            return Err(Status::InvalidIdentity);
        }
        if events.is_empty() {
            return Err(Status::MissingEvents);
        }
        let mut missing = event_ids(events)?;
        for event in event_ids(implemented)? {
            missing.remove(event);
        }
        Ok(missing.into_iter().collect())
    }
}

fn event_ids<'a>(events: &[&'a str]) -> Result<BTreeSet<&'a str>, Status> {
    let ids: BTreeSet<_> = events.iter().copied().collect();
    if ids
        .iter()
        .any(|event| SubscriptionName::try_new(*event).is_err())
    {
        return Err(Status::InvalidIdentity);
    }
    Ok(ids)
}

/// Result of considering one declared slice.
#[derive(Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Status {
    /// New standalone Rust skeleton was written.
    Written {
        /// Filename relative to the selected output directory.
        file: String,
    },
    /// Existing file was kept byte for byte; add missing methods manually.
    Exists {
        /// Filename relative to the selected output directory.
        file: String,
    },
    /// Caller reports a registered implementation for this exact slice.
    Implemented,
    /// No trigger was declared; no entry point is guessed.
    UnknownTrigger,
    /// No aggregate events were declared; add apply methods manually.
    MissingEvents,
    /// Slice or event contract is not a valid stable native identifier.
    InvalidIdentity,
    /// Multiple declarations use this slice ID.
    DuplicateSlice,
    /// An aggregate event comparison was requested for a different shape.
    NotAggregate,
}

/// One machine-readable result keyed by an exact slice ID.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Notice<'a> {
    /// Exact ID from the declared model.
    pub slice: &'a str,
    /// What happened to the slice.
    #[serde(flatten)]
    pub status: Status,
}

/// Writes declared-only slices to an existing user-selected directory. Supply
/// implementation IDs from the application, not from its specification tests.
/// Results are in stable slice-ID order. A write error stops the run; completed
/// files remain valid and retrying never replaces them.
pub fn write_missing<'a>(
    directory: &Path,
    declarations: &[Declaration<'a>],
    implemented: &[&str],
) -> io::Result<Vec<Notice<'a>>> {
    let mut by_slice = BTreeMap::new();
    for declaration in declarations {
        by_slice
            .entry(declaration.slice.id)
            .and_modify(|unique| *unique = None)
            .or_insert(Some(&declaration.shape));
    }
    let implemented: BTreeSet<_> = implemented.iter().copied().collect();
    by_slice
        .into_iter()
        .map(|(slice, shape)| {
            let status = match shape {
                None => Status::DuplicateSlice,
                Some(_) if SubscriptionName::try_new(slice).is_err() => Status::InvalidIdentity,
                Some(_) if implemented.contains(slice) => Status::Implemented,
                Some(shape) => match render(slice, shape) {
                    Err(status) => status,
                    Ok(source) => persist(directory, slice, &source)?,
                },
            };
            Ok(Notice { slice, status })
        })
        .collect()
}

fn persist(directory: &Path, slice: &str, source: &str) -> io::Result<Status> {
    let file = format!("slice-{slice}.rs");
    let mut temporary = NamedTempFile::new_in(directory)?;
    temporary.write_all(source.as_bytes())?;
    match temporary.persist_noclobber(directory.join(&file)) {
        Ok(_) => Ok(Status::Written { file }),
        Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => {
            Ok(Status::Exists { file })
        }
        Err(error) => Err(error.error),
    }
}

fn render(slice: &str, shape: &Shape<'_>) -> Result<String, Status> {
    let mut source = format!(
        "// Implementation skeleton. Decide behavior and register it in the application.\n\
         pub const SLICE_ID: &str = {slice:?};\n\
         #[derive(Debug, Eq, PartialEq)]\n\
         pub struct Unimplemented;\n\n"
    );
    match shape {
        Shape::Command(trigger) | Shape::Query(trigger) => {
            let trigger = match trigger {
                Some(Trigger::Message) => "message",
                Some(Trigger::Http) => "http",
                None => return Err(Status::UnknownTrigger),
            };
            source.push_str(&format!("pub const TRIGGER: &str = {trigger:?};\n\n"));
            if matches!(shape, Shape::Command(_)) {
                source.push_str(COMMAND);
            } else {
                source.push_str(QUERY);
            }
        }
        Shape::Automation(events) | Shape::Aggregate(events) => {
            if events.is_empty() {
                return Err(if matches!(shape, Shape::Automation(_)) {
                    Status::UnknownTrigger
                } else {
                    Status::MissingEvents
                });
            }
            let events = event_ids(events)?;
            source.push_str("pub enum Event {\n");
            for (index, event) in events.into_iter().enumerate() {
                source.push_str(&format!("    /// Contract `{event}`.\n    Event{index},\n"));
            }
            source.push_str("}\n\n");
            if matches!(shape, Shape::Automation(_)) {
                source.push_str(AUTOMATION);
            } else {
                source.push_str(AGGREGATE);
            }
        }
    }
    Ok(source)
}

const COMMAND: &str = "\
pub struct AggregateId(pub [u8; 16]);

pub struct Command {
    pub id: AggregateId,
}

pub fn handle(_command: Command) -> Result<(), Unimplemented> {
    Err(Unimplemented)
}
";

const QUERY: &str = "\
pub struct DocumentId(pub [u8; 16]);

pub struct ReadModel;

pub fn query(_id: DocumentId) -> Result<ReadModel, Unimplemented> {
    Err(Unimplemented)
}
";

const AUTOMATION: &str = "\
pub fn handle(_event: Event) -> Result<(), Unimplemented> {
    Err(Unimplemented)
}
";

const AGGREGATE: &str = "\
pub struct AggregateId(pub [u8; 16]);

pub struct Aggregate {
    pub id: AggregateId,
}

impl Aggregate {
    pub fn apply(&mut self, _event: Event) -> Result<(), Unimplemented> {
        Err(Unimplemented)
    }
}
";
