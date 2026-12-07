//! Typed event streams on the existing single-file inbox/outbox transaction.

use raddle::wire::{Codecs, Envelope, EnvelopeLimits, WireError, WireMessage};
use sqlx::SqliteConnection;
use uuid::Uuid;

use crate::{Error, Scope};

mod boundary;
pub(super) use boundary::load_boundary;
pub use boundary::{
    Boundary, BoundaryDecision, BoundaryEvent, BoundaryExistence, LoadedBoundary, TaggedEvent,
    TaggedWrite,
};

const MAX_EVENTS: usize = 256;

/// An event persistence or optimistic concurrency failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EventError {
    /// SQLite could not execute the operation.
    #[error("SQLite event operation failed")]
    Database(#[from] sqlx::Error),
    /// The enclosing transaction is already rollback-only.
    #[error("SQLite event transaction unavailable")]
    Transaction(#[from] Error),
    /// Event envelope validation or encoding failed.
    #[error("event wire conversion failed")]
    Wire(#[from] WireError),
    /// A stream identity or operation argument was invalid.
    #[error("invalid event operation: {0}")]
    Invalid(&'static str),
    /// The stream already exists or does not have the expected revision.
    #[error("event stream revision conflict (actual revision {actual})")]
    RevisionConflict {
        /// Requested revision condition.
        expected: ExpectedRevision,
        /// Current revision, or zero if there is no stream.
        actual: u64,
    },
    /// The stream's immutable aggregate contract or epoch does not match.
    #[error("event stream aggregate contract or epoch differs")]
    AggregateMismatch,
    /// An event UUID already exists in this tenant.
    #[error("event identity already exists")]
    DuplicateEvent,
    /// Events or revisions stored for this stream are inconsistent.
    #[error("event stream has a revision gap or inconsistent metadata")]
    RevisionGap,
    /// The chosen fold budget would leave the aggregate incomplete.
    #[error("event stream exceeds fold limit")]
    FoldLimit,
    /// The aggregate or application declined the transition.
    #[error("event decision rejected: {0}")]
    Rejected(&'static str),
    /// No events matched when the boundary required an existing event.
    #[error("event boundary has no matching events")]
    BoundaryMissing,
    /// A complete result exceeded the caller's fold budget.
    #[error("event boundary exceeds load limit")]
    BoundaryLimit,
    /// A matching event was committed since the boundary was loaded.
    #[error("event boundary changed since it was loaded")]
    BoundaryConflict,
}

/// Explicit optimistic concurrency; unconditional append is unsupported.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExpectedRevision {
    /// Starts a stream only if it does not exist.
    NoStream,
    /// Appends at the existing positive stream revision.
    Exact(u64),
}

/// A tenant-scoped stream UUID with an immutable aggregate contract and epoch.
///
/// Obtain the tenant from trusted application configuration or the active
/// [`Scope`], never from message metadata. A worker can only write its own tenant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventStream {
    tenant: String,
    id: Uuid,
    aggregate: String,
    epoch: u32,
}

impl EventStream {
    /// Validates the namespace, stream UUID, aggregate contract and epoch.
    pub fn new(tenant: &str, id: Uuid, aggregate: &str, epoch: u32) -> Result<Self, EventError> {
        if tenant.is_empty() || tenant.len() > 128 {
            return Err(EventError::Invalid("invalid tenant"));
        }
        raddle::SubscriptionName::try_new(aggregate)
            .map_err(|_| EventError::Invalid("invalid aggregate contract"))?;
        if id.is_nil() || epoch == 0 || epoch > i32::MAX as u32 {
            return Err(EventError::Invalid("invalid stream identity or epoch"));
        }
        Ok(Self {
            tenant: tenant.into(),
            id,
            aggregate: aggregate.into(),
            epoch,
        })
    }

    /// Builds a stream using the aggregate's stable contract and epoch.
    pub fn for_aggregate<A: Aggregate>(tenant: &str, id: Uuid) -> Result<Self, EventError> {
        Self::new(tenant, id, A::NAME, A::EPOCH)
    }
}

/// A deterministic typed state machine. Use a wire enum for multiple event kinds.
pub trait Aggregate: Default {
    /// Immutable aggregate contract.
    const NAME: &'static str;
    /// Immutable aggregate epoch.
    const EPOCH: u32;
    /// Versioned event wire contract.
    type Event: WireMessage;

    /// Folds one event without external effects.
    fn apply(&mut self, event: Self::Event) -> Result<(), EventError>;
}

/// Folded state and the exact stream revision it represents.
pub struct Rehydrated<A> {
    /// Reconstituted application state.
    pub state: A,
    /// Last applied stream revision.
    pub revision: u64,
}

/// One original event at its positive stream revision.
#[derive(Clone, Debug)]
pub struct RecordedEvent {
    /// Contiguous position within this stream.
    pub revision: u64,
    /// Canonical event UUID, contract, wire version and body, with its metadata.
    pub envelope: Envelope,
}

/// A page and the committed stream revision from the same read snapshot.
#[derive(Clone, Debug)]
pub struct EventPage {
    /// Stream head at the time of the read, which may be beyond this page.
    pub revision: u64,
    /// Events in ascending revision order.
    pub events: Vec<RecordedEvent>,
}

impl Scope<'_> {
    /// Folds the stream on the current connection, including uncommitted events
    /// in this scope. Never returns a partial aggregate. Use an explicit codec
    /// registry to upcast older persisted events.
    pub async fn rehydrate<A: Aggregate>(
        &mut self,
        stream: &EventStream,
        codecs: &Codecs,
        max_events: u32,
    ) -> Result<Option<Rehydrated<A>>, EventError> {
        if self.tenant().is_some_and(|tenant| tenant != stream.tenant) {
            return Err(EventError::Invalid(
                "event stream is outside the worker tenant",
            ));
        }
        if stream.aggregate != A::NAME || stream.epoch != A::EPOCH {
            return Err(EventError::AggregateMismatch);
        }
        if max_events == 0 {
            return Err(EventError::Invalid("invalid event fold limit"));
        }
        let connection = self.connection();
        let Some(revision) = stream_revision(connection, stream, &stream.id.to_string()).await?
        else {
            return Ok(None);
        };
        if revision > u64::from(max_events) {
            return Err(EventError::FoldLimit);
        }
        let mut state = A::default();
        let mut cursor = 0;
        while cursor < revision {
            let page = load_page(connection, stream, cursor, MAX_EVENTS as u32)
                .await?
                .filter(|page| page.revision == revision)
                .ok_or(EventError::RevisionGap)?;
            for event in page.events {
                state.apply(codecs.decode::<A::Event>(&event.envelope)?)?;
                cursor = event.revision;
            }
        }
        Ok(Some(Rehydrated { state, revision }))
    }

    /// Loads an aggregate and appends the events returned by a pure decision.
    /// The callback receives `None` for a new stream. An empty decision does
    /// not create or advance a stream. Failures make this scope rollback-only.
    pub async fn decide<A: Aggregate>(
        &mut self,
        stream: &EventStream,
        codecs: &Codecs,
        max_events: u32,
        decision: impl FnOnce(Option<&A>) -> Result<Vec<A::Event>, EventError>,
    ) -> Result<u64, EventError> {
        let operation = self.write_operation()?;
        let result = async {
            let prior = operation
                .scope
                .rehydrate::<A>(stream, codecs, max_events)
                .await?;
            let events = decision(prior.as_ref().map(|value| &value.state))?;
            let revision = prior.map_or(0, |value| value.revision);
            if events.is_empty() {
                return Ok(revision);
            }
            let expected = if revision == 0 {
                ExpectedRevision::NoStream
            } else {
                ExpectedRevision::Exact(revision)
            };
            operation
                .scope
                .append_messages(stream, expected, &events)
                .await
        }
        .await;
        operation.finish(result)
    }

    /// Starts or appends 1 through 256 typed messages on this exact transaction.
    /// Returns the new stream revision, which remains provisional until commit.
    /// Generates event UUIDs; use [`Self::append_events`] for caller-owned IDs.
    /// A failed or cancelled write makes the scope rollback-only.
    pub async fn append_messages<M: WireMessage>(
        &mut self,
        stream: &EventStream,
        expected: ExpectedRevision,
        messages: &[M],
    ) -> Result<u64, EventError> {
        let operation = self.write_operation()?;
        let result = async {
            validate_append(expected, messages.len())?;
            let events = messages
                .iter()
                .map(Envelope::encode)
                .collect::<Result<Vec<_>, _>>()?;
            append(operation.scope, stream, expected, events.iter()).await
        }
        .await;
        operation.finish(result)
    }

    /// Starts or appends 1 through 256 canonical event envelopes, retaining
    /// their UUIDs and wire versions. Envelopes must be readable within the
    /// default wire limits used by [`crate::Store::load_events`]. A reused
    /// tenant/event UUID is a conflict.
    /// The new revision is provisional until commit. A failed or cancelled
    /// write makes the scope rollback-only, even if the caller catches the error.
    pub async fn append_events(
        &mut self,
        stream: &EventStream,
        expected: ExpectedRevision,
        events: &[Envelope],
    ) -> Result<u64, EventError> {
        let operation = self.write_operation()?;
        let result = async {
            validate_append(expected, events.len())?;
            append(operation.scope, stream, expected, events.iter()).await
        }
        .await;
        operation.finish(result)
    }
}

fn validate_append(expected: ExpectedRevision, count: usize) -> Result<(), EventError> {
    if !(1..=MAX_EVENTS).contains(&count)
        || matches!(expected, ExpectedRevision::Exact(n) if n == 0 || n > i64::MAX as u64)
    {
        return Err(EventError::Invalid(
            "invalid append size or expected revision",
        ));
    }
    Ok(())
}

async fn append<'event>(
    scope: &mut Scope<'_>,
    stream: &EventStream,
    expected: ExpectedRevision,
    events: impl ExactSizeIterator<Item = &'event Envelope>,
) -> Result<u64, EventError> {
    if scope.tenant().is_some_and(|tenant| tenant != stream.tenant) {
        return Err(EventError::Invalid(
            "event stream is outside the worker tenant",
        ));
    }
    let connection = scope.connection();
    let id = stream.id.to_string();
    let current = stream_revision(connection, stream, &id).await?;
    let actual = current.unwrap_or(0);
    let matches = match expected {
        ExpectedRevision::NoStream => current.is_none(),
        ExpectedRevision::Exact(revision) => revision == actual,
    };
    if !matches {
        return Err(EventError::RevisionConflict { expected, actual });
    }
    let revision = actual
        .checked_add(events.len() as u64)
        .filter(|revision| *revision <= i64::MAX as u64)
        .ok_or(EventError::Invalid("stream revision exhausted"))?;
    // Worker and Store::begin scopes already hold SQLite's single writer lock.
    // An externally enrolled deferred transaction with an older snapshot fails
    // on writer upgrade rather than overwriting the newer committed revision.
    if current.is_none() {
        sqlx::query("INSERT INTO raddle_event_streams(tenant,stream_id,aggregate_contract,epoch,revision) VALUES(?,?,?,?,?)")
            .bind(&stream.tenant).bind(&id).bind(&stream.aggregate).bind(i64::from(stream.epoch))
            .bind(revision as i64).execute(&mut *connection).await?;
    } else {
        sqlx::query("UPDATE raddle_event_streams SET revision=? WHERE tenant=? AND stream_id=?")
            .bind(revision as i64)
            .bind(&stream.tenant)
            .bind(&id)
            .execute(&mut *connection)
            .await?;
    }
    for (index, event) in events.enumerate() {
        let bytes = event.to_vec()?;
        // Public constructors can accept envelopes the store's decoder rejects.
        decode_event(&bytes)?;
        let inserted = sqlx::query("INSERT INTO raddle_events(tenant,stream_id,revision,event_id,envelope) VALUES(?,?,?,?,?) ON CONFLICT(tenant,event_id) DO NOTHING")
            .bind(&stream.tenant).bind(&id).bind((actual + index as u64 + 1) as i64)
            .bind(event.id().to_string()).bind(bytes).execute(&mut *connection).await?;
        if inserted.rows_affected() != 1 {
            return Err(EventError::DuplicateEvent);
        }
    }
    Ok(revision)
}

async fn stream_revision(
    connection: &mut SqliteConnection,
    stream: &EventStream,
    id: &str,
) -> Result<Option<u64>, EventError> {
    let row: Option<(String, i64, i64)> = sqlx::query_as(
        "SELECT aggregate_contract,epoch,revision FROM raddle_event_streams WHERE tenant=? AND stream_id=?",
    )
    .bind(&stream.tenant)
    .bind(id)
    .fetch_optional(connection)
    .await?;
    row.map(|(aggregate, epoch, revision)| {
        if aggregate != stream.aggregate || epoch != i64::from(stream.epoch) {
            return Err(EventError::AggregateMismatch);
        }
        u64::try_from(revision)
            .ok()
            .filter(|revision| *revision > 0)
            .ok_or(EventError::RevisionGap)
    })
    .transpose()
}

pub(super) async fn load_page(
    connection: &mut SqliteConnection,
    stream: &EventStream,
    after_revision: u64,
    limit: u32,
) -> Result<Option<EventPage>, EventError> {
    if after_revision > i64::MAX as u64 || !(1..=MAX_EVENTS as u32).contains(&limit) {
        return Err(EventError::Invalid("invalid revision or page size"));
    }
    let id = stream.id.to_string();
    let Some(revision) = stream_revision(connection, stream, &id).await? else {
        return Ok(None);
    };
    let rows: Vec<(i64, String, Vec<u8>)> = sqlx::query_as(
        "SELECT revision,event_id,envelope FROM raddle_events
         WHERE tenant=? AND stream_id=? AND revision>? ORDER BY revision LIMIT ?",
    )
    .bind(&stream.tenant)
    .bind(&id)
    .bind(after_revision as i64)
    .bind(i64::from(limit))
    .fetch_all(connection)
    .await?;
    let expected_count = revision
        .saturating_sub(after_revision)
        .min(u64::from(limit));
    if rows.len() as u64 != expected_count {
        return Err(EventError::RevisionGap);
    }
    let events = rows
        .into_iter()
        .enumerate()
        .map(|(index, (revision, id, bytes))| {
            let envelope = decode_event(&bytes)?;
            if revision != (after_revision + index as u64 + 1) as i64
                || Uuid::parse_str(&id).ok() != Some(envelope.id())
            {
                return Err(EventError::RevisionGap);
            }
            Ok(RecordedEvent {
                revision: revision as u64,
                envelope,
            })
        })
        .collect::<Result<_, EventError>>()?;
    Ok(Some(EventPage { revision, events }))
}

fn decode_event(bytes: &[u8]) -> Result<Envelope, WireError> {
    Envelope::from_slice(bytes, EnvelopeLimits::default())
}
