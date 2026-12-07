use raddle::wire::{Codecs, Envelope, WireMessage};
use sqlx::PgConnection;

use super::{
    AppendResult, EventError, EventOperation, EventStream, ExpectedRevision, RecordedEvent,
    page_valid, recorded, tenant_valid,
};
use crate::{Delivery, Error, HandlerFailure, Scope, Worker};

/// Event and explicit application tags, independent of transport header claims.
#[derive(Clone, Copy)]
pub struct TaggedEvent<'a> {
    /// Original event envelope stored without modification.
    pub envelope: &'a Envelope,
    /// Between one and sixteen exact tags.
    pub tags: &'a [&'a str],
}

/// An owned event the checked boundary handler appends as part of its decision.
pub struct TaggedWrite {
    /// The event envelope.
    pub envelope: Envelope,
    /// Exact tags for the event.
    pub tags: Vec<String>,
}

/// Outputs produced by a boundary decider. The events and any outbox
/// effects share the receiving worker's transaction and trusted tenant.
pub struct BoundaryDecision {
    /// Stream for the append; must belong to the worker's tenant.
    pub stream: EventStream,
    /// Optimistic concurrency rule for the target stream.
    pub expected: ExpectedRevision,
    /// Events and tags for the append.
    pub events: Vec<TaggedWrite>,
    /// Envelope and independently configured destinations for outgoing effects.
    pub outgoing: Vec<(Envelope, Vec<Delivery>)>,
}

/// What a write decision requires when no events match the tag query.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum BoundaryExistence {
    /// Permit a first write using an empty boundary.
    AllowEmpty,
    /// Require at least one previously recorded matching event.
    RequireExisting,
}

pub(super) struct BoundaryFence {
    tenant: String,
    tags: Vec<String>,
    through: i64,
}

impl BoundaryFence {
    pub(super) async fn check(&self, connection: &mut PgConnection) -> Result<(), EventError> {
        // The append already holds the same tenant counter row that every
        // event writer must update. No matching event can commit between this
        // check and the surrounding transaction's commit.
        let changed: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM raddle_events
                           WHERE tenant=$1 AND tenant_position>$2 AND boundary_tags && $3)",
        )
        .bind(&self.tenant)
        .bind(self.through)
        .bind(&self.tags)
        .fetch_one(connection)
        .await?;
        if changed {
            return Err(EventError::BoundaryConflict);
        }
        Ok(())
    }
}

/// A bounded snapshot of a tag query, borrowing its originating business scope.
///
/// Fold the events in tenant commit order, then call [`Self::append`] to
/// persist the decision. Any error from appending poisons the original scope,
/// so application writes and outbox deliveries cannot commit on a stale decision.
pub struct LoadedBoundary<'scope, 'connection> {
    scope: &'scope mut Scope<'connection>,
    fence: BoundaryFence,
    events: Vec<RecordedEvent>,
}

impl LoadedBoundary<'_, '_> {
    /// Each original event matching at least one of the query's exact tags,
    /// once and in tenant commit order, across streams.
    pub fn events(&self) -> &[RecordedEvent] {
        &self.events
    }

    /// Appends decision events to one stream in the authorized tenant. This
    /// checks for new boundary events while holding the tenant writer lock.
    /// Outgoing messages staged on the original scope use the same commit.
    pub async fn append(
        self,
        stream: &EventStream,
        expected: ExpectedRevision,
        events: &[TaggedEvent<'_>],
    ) -> Result<AppendResult, EventError> {
        let operation = EventOperation::new(self.scope);
        let result = async {
            if stream.tenant() != self.fence.tenant {
                return Err(EventError::Invalid("event boundary tenant differs"));
            }
            validate_events(events)?;
            if !events.iter().any(|event| {
                event
                    .tags
                    .iter()
                    .any(|tag| self.fence.tags.iter().any(|requested| requested == *tag))
            }) {
                return Err(EventError::Invalid(
                    "no appended event changes the loaded boundary",
                ));
            }
            operation
                .scope
                .append_events_inner(stream, expected, events.iter().copied(), Some(&self.fence))
                .await
        }
        .await;
        operation.finish(result)
    }
}

impl<'connection> Scope<'connection> {
    /// Appends tagged events without a preceding cross-stream decision.
    /// Ordinary stream optimistic concurrency and atomicity still apply.
    pub async fn append_tagged_events(
        &mut self,
        stream: &EventStream,
        expected: ExpectedRevision,
        events: &[TaggedEvent<'_>],
    ) -> Result<AppendResult, EventError> {
        let operation = EventOperation::new(self);
        let result = async {
            validate_events(events)?;
            operation
                .scope
                .append_events_inner(stream, expected, events.iter().copied(), None)
                .await
        }
        .await;
        operation.finish(result)
    }

    /// Loads a cross-stream write boundary for the explicit, trusted tenant.
    /// The query matches any supplied tag. A result larger than `limit` fails
    /// rather than silently folding an incomplete boundary.
    pub async fn load_boundary(
        &mut self,
        tenant: &str,
        tags: &[&str],
        existence: BoundaryExistence,
        limit: u32,
    ) -> Result<LoadedBoundary<'_, 'connection>, EventError> {
        let operation = EventOperation::new(self);
        let result = async {
            tenant_valid(tenant)?;
            if operation
                .scope
                .tenant()
                .is_some_and(|trusted| trusted != tenant)
            {
                return Err(EventError::Invalid("boundary is outside the worker tenant"));
            }
            page_valid(0, limit)?;
            validate_tags(tags)?;
            let through =
                sqlx::query_scalar("SELECT position FROM raddle_event_tenants WHERE tenant=$1")
                    .bind(tenant)
                    .fetch_optional(operation.scope.connection())
                    .await?
                    .unwrap_or(0);
            let rows = sqlx::query(
                "SELECT e.*,s.aggregate_contract,s.epoch
                 FROM raddle_events e JOIN raddle_event_streams s USING(tenant,stream_id)
                 WHERE e.tenant=$1 AND e.tenant_position<=$2 AND e.boundary_tags && $3
                 ORDER BY e.tenant_position LIMIT $4",
            )
            .bind(tenant)
            .bind(through)
            .bind(tags)
            .bind(i64::from(limit) + 1)
            .fetch_all(operation.scope.connection())
            .await?;
            if rows.len() > limit as usize {
                return Err(EventError::BoundaryLimitExceeded);
            }
            if rows.is_empty() && existence == BoundaryExistence::RequireExisting {
                return Err(EventError::BoundaryMissing);
            }
            let events = rows
                .into_iter()
                .map(recorded)
                .collect::<Result<Vec<_>, _>>()?;
            Ok((through, events))
        }
        .await;
        let (through, events) = operation.finish(result)?;
        Ok(LoadedBoundary {
            scope: self,
            fence: BoundaryFence {
                tenant: tenant.to_owned(),
                tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
                through,
            },
            events,
        })
    }
}

impl Worker {
    /// Registers a typed PostgreSQL boundary handler. The query is built from
    /// the incoming command, then the decider receives the bounded cross-stream
    /// snapshot before any events or outgoing effects are staged. The tenant
    /// is supplied by the worker, never by the command or envelope metadata.
    pub fn handle_boundary<M, Q, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        existence: BoundaryExistence,
        limit: u32,
        query: Q,
        decide: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        Q: Fn(&M) -> Vec<String> + Send + Sync + 'static,
        F: Fn(M, &[RecordedEvent]) -> Result<BoundaryDecision, HandlerFailure>
            + Send
            + Sync
            + 'static,
    {
        page_valid(0, limit).map_err(|_| Error::Invalid("invalid boundary handler load limit"))?;
        let query = std::sync::Arc::new(query);
        let decide = std::sync::Arc::new(decide);
        let source = subscription.to_owned();
        self.handle::<M, _>(subscription, codecs, move |command, scope| {
            let query = query.clone();
            let decide = decide.clone();
            let source = source.clone();
            Box::pin(async move {
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                let tags = query(&command);
                let tags = tags.iter().map(String::as_str).collect::<Vec<_>>();
                let loaded = scope
                    .load_boundary(&tenant, &tags, existence, limit)
                    .await
                    .map_err(disposition)?;
                let decision = decide(command, loaded.events())?;
                let tags = decision
                    .events
                    .iter()
                    .map(|event| event.tags.iter().map(String::as_str).collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                let append = decision
                    .events
                    .iter()
                    .zip(&tags)
                    .map(|(event, tags)| TaggedEvent {
                        envelope: &event.envelope,
                        tags,
                    })
                    .collect::<Vec<_>>();
                loaded
                    .append(&decision.stream, decision.expected, &append)
                    .await
                    .map_err(disposition)?;
                for (envelope, deliveries) in decision.outgoing {
                    scope
                        .stage(&source, &tenant, &envelope, &deliveries)
                        .await
                        .map_err(|_| HandlerFailure::Retry)?;
                }
                Ok(())
            })
        })
    }
}

fn disposition(error: EventError) -> HandlerFailure {
    match error {
        EventError::Database(_)
        | EventError::Transaction(_)
        | EventError::BoundaryConflict
        | EventError::RevisionConflict { .. } => HandlerFailure::Retry,
        _ => HandlerFailure::Reject,
    }
}

fn validate_events(events: &[TaggedEvent<'_>]) -> Result<(), EventError> {
    page_valid(0, events.len().try_into().unwrap_or(u32::MAX))?;
    for event in events {
        validate_tags(event.tags)?;
    }
    Ok(())
}

fn validate_tags(tags: &[&str]) -> Result<(), EventError> {
    if !(1..=16).contains(&tags.len())
        || tags
            .iter()
            .any(|tag| tag.is_empty() || tag.len() > 128 || tag.chars().any(char::is_control))
    {
        return Err(EventError::Invalid("invalid event boundary tags"));
    }
    Ok(())
}
