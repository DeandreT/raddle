use std::sync::Arc;

use raddle::wire::{Codecs, Envelope, WireMessage};
use sqlx::{QueryBuilder, Sqlite, SqliteConnection};
use uuid::Uuid;

use super::{
    EventError, EventStream, ExpectedRevision, MAX_EVENTS, append, decode_event, validate_append,
};
use crate::{Delivery, Error, FailureDisposition, Scope, Worker};

/// One event with explicit application tags, independent of envelope headers.
#[derive(Clone, Copy)]
pub struct TaggedEvent<'a> {
    /// Canonical event envelope.
    pub envelope: &'a Envelope,
    /// Between one and sixteen exact tags.
    pub tags: &'a [&'a str],
}

/// An event and explicit application tags returned by a checked handler.
pub struct TaggedWrite {
    /// The original event envelope.
    pub envelope: Envelope,
    /// Exact tags assigned by the application.
    pub tags: Vec<String>,
}

/// Events and outgoing effects that must commit with the boundary decision.
pub struct BoundaryDecision {
    /// Target stream, which must belong to the worker's tenant.
    pub stream: EventStream,
    /// Optimistic concurrency rule for the stream.
    pub expected: ExpectedRevision,
    /// Events and tags to append.
    pub events: Vec<TaggedWrite>,
    /// Envelopes and independently configured destinations to stage.
    pub outgoing: Vec<(Envelope, Vec<Delivery>)>,
}

/// Policy for a load whose tag query yields no events.
#[derive(Clone, Copy)]
pub enum BoundaryExistence {
    /// Permit a decision when there are no matching events.
    AllowEmpty,
    /// Fail the load if there are no matching events.
    RequireExisting,
}

/// A recorded matching event, retaining its original stream placement.
pub struct BoundaryEvent {
    /// Stream UUID within the trusted tenant.
    pub stream: Uuid,
    /// Contiguous position in the event's own stream.
    pub revision: u64,
    /// Original wire envelope.
    pub envelope: Envelope,
}

/// A bounded snapshot of events matching any of the explicit tags.
pub struct Boundary {
    store: Vec<u8>,
    tenant: String,
    tags: Vec<String>,
    through: i64,
    events: Vec<BoundaryEvent>,
}

impl Boundary {
    /// Matching events once each in SQLite commit order across streams.
    pub fn events(&self) -> &[BoundaryEvent] {
        &self.events
    }

    async fn check(&self, connection: &mut SqliteConnection) -> Result<(), EventError> {
        if identity(connection).await? != self.store {
            return Err(EventError::Invalid(
                "boundary belongs to another SQLite store",
            ));
        }
        let mut query = QueryBuilder::new("SELECT EXISTS(SELECT 1 FROM raddle_event_tags");
        matching(
            &mut query,
            &self.tenant,
            self.tags.iter().map(String::as_str),
        );
        let changed: bool = query
            .push(" AND ordinal>")
            .push_bind(self.through)
            .push(")")
            .build_query_scalar()
            .fetch_one(connection)
            .await?;
        if changed {
            return Err(EventError::BoundaryConflict);
        }
        Ok(())
    }
}

/// A boundary that may include uncommitted events and therefore cannot leave
/// its originating write transaction.
pub struct LoadedBoundary<'scope, 'connection> {
    scope: &'scope mut Scope<'connection>,
    boundary: Boundary,
}

impl LoadedBoundary<'_, '_> {
    /// Matching events once each in SQLite write order across streams.
    pub fn events(&self) -> &[BoundaryEvent] {
        self.boundary.events()
    }

    /// Appends the decision on the same business transaction.
    pub async fn append(
        self,
        stream: &EventStream,
        expected: ExpectedRevision,
        events: &[TaggedEvent<'_>],
    ) -> Result<u64, EventError> {
        self.scope
            .append_at_boundary(self.boundary, stream, expected, events)
            .await
    }
}

impl<'connection> Scope<'connection> {
    /// Loads a tagged decision boundary on this transaction, including its
    /// enrolled but uncommitted events. An oversized result returns an error.
    pub async fn load_boundary(
        &mut self,
        tenant: &str,
        tags: &[&str],
        existence: BoundaryExistence,
        limit: u32,
    ) -> Result<LoadedBoundary<'_, 'connection>, EventError> {
        let operation = self.write_operation()?;
        let result = if operation
            .scope
            .tenant()
            .is_some_and(|active| active != tenant)
        {
            Err(EventError::Invalid("boundary is outside the worker tenant"))
        } else {
            load_boundary(operation.scope.connection(), tenant, tags, existence, limit).await
        };
        let boundary = operation.finish(result)?;
        Ok(LoadedBoundary {
            scope: self,
            boundary,
        })
    }

    /// Appends tags and events in the same scope as any application and outgoing
    /// writes. Stream revision rules still apply.
    pub async fn append_tagged_events(
        &mut self,
        stream: &EventStream,
        expected: ExpectedRevision,
        events: &[TaggedEvent<'_>],
    ) -> Result<u64, EventError> {
        let operation = self.write_operation()?;
        let result = write(operation.scope, stream, expected, events, None).await;
        operation.finish(result)
    }

    /// Appends a tagged decision only if no newer matching event exists.
    /// At least one appended event must match the loaded boundary.
    /// A conflict poisons the scope, including business and outgoing writes.
    pub async fn append_at_boundary(
        &mut self,
        boundary: Boundary,
        stream: &EventStream,
        expected: ExpectedRevision,
        events: &[TaggedEvent<'_>],
    ) -> Result<u64, EventError> {
        let operation = self.write_operation()?;
        let result = write(operation.scope, stream, expected, events, Some(boundary)).await;
        operation.finish(result)
    }
}

impl Worker {
    /// Registers a typed handler that loads the command's tag query before
    /// deciding. The normal inbox worker supplies the tenant and enrolls the
    /// boundary check, stream append and outgoing effects in its transaction.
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
        F: Fn(M, &[BoundaryEvent]) -> Result<BoundaryDecision, FailureDisposition>
            + Send
            + Sync
            + 'static,
    {
        if !(1..=MAX_EVENTS as u32).contains(&limit) {
            return Err(Error::Invalid("invalid boundary handler load limit"));
        }
        let query = Arc::new(query);
        let decide = Arc::new(decide);
        let source = subscription.to_owned();
        self.handle::<M, _>(subscription, codecs, move |command, scope| {
            let query = query.clone();
            let decide = decide.clone();
            let source = source.clone();
            Box::pin(async move {
                let tenant = scope.tenant().ok_or(FailureDisposition::Reject)?.to_owned();
                let tags = query(&command);
                let tags = tags.iter().map(String::as_str).collect::<Vec<_>>();
                let boundary = scope
                    .load_boundary(&tenant, &tags, existence, limit)
                    .await
                    .map_err(disposition)?;
                let decision = decide(command, boundary.events())?;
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
                boundary
                    .append(&decision.stream, decision.expected, &append)
                    .await
                    .map_err(disposition)?;
                for (envelope, deliveries) in decision.outgoing {
                    scope
                        .stage(&source, &tenant, &envelope, &deliveries)
                        .await
                        .map_err(|_| FailureDisposition::Retry)?;
                }
                Ok(())
            })
        })
    }
}

fn disposition(error: EventError) -> FailureDisposition {
    match error {
        EventError::Database(_)
        | EventError::Transaction(_)
        | EventError::BoundaryConflict
        | EventError::RevisionConflict { .. } => FailureDisposition::Retry,
        _ => FailureDisposition::Reject,
    }
}

pub(crate) async fn load_boundary(
    connection: &mut SqliteConnection,
    tenant: &str,
    tags: &[&str],
    existence: BoundaryExistence,
    limit: u32,
) -> Result<Boundary, EventError> {
    if tenant.is_empty()
        || tenant.len() > 128
        || tenant.chars().any(char::is_control)
        || !(1..=MAX_EVENTS as u32).contains(&limit)
    {
        return Err(EventError::Invalid("invalid tenant or boundary load limit"));
    }
    validate_tags(tags)?;
    let store = identity(connection).await?;
    let mut query = QueryBuilder::new(
        "WITH matching AS (
           SELECT event_id,MIN(ordinal) AS first,MAX(ordinal) AS last FROM raddle_event_tags",
    );
    matching(&mut query, tenant, tags.iter().copied());
    query.push(" GROUP BY event_id ORDER BY first LIMIT ").push_bind(i64::from(limit) + 1)
        .push(") SELECT matching.event_id,matching.last,e.stream_id,e.revision,e.envelope FROM matching
                JOIN raddle_events e ON e.event_id=matching.event_id AND e.tenant=")
        .push_bind(tenant).push(" ORDER BY matching.first");
    let rows: Vec<(String, i64, String, i64, Vec<u8>)> =
        query.build_query_as().fetch_all(connection).await?;
    if rows.len() > limit as usize {
        return Err(EventError::BoundaryLimit);
    }
    if rows.is_empty() && matches!(existence, BoundaryExistence::RequireExisting) {
        return Err(EventError::BoundaryMissing);
    }
    let mut through = 0;
    let mut events = Vec::with_capacity(rows.len());
    for (event_id, last, stream, revision, bytes) in rows {
        through = through.max(last);
        let stream = Uuid::parse_str(&stream).map_err(|_| EventError::RevisionGap)?;
        let envelope = decode_event(&bytes)?;
        if Uuid::parse_str(&event_id).ok() != Some(envelope.id()) || revision <= 0 {
            return Err(EventError::RevisionGap);
        }
        events.push(BoundaryEvent {
            stream,
            revision: revision as u64,
            envelope,
        });
    }
    Ok(Boundary {
        store,
        tenant: tenant.to_owned(),
        tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
        through,
        events,
    })
}

async fn write(
    scope: &mut Scope<'_>,
    stream: &EventStream,
    expected: ExpectedRevision,
    events: &[TaggedEvent<'_>],
    boundary: Option<Boundary>,
) -> Result<u64, EventError> {
    validate_append(expected, events.len())?;
    for event in events {
        validate_tags(event.tags)?;
    }
    if let Some(boundary) = boundary {
        if boundary.tenant != stream.tenant
            || !events
                .iter()
                .flat_map(|event| event.tags.iter())
                .any(|tag| boundary.tags.iter().any(|selected| selected == tag))
        {
            return Err(EventError::Invalid(
                "decision does not match boundary tenant and tags",
            ));
        }
        // Owned scopes hold the SQLite writer lock. An externally enrolled
        // deferred snapshot must successfully upgrade in append(), otherwise
        // it fails rather than committing against an older read snapshot.
        boundary.check(scope.connection()).await?;
    }
    let revision = append(
        scope,
        stream,
        expected,
        events.iter().map(|event| event.envelope),
    )
    .await?;
    for event in events {
        let id = event.envelope.id().to_string();
        let mut insert = QueryBuilder::new("INSERT INTO raddle_event_tags(tenant,event_id,tag) ");
        insert
            .push_values(event.tags, |mut row, tag| {
                row.push_bind(&stream.tenant).push_bind(&id).push_bind(*tag);
            })
            .push(" ON CONFLICT(tenant,event_id,tag) DO NOTHING");
        insert.build().execute(scope.connection()).await?;
    }
    Ok(revision)
}

fn matching<'a>(
    query: &mut QueryBuilder<'a, Sqlite>,
    tenant: &'a str,
    tags: impl Iterator<Item = &'a str>,
) {
    query
        .push(" WHERE tenant=")
        .push_bind(tenant)
        .push(" AND tag IN (");
    let mut values = query.separated(",");
    for tag in tags {
        values.push_bind(tag);
    }
    values.push_unseparated(")");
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

async fn identity(connection: &mut SqliteConnection) -> Result<Vec<u8>, EventError> {
    Ok(
        sqlx::query_scalar("SELECT identity FROM raddle_event_boundary_store WHERE singleton=1")
            .fetch_one(connection)
            .await?,
    )
}
