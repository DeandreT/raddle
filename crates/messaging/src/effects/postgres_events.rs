use raddle::wire::Envelope;
use raddle_postgres::{
    Store,
    events::{EventStream, ExpectedRevision},
};

use super::{Effect, EffectError};

/// A returned event-store operation with original, versioned event envelopes.
pub enum EventIntent {
    /// Creates an absent stream with its initial events.
    StartStream {
        /// Explicit, trusted tenant and typed aggregate stream identity.
        stream: EventStream,
        /// Initial nonempty batch.
        events: Vec<Envelope>,
    },
    /// Appends using optimistic concurrency. An empty batch is a no-op.
    AppendEvents {
        /// Target stream identity.
        stream: EventStream,
        /// Existing revision expected by the handler.
        revision: u64,
        /// Original envelopes in append order.
        events: Vec<Envelope>,
    },
}

/// An explicitly bound native PostgreSQL event store for returned intents.
#[derive(Clone)]
pub struct PostgresEvents {
    store: Store,
}

impl PostgresEvents {
    /// Resolve the transaction store at registration. With no explicit name,
    /// exactly one configured store must exist; duplicate matches also fail.
    pub fn select(stores: &[(&str, Store)], name: Option<&str>) -> Result<Self, crate::BusError> {
        let mut candidates = stores
            .iter()
            .filter(|(alias, _)| name.is_none_or(|name| *alias == name));
        let Some((_, store)) = candidates.next() else {
            return Err(crate::BusError::Invalid(
                "no configured event store matches",
            ));
        };
        if candidates.next().is_some() {
            return Err(crate::BusError::Ambiguous);
        }
        Ok(Self {
            store: store.clone(),
        })
    }

    /// The store to enroll for root execution and its atomic outbox.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Interprets a pure intent inside the ordinary scoped effect lifecycle.
    /// The event store must own the root transaction; a secondary database is
    /// selected for the whole invocation, never committed independently.
    pub fn effect<S: Send + 'static>(&self, intent: EventIntent) -> Effect<S> {
        let (stream, expected, events) = match intent {
            EventIntent::StartStream { stream, events } => {
                (stream, ExpectedRevision::NoStream, events)
            }
            EventIntent::AppendEvents { events, .. } if events.is_empty() => {
                return Effect::Nothing;
            }
            EventIntent::AppendEvents {
                stream,
                revision,
                events,
            } => (stream, ExpectedRevision::Exact(revision), events),
        };
        let store = self.store.clone();
        Effect::inline(move |_, scope, context| {
            Box::pin(async move {
                if !scope.shares_store(&store) {
                    return Err(EffectError::Failed(
                        "event store differs from root transaction",
                    ));
                }
                if stream.tenant() != context.origin().tenant()
                    || scope
                        .tenant()
                        .is_some_and(|tenant| tenant != stream.tenant())
                {
                    return Err(EffectError::Failed(
                        "event stream tenant differs from execution scope",
                    ));
                }
                scope.append_events(&stream, expected, &events).await?;
                Ok(())
            })
        })
    }
}
