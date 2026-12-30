//! Typed saga transitions inside the worker's authenticated execution scope.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use raddle::{
    storage::{SagaOutcome, SagaRejected},
    wire::{Codecs, Envelope, WireMessage},
};
use sqlx::Row;

use crate::{Error, HandlerFailure, Saga, SagaState, Scope, Worker};

/// Validated business correlation, deliberately separate from tenant identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CorrelationKey(String);

impl CorrelationKey {
    /// Rejects empty, oversized, or control-character-containing keys.
    pub fn new(value: impl Into<String>) -> Result<Self, Error> {
        let value = value.into();
        if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
            return Err(Error::Invalid("invalid saga correlation"));
        }
        Ok(Self(value))
    }

    /// Borrows the validated key.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Explicit policy for a message that has no existing saga.
pub enum SagaInitialization<S> {
    /// Creates initial state only if the row does not exist; never restarts a tombstone.
    Start(fn() -> S),
    /// Unknown correlations are acknowledged as no-ops without creating state.
    ExistingOnly,
}

enum Registration<S> {
    Create(fn() -> S),
    Handle(SagaInitialization<S>),
}

/// A transition borrows both locked state and the worker's existing transaction.
pub type SagaTransitionFuture<'scope> =
    Pin<Box<dyn Future<Output = Result<(), HandlerFailure>> + Send + 'scope>>;

impl Worker {
    /// Registers a store-neutral create-only saga initializer.
    ///
    /// The inbox claim supplies the tenant; existing rows and tombstones
    /// reject creation. The insert commits with inbox settlement.
    pub fn register_saga_start<M: WireMessage, S: SagaState + 'static>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        identity: impl Fn(&M) -> &str + Send + Sync + 'static,
        start: impl Fn(M) -> Result<S, SagaRejected> + Send + Sync + 'static,
    ) -> Result<(), Error> {
        validate_state::<S>()?;
        let start = Arc::new(start);
        self.handle::<M, _>(subscription, codecs, move |message, scope| {
            let key = CorrelationKey::new(identity(&message));
            let start = Arc::clone(&start);
            Box::pin(async move {
                let key = key.map_err(|_| HandlerFailure::Reject)?;
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                let state = start(message).map_err(|_| HandlerFailure::Reject)?;
                scope
                    .create_saga(&tenant, key.as_str(), || state)
                    .await
                    .map(|_| ())
                    .map_err(|error| {
                        scope.mark_rollback_only();
                        classify_create(error)
                    })
            })
        })?;
        self.saga_types.insert(std::any::TypeId::of::<S>());
        Ok(())
    }

    /// Registers a store-neutral state transition for an existing saga.
    ///
    /// Missing or completed sagas are acknowledged without calling the handler.
    /// Completion saves a tombstone and invalidates its timer.
    pub fn register_saga_handler<M: WireMessage, S: SagaState + 'static>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        identity: impl Fn(&M) -> &str + Send + Sync + 'static,
        handler: impl Fn(M, &mut S) -> Result<SagaOutcome, SagaRejected> + Send + Sync + 'static,
    ) -> Result<(), Error> {
        self.handle_saga(
            subscription,
            codecs,
            move |message| {
                CorrelationKey::new(identity(message)).map_err(|_| HandlerFailure::Reject)
            },
            SagaInitialization::ExistingOnly,
            move |message, saga, _| {
                let result = handler(message, saga.state_mut())
                    .map_err(|_| HandlerFailure::Reject)
                    .map(|outcome| {
                        if outcome == SagaOutcome::Complete {
                            saga.finish();
                        }
                    });
                Box::pin(std::future::ready(result))
            },
        )
    }

    /// Registers a typed saga transition using only the authenticated scope tenant.
    ///
    /// The helper locks/initializes state, skips completed tombstones, executes the
    /// transition, then saves it. Outgoing staging and timeout changes use the same
    /// scope. It never begins or commits a transaction. A transition may save early
    /// (including via `schedule_saga_timeout`); its final state is saved again.
    pub fn handle_saga<M, S, C, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        correlation: C,
        initialization: SagaInitialization<S>,
        transition: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState + 'static,
        C: Fn(&M) -> Result<CorrelationKey, HandlerFailure> + Send + Sync + 'static,
        F: for<'scope> Fn(
                M,
                &'scope mut Saga<S>,
                &'scope mut Scope<'static>,
            ) -> SagaTransitionFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        self.register_saga(
            subscription,
            codecs,
            move |message, _scope| correlation(message),
            Registration::Handle(initialization),
            transition,
        )
    }

    /// Registers a create-only start using the same transaction as state and
    /// outgoing delivery. An existing or completed identity rejects the start.
    pub fn handle_saga_start<M, S, C, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        correlation: C,
        initialize: fn() -> S,
        transition: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState + 'static,
        C: Fn(&M) -> Result<CorrelationKey, HandlerFailure> + Send + Sync + 'static,
        F: for<'scope> Fn(
                M,
                &'scope mut Saga<S>,
                &'scope mut Scope<'static>,
            ) -> SagaTransitionFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        self.register_saga(
            subscription,
            codecs,
            move |message, _scope| correlation(message),
            Registration::Create(initialize),
            transition,
        )
    }

    /// Registers a transition with access to the immutable incoming envelope
    /// for explicit selectors such as its message ID or `saga-id` header.
    /// Neither can override the authenticated tenant.
    pub fn handle_saga_with_envelope<M, S, C, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        correlation: C,
        initialization: SagaInitialization<S>,
        transition: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState + 'static,
        C: Fn(&M, &Envelope) -> Result<CorrelationKey, HandlerFailure> + Send + Sync + 'static,
        F: for<'scope> Fn(
                M,
                &'scope mut Saga<S>,
                &'scope mut Scope<'static>,
            ) -> SagaTransitionFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        self.register_saga(
            subscription,
            codecs,
            move |message, scope| {
                let envelope = scope
                    .envelope()
                    .map_err(|_| HandlerFailure::Reject)?
                    .ok_or(HandlerFailure::Reject)?;
                correlation(message, &envelope)
            },
            Registration::Handle(initialization),
            transition,
        )
    }

    fn register_saga<M, S, C, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        correlation: C,
        registration: Registration<S>,
        transition: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState + 'static,
        C: Fn(&M, &Scope<'static>) -> Result<CorrelationKey, HandlerFailure>
            + Send
            + Sync
            + 'static,
        F: for<'scope> Fn(
                M,
                &'scope mut Saga<S>,
                &'scope mut Scope<'static>,
            ) -> SagaTransitionFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        validate_state::<S>()?;
        let correlation = Arc::new(correlation);
        let transition = Arc::new(transition);
        let registration = Arc::new(registration);
        self.handle::<M, _>(subscription, codecs, move |message, scope| {
            let correlation = Arc::clone(&correlation);
            let transition = Arc::clone(&transition);
            let registration = Arc::clone(&registration);
            Box::pin(async move {
                let result = async {
                    let key = correlation(&message, scope)?;
                    let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                    let mut saga = match registration.as_ref() {
                        Registration::Create(initial) => scope.create_saga(&tenant, key.as_str(), initial)
                            .await.map_err(classify_create)?,
                        Registration::Handle(initialization) => {
                            let existing = sqlx::query("SELECT completed,state FROM raddle_sagas WHERE tenant=$1 AND kind=$2 AND correlation=$3 FOR UPDATE")
                        .bind(&tenant).bind(S::NAME).bind(key.as_str())
                        .fetch_optional(scope.connection()).await.map_err(|_| HandlerFailure::Retry)?;
                            if existing.as_ref().map(|row| row.try_get::<bool, _>("completed"))
                                .transpose().map_err(|_| HandlerFailure::Retry)? == Some(true) {
                                return Ok(());
                            }
                            let initial_state = match existing {
                                Some(row) => serde_json::from_value(row.try_get("state").map_err(|_| HandlerFailure::Retry)?)
                                    .map_err(|_| HandlerFailure::Retry)?,
                                None => match initialization {
                                    SagaInitialization::Start(initial) => initial(),
                                    SagaInitialization::ExistingOnly => return Ok(()),
                                },
                            };
                            scope.saga(&tenant, key.as_str(), || initial_state)
                                .await.map_err(|_| HandlerFailure::Retry)?
                        }
                    };
                    if saga.is_completed() {
                        return Ok(());
                    }
                    scope.bind_saga(key.as_str());
                    transition(message, &mut saga, scope).await?;
                    scope.save_saga(&mut saga).await.map_err(|_| HandlerFailure::Retry)
                }.await;
                if result.is_err() {
                    scope.mark_rollback_only();
                }
                result
            })
        })?;
        self.saga_types.insert(std::any::TypeId::of::<S>());
        Ok(())
    }
}

fn validate_state<S: SagaState>() -> Result<(), Error> {
    raddle::SubscriptionName::try_new(S::NAME).map_err(|_| Error::Invalid("invalid saga name"))?;
    if S::VERSION == 0 || S::VERSION > i32::MAX as u32 {
        return Err(Error::Invalid("invalid saga version"));
    }
    Ok(())
}

fn classify_create(error: Error) -> HandlerFailure {
    match error {
        Error::IdentityConflict => HandlerFailure::Reject,
        _ => HandlerFailure::Retry,
    }
}
