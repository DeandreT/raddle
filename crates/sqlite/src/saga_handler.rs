use std::{future::Future, pin::Pin, sync::Arc};

use raddle::{
    SubscriptionName,
    storage::{SagaOutcome, SagaRejected},
    wire::{Codecs, WireMessage},
};

use crate::saga::{self, SAGA_ID_HEADER};
use crate::{Error, FailureDisposition, Saga, SagaState, Scope, Worker};

/// A start handler returning initial state in the inbox transaction.
pub type SagaStartFuture<'scope, S> =
    Pin<Box<dyn Future<Output = Result<S, FailureDisposition>> + Send + 'scope>>;

/// A handler borrowing the current saga and its inbox transaction.
pub type SagaHandlerFuture<'scope> =
    Pin<Box<dyn Future<Output = Result<(), FailureDisposition>> + Send + 'scope>>;

impl Worker {
    /// Registers a store-neutral create-only saga initializer.
    ///
    /// The inbox claim supplies the tenant, and a duplicate ID is rejected.
    pub fn register_saga_start<M: WireMessage, S: SagaState + 'static>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        identity: impl Fn(&M) -> &str + Send + Sync + 'static,
        start: impl Fn(M) -> Result<S, SagaRejected> + Send + Sync + 'static,
    ) -> Result<(), Error> {
        self.handle_saga_start(
            subscription,
            codecs,
            move |message| Ok(identity(message).to_owned()),
            move |message, _, _| {
                Box::pin(std::future::ready(
                    start(message).map_err(|_| FailureDisposition::Reject),
                ))
            },
        )
    }

    /// Registers a store-neutral state transition for an existing saga.
    ///
    /// The worker rejects a missing ID and applies the type's completion policy.
    pub fn register_saga_handler<M: WireMessage, S: SagaState + 'static>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        identity: impl Fn(&M) -> &str + Send + Sync + 'static,
        handler: impl Fn(M, &mut S) -> Result<SagaOutcome, SagaRejected> + Send + Sync + 'static,
    ) -> Result<(), Error> {
        self.handle_existing_saga(
            subscription,
            codecs,
            move |message| Some(identity(message)),
            move |message, saga, _| {
                let result = handler(message, saga.state_mut())
                    .map_err(|_| FailureDisposition::Reject)
                    .map(|outcome| {
                        if outcome == SagaOutcome::Complete {
                            saga.mark_completed();
                        }
                    });
                Box::pin(std::future::ready(result))
            },
        )
    }

    /// Registers a create-only saga handler for a typed start command.
    ///
    /// The selector converts the command's identity to a stable string; an
    /// incoming `saga-id` header is not used. The inbox claim selects the tenant.
    /// The initializer receives the resolved ID and can stage outgoing work on
    /// the same scope. On success the worker inserts the returned state at
    /// revision one. A duplicate identity rejects the command and rolls back
    /// its staged work.
    pub fn handle_saga_start<M, S, I, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        identity: I,
        initialize: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState + 'static,
        I: Fn(&M) -> Result<String, FailureDisposition> + Send + Sync + 'static,
        F: for<'scope> Fn(M, &'scope str, &'scope mut Scope<'static>) -> SagaStartFuture<'scope, S>
            + Send
            + Sync
            + 'static,
    {
        SubscriptionName::try_new(S::NAME).map_err(|_| Error::Invalid("invalid saga kind"))?;
        let initialize = Arc::new(initialize);
        self.handle::<M, _>(subscription, codecs, move |message, scope| {
            let id = identity(&message);
            let initialize = Arc::clone(&initialize);
            Box::pin(async move {
                let id = id?;
                if scope.saga_blocked::<S>(&id).await.map_err(classify)? {
                    return Err(FailureDisposition::Reject);
                }
                scope.bind_saga(id.clone());
                let state = initialize(message, &id, scope).await?;
                scope
                    .insert_saga(&id, state)
                    .await
                    .map(|_| ())
                    .map_err(|error| match error {
                        Error::Invalid(_) | Error::SagaConflict | Error::SagaState(_) => {
                            FailureDisposition::Reject
                        }
                        _ => FailureDisposition::Retry,
                    })
            })
        })
    }

    /// Registers a handler for existing saga state. The explicit message
    /// selector wins; returning `None` falls back to the inbox's `saga-id`
    /// header. Neither source selects the tenant. Missing or unknown identities
    /// are rejected without starting a saga.
    ///
    /// The worker saves the state on success, applying the type's completion
    /// policy if the handler calls [`Saga::mark_completed`]. During the handler, normal
    /// staging supplies the active saga ID unless the outgoing envelope already
    /// sets a nonempty `saga-id`.
    pub fn handle_existing_saga<M, S, I, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        identity: I,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState + 'static,
        I: Fn(&M) -> Option<&str> + Send + Sync + 'static,
        F: for<'scope> Fn(
                M,
                &'scope mut Saga<S>,
                &'scope mut Scope<'static>,
            ) -> SagaHandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        self.handle_saga_transition(subscription, codecs, identity, None, false, handler)
    }

    /// Registers a timeout for an existing saga. Retained completions and
    /// pre-retirement deliveries settle silently without invoking the handler.
    /// An ordinary missing identity still rejects. The registration determines
    /// timer semantics, including retries and delayed local deliveries.
    pub fn handle_saga_timeout<M, S, I, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        identity: I,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState + 'static,
        I: Fn(&M) -> Option<&str> + Send + Sync + 'static,
        F: for<'scope> Fn(
                M,
                &'scope mut Saga<S>,
                &'scope mut Scope<'static>,
            ) -> SagaHandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        self.handle_saga_transition(subscription, codecs, identity, None, true, handler)
    }

    /// Runs a typed transition on existing state or starts it from `initial`.
    /// A missing identity still rejects; a valid unknown identity starts state
    /// in the handler's writer transaction. The cascade uses the resolved ID.
    pub fn handle_saga_start_or_handle<M, S, I, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        identity: I,
        initial: fn() -> S,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState + 'static,
        I: Fn(&M) -> Option<&str> + Send + Sync + 'static,
        F: for<'scope> Fn(
                M,
                &'scope mut Saga<S>,
                &'scope mut Scope<'static>,
            ) -> SagaHandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        self.handle_saga_transition(
            subscription,
            codecs,
            identity,
            Some(initial),
            false,
            handler,
        )
    }

    fn handle_saga_transition<M, S, I, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        identity: I,
        initial: Option<fn() -> S>,
        timeout: bool,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState + 'static,
        I: Fn(&M) -> Option<&str> + Send + Sync + 'static,
        F: for<'scope> Fn(
                M,
                &'scope mut Saga<S>,
                &'scope mut Scope<'static>,
            ) -> SagaHandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        SubscriptionName::try_new(S::NAME).map_err(|_| Error::Invalid("invalid saga kind"))?;
        let handler = Arc::new(handler);
        self.handle::<M, _>(subscription, codecs, move |message, scope| {
            let id = identity(&message).map(str::to_owned);
            let handler = Arc::clone(&handler);
            Box::pin(async move {
                let id = match id {
                    Some(id) => id,
                    None => scope
                        .envelope()
                        .map_err(|_| FailureDisposition::Reject)?
                        .and_then(|envelope| envelope.headers().get(SAGA_ID_HEADER).cloned())
                        .ok_or(FailureDisposition::Reject)?,
                };
                if scope.saga_blocked::<S>(&id).await.map_err(classify)? {
                    return if timeout {
                        Ok(())
                    } else {
                        Err(FailureDisposition::Reject)
                    };
                }
                let tenant = scope.tenant().ok_or(FailureDisposition::Reject)?.to_owned();
                let mut saga = match saga::load::<S>(scope.connection(), &tenant, &id, false)
                    .await
                    .map_err(classify)?
                {
                    Some(saga) => saga,
                    None => {
                        let initialize = initial.ok_or(FailureDisposition::Reject)?;
                        scope
                            .insert_saga(&id, initialize())
                            .await
                            .map_err(classify)?
                    }
                };
                scope.bind_saga(id);
                handler(message, &mut saga, scope).await?;
                let finish = saga.is_completed();
                let result = if finish && !S::RETAIN_COMPLETED {
                    scope.delete_saga(&saga).await
                } else {
                    scope.persist_saga(&mut saga, finish).await
                };
                result.map_err(|_| FailureDisposition::Retry)
            })
        })
    }
}

fn classify(error: Error) -> FailureDisposition {
    match error {
        Error::Invalid(_) | Error::SagaState(_) => FailureDisposition::Reject,
        _ => FailureDisposition::Retry,
    }
}
