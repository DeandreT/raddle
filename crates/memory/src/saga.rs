use std::future::ready;

use raddle::{
    RegistrationError, Request, RuntimeBuilder,
    storage::{SagaOutcome, SagaRejected, StorageAction},
    wire::{Codecs, WireMessage},
};

use crate::{Error, Store, document_key};

/// A local saga invocation with a tenant supplied by the application.
///
/// Construct this after resolving the trusted tenant, independently of the
/// saga message's business correlation key.
pub struct SagaRequest<M> {
    tenant: String,
    message: M,
}

impl<M> SagaRequest<M> {
    /// Pairs the trusted tenant with the typed application message.
    pub fn new(tenant: impl Into<String>, message: M) -> Self {
        Self {
            tenant: tenant.into(),
            message,
        }
    }
}

impl<M: Send + 'static> Request for SagaRequest<M> {
    type Reply = ();
    type Error = Error;
}

/// A saga's typed state during one prototype handler transition.
pub struct Saga<S> {
    state: S,
    completed: bool,
}

impl<S> Saga<S> {
    /// Borrows the current state.
    pub fn state(&self) -> &S {
        &self.state
    }

    /// Mutates the candidate state. It is saved only if the transition succeeds.
    pub fn state_mut(&mut self) -> &mut S {
        &mut self.state
    }

    /// Removes the saga when the transition commits.
    pub fn finish(&mut self) {
        self.completed = true;
    }
}

impl Store {
    /// Registers a create-only prototype saga initializer on the local runtime.
    ///
    /// The same `start` function can be registered with a durable worker.
    pub fn register_saga_start<M: WireMessage, S: WireMessage>(
        &self,
        runtime: &mut RuntimeBuilder,
        identity: impl Fn(&M) -> &str + Send + Sync + 'static,
        start: impl Fn(M) -> Result<S, SagaRejected> + Send + Sync + 'static,
    ) -> Result<(), RegistrationError> {
        let store = self.clone();
        runtime.handle(move |SagaRequest { tenant, message }: SagaRequest<M>| {
            let key = identity(&message).to_owned();
            ready(
                start(message)
                    .map_err(Error::from)
                    .and_then(|state| store.start_saga(&tenant, &key, state)),
            )
        })?;
        Ok(())
    }

    /// Registers a state-only transition for an existing prototype saga.
    ///
    /// Missing state and optimistic conflicts are returned to the caller.
    /// The handler must not perform external effects before the write succeeds.
    pub fn register_saga_handler<M: WireMessage, S: WireMessage>(
        &self,
        runtime: &mut RuntimeBuilder,
        codecs: Codecs,
        identity: impl Fn(&M) -> &str + Send + Sync + 'static,
        handler: impl Fn(M, &mut S) -> Result<SagaOutcome, SagaRejected> + Send + Sync + 'static,
    ) -> Result<(), RegistrationError> {
        let store = self.clone();
        runtime.handle(move |SagaRequest { tenant, message }: SagaRequest<M>| {
            let key = identity(&message).to_owned();
            ready(
                store.handle_saga(&tenant, &key, &codecs, |saga: &mut Saga<S>| {
                    if handler(message, saga.state_mut())? == SagaOutcome::Complete {
                        saga.finish();
                    }
                    Ok::<(), Error>(())
                }),
            )
        })?;
        Ok(())
    }

    /// Starts a typed saga for a trusted tenant and application correlation key.
    /// An existing saga with the same tenant, state contract and key is refused.
    pub fn start_saga<S: WireMessage>(
        &self,
        tenant: &str,
        correlation: &str,
        state: S,
    ) -> Result<(), Error> {
        self.apply(tenant, correlation, StorageAction::Insert(state))?;
        Ok(())
    }

    /// Loads a correlated saga, runs a decision, and saves the update or completion.
    ///
    /// Missing state returns [`Error::Missing`] before the decision runs. A failed
    /// decision leaves state unchanged. The decision runs once without the store
    /// lock; if the state changes before commit, this returns [`Error::SagaConflict`].
    /// The caller should keep external effects outside the decision.
    pub fn handle_saga<S, R, E>(
        &self,
        tenant: &str,
        correlation: &str,
        codecs: &Codecs,
        transition: impl FnOnce(&mut Saga<S>) -> Result<R, E>,
    ) -> Result<R, E>
    where
        S: WireMessage,
        E: From<Error>,
    {
        let key = document_key::<S>(tenant, correlation)?;
        let snapshot = self.document_snapshot(&key)?.ok_or(Error::Missing)?;
        let mut saga = Saga {
            state: codecs.decode(&snapshot).map_err(Error::from)?,
            completed: false,
        };
        let reply = transition(&mut saga)?;
        let action = if saga.completed {
            StorageAction::Delete(saga.state)
        } else {
            StorageAction::Update(saga.state)
        };
        self.apply_document(key, action, Some(&snapshot))?;
        Ok(reply)
    }
}
