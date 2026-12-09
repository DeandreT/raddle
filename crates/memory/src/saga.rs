use raddle::{
    storage::StorageAction,
    wire::{Codecs, WireMessage},
};

use crate::{Error, Store, document_key};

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
