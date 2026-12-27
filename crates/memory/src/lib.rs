//! Explicitly enabled process-local storage for typed documents, events and sagas.

mod saga;

pub use saga::{Saga, SagaRequest};

use std::{
    collections::{HashMap, hash_map::Entry},
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard},
};

use raddle::{
    storage::StorageAction,
    wire::{Codecs, Envelope, WireError, WireMessage},
};
use uuid::Uuid;

/// Whether an application allows volatile prototype storage.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Mode {
    /// Refuse to open a volatile store.
    #[default]
    Disabled,
    /// Allow data to live only until the process or last store handle exits.
    Prototype,
}

/// The application's declared deployment environment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Deployment {
    /// Local development, testing, or another nonproduction deployment.
    NonProduction,
    /// A production deployment.
    Production,
}

/// Application startup policy for an explicitly selected prototype store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PrototypePolicy {
    deployment: Deployment,
    allow_volatile_in_production: bool,
}

impl PrototypePolicy {
    /// Requires a declared deployment and refuses volatile production storage by default.
    pub const fn new(deployment: Deployment) -> Self {
        Self {
            deployment,
            allow_volatile_in_production: false,
        }
    }

    /// Accepts losing prototype state when the production process exits.
    ///
    /// This does not select the prototype provider or enable a disabled store.
    #[must_use]
    pub const fn allow_volatile_in_production(mut self) -> Self {
        self.allow_volatile_in_production = true;
        self
    }
}

/// A typed storage operation could not be completed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The application did not enable prototype storage.
    #[error("in-memory prototype storage is disabled")]
    Disabled,
    /// Production use requires explicit approval of volatile storage.
    #[error("in-memory prototype storage is not allowed in production")]
    ProductionRefused,
    /// Invalid tenant, identity, decision or bounded page.
    #[error("invalid in-memory storage operation")]
    Invalid,
    /// An insert found an existing document.
    #[error("document already exists")]
    Exists,
    /// A required document was missing.
    #[error("required document is missing")]
    Missing,
    /// Another append changed the stream or the event contract differs.
    #[error("in-memory event stream conflict")]
    Conflict,
    /// Another operation changed the saga after it was loaded.
    #[error("in-memory saga changed during the transition")]
    SagaConflict,
    /// The application declined the start or transition.
    #[error(transparent)]
    SagaRejected(#[from] raddle::storage::SagaRejected),
    /// The configured maximum number of documents and events was reached.
    #[error("in-memory record capacity reached")]
    Capacity,
    /// A previous panic made the shared store unavailable.
    #[error("in-memory store is unavailable")]
    Unavailable,
    /// Encoding or typed decoding failed.
    #[error("in-memory storage wire error")]
    Wire(#[from] WireError),
}

type DocumentKey = (String, &'static str, String);

#[derive(Default)]
struct State {
    documents: HashMap<DocumentKey, Arc<Envelope>>,
    streams: HashMap<(String, Uuid), Vec<Envelope>>,
    count: usize,
}

/// Documents and streams shared only by clones of one opened instance.
#[derive(Clone)]
pub struct Store {
    state: Arc<Mutex<State>>,
    capacity: NonZeroUsize,
}

impl Store {
    /// Opens empty storage only when the caller selects it and deployment policy allows it.
    pub fn open(
        mode: Mode,
        policy: PrototypePolicy,
        capacity: NonZeroUsize,
    ) -> Result<Self, Error> {
        if mode != Mode::Prototype {
            return Err(Error::Disabled);
        }
        if policy.deployment == Deployment::Production && !policy.allow_volatile_in_production {
            return Err(Error::ProductionRefused);
        }
        Ok(Self {
            state: Arc::new(Mutex::new(State::default())),
            capacity,
        })
    }

    /// Applies the common typed storage decision to a trusted tenant and
    /// application-selected document ID. Returns whether a change committed.
    pub fn apply<T: WireMessage>(
        &self,
        tenant: &str,
        id: &str,
        action: StorageAction<T>,
    ) -> Result<bool, Error> {
        if matches!(action, StorageAction::Nothing) {
            return Ok(false);
        }
        self.apply_document(document_key::<T>(tenant, id)?, action, None)
    }

    fn apply_document<T: WireMessage>(
        &self,
        key: DocumentKey,
        action: StorageAction<T>,
        expected: Option<&Arc<Envelope>>,
    ) -> Result<bool, Error> {
        let (allow_insert, allow_replace, envelope) = match action {
            StorageAction::Insert(value) => (true, false, Envelope::encode(&value)?),
            StorageAction::Update(value) | StorageAction::Store(value) => {
                (false, true, Envelope::encode(&value)?)
            }
            StorageAction::Upsert(value) => (true, true, Envelope::encode(&value)?),
            StorageAction::Delete(_) => {
                let mut state = self.lock_for_document_write(&key, expected)?;
                let removed = state.documents.remove(&key).is_some();
                state.count -= usize::from(removed);
                return Ok(removed);
            }
            _ => return Err(Error::Invalid),
        };
        let mut state = self.lock_for_document_write(&key, expected)?;
        let full = state.count == self.capacity.get();
        match state.documents.entry(key) {
            Entry::Occupied(mut entry) if allow_replace => {
                entry.insert(Arc::new(envelope));
            }
            Entry::Occupied(_) => return Err(Error::Exists),
            Entry::Vacant(_) if !allow_insert => return Err(Error::Missing),
            Entry::Vacant(_) if full => return Err(Error::Capacity),
            Entry::Vacant(entry) => {
                entry.insert(Arc::new(envelope));
                state.count += 1;
            }
        }
        Ok(true)
    }

    fn lock_for_document_write(
        &self,
        key: &DocumentKey,
        expected: Option<&Arc<Envelope>>,
    ) -> Result<MutexGuard<'_, State>, Error> {
        let state = self.state.lock().map_err(|_| Error::Unavailable)?;
        // Compare snapshot identity, including after a delete and restart with identical bytes.
        if let Some(expected) = expected
            && !state
                .documents
                .get(key)
                .is_some_and(|current| Arc::ptr_eq(current, expected))
        {
            return Err(Error::SagaConflict);
        }
        Ok(state)
    }

    /// Reads a typed snapshot without holding the lock while decoding it.
    pub fn document<T: WireMessage>(
        &self,
        tenant: &str,
        id: &str,
        codecs: &Codecs,
    ) -> Result<Option<T>, Error> {
        self.document_snapshot(&document_key::<T>(tenant, id)?)?
            .map(|value| codecs.decode(&value).map_err(Error::from))
            .transpose()
    }

    fn document_snapshot(&self, key: &DocumentKey) -> Result<Option<Arc<Envelope>>, Error> {
        Ok(self
            .state
            .lock()
            .map_err(|_| Error::Unavailable)?
            .documents
            .get(key)
            .cloned())
    }

    /// Appends one bounded typed batch at exactly `expected` prior events.
    /// Revision zero creates the stream. Returns the new revision.
    pub fn append<T: WireMessage>(
        &self,
        tenant: &str,
        stream: Uuid,
        expected: usize,
        events: &[T],
    ) -> Result<usize, Error> {
        let key = stream_key(tenant, stream)?;
        if !(1..=256).contains(&events.len()) {
            return Err(Error::Invalid);
        }
        let encoded = events
            .iter()
            .map(Envelope::encode)
            .collect::<Result<Vec<_>, _>>()?;
        let mut state = self.state.lock().map_err(|_| Error::Unavailable)?;
        if state.count + encoded.len() > self.capacity.get() {
            return Err(Error::Capacity);
        }
        let stream = state.streams.get(&key);
        if stream.map_or(0, Vec::len) != expected
            || stream
                .and_then(|events| events.first())
                .is_some_and(|event| event.contract() != T::NAME)
        {
            return Err(Error::Conflict);
        }
        let added = encoded.len();
        state.streams.entry(key).or_default().extend(encoded);
        state.count += added;
        Ok(expected + added)
    }

    /// Reads a bounded page after an exclusive revision. Missing streams are empty.
    pub fn events<T: WireMessage>(
        &self,
        tenant: &str,
        stream: Uuid,
        after: usize,
        limit: usize,
        codecs: &Codecs,
    ) -> Result<Vec<T>, Error> {
        let key = stream_key(tenant, stream)?;
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid);
        }
        let page: Vec<_> = {
            let state = self.state.lock().map_err(|_| Error::Unavailable)?;
            let Some(stream) = state.streams.get(&key) else {
                return Ok(Vec::new());
            };
            if stream[0].contract() != T::NAME {
                return Err(Error::Conflict);
            }
            stream.iter().skip(after).take(limit).cloned().collect()
        };
        page.iter()
            .map(|event| codecs.decode(event).map_err(Error::from))
            .collect()
    }
}

fn document_key<T: WireMessage>(tenant: &str, id: &str) -> Result<DocumentKey, Error> {
    if !valid_key(tenant) || !valid_key(id) {
        return Err(Error::Invalid);
    }
    Ok((tenant.to_owned(), T::NAME, id.to_owned()))
}

fn stream_key(tenant: &str, stream: Uuid) -> Result<(String, Uuid), Error> {
    if !valid_key(tenant) || stream.is_nil() {
        return Err(Error::Invalid);
    }
    Ok((tenant.to_owned(), stream))
}

fn valid_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= 128 && !key.chars().any(char::is_control)
}
