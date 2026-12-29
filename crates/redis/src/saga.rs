use std::marker::PhantomData;
use std::time::Duration;

use redis::aio::MultiplexedConnection;
use redis::{Script, ScriptInvocation};
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::config;

const CREATE: &str = r"
if redis.call('EXISTS', KEYS[1]) ~= 0 then return 2 end
redis.call('HSET', KEYS[1], 'instance', ARGV[1], 'revision', '1', 'state', ARGV[2])
return 1
";

// KEYS[1]: saga; ARGV: instance, expected revision, and (on save) next revision and state.
const COMPARE_AND_WRITE: &str = r"
local fields = redis.call('HMGET', KEYS[1], 'instance', 'revision')
if not fields[1] and not fields[2] then return -1 end
if fields[1] ~= ARGV[1] or fields[2] ~= ARGV[2] then return 0 end
if ARGV[3] then
    redis.call('HSET', KEYS[1], 'revision', ARGV[3], 'state', ARGV[4])
else
    redis.call('DEL', KEYS[1])
end
return 1
";

/// Failures from the typed saga store.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SagaError {
    /// Invalid operation timeout or mapped key.
    #[error("invalid Redis saga configuration: {0}")]
    Invalid(&'static str),
    /// An explicit create lost to a saga already at this identity.
    #[error("a Redis saga already exists at this identity")]
    AlreadyExists,
    /// A different revision or a newly created instance is now at this identity.
    #[error("Redis saga revision is stale")]
    StaleRevision,
    /// A save found no saga to update.
    #[error("Redis saga no longer exists")]
    Missing,
    /// The hash did not contain a valid saga snapshot.
    #[error("invalid Redis saga snapshot")]
    InvalidSnapshot,
    /// The state could not be encoded or decoded as the mapped type.
    #[error("could not encode or decode Redis saga state")]
    Codec,
    /// The revision cannot advance past the largest supported value.
    #[error("Redis saga revision exhausted")]
    RevisionExhausted,
    /// Redis did not confirm the operation. A mutation may already have applied.
    #[error("Redis saga operation failed or its outcome is uncertain")]
    Uncertain,
}

type KeyFor<Id> = dyn Fn(Option<&str>, &Id) -> String + Send + Sync;

/// An explicit Redis mapping for one saga state type and identity type.
///
/// The application supplies the key layout and an application-owned connection.
/// This store does not configure Redis Streams, handlers, or a message store.
pub struct SagaStore<S, Id: ?Sized = str> {
    connection: MultiplexedConnection,
    timeout: Duration,
    key_for: Box<KeyFor<Id>>,
    state_type: PhantomData<fn() -> S>,
}

impl<S: Serialize + DeserializeOwned, Id: ?Sized> SagaStore<S, Id> {
    /// Selects Redis storage for `S` using the connection's selected database.
    ///
    /// `key_for` receives the trusted application tenant (`None` when unscoped)
    /// and the identity. Use a stable, collision-free layout for the type and
    /// tenant scopes you intend to isolate. Clients sharing a mapping must
    /// resolve the same identity to the same key and database.
    pub fn from_connection(
        connection: MultiplexedConnection,
        timeout: Duration,
        key_for: impl Fn(Option<&str>, &Id) -> String + Send + Sync + 'static,
    ) -> Result<Self, SagaError> {
        config::wait(timeout).map_err(|_| SagaError::Invalid("deadline"))?;
        Ok(Self {
            connection,
            timeout,
            key_for: Box::new(key_for),
            state_type: PhantomData,
        })
    }

    /// Check the selected server before using this mapping. Does not create a
    /// saga or change the application's connection. See [`crate::StorePolicy`].
    pub async fn check_durability(
        &self,
        required: crate::Durability,
    ) -> Result<crate::StorePolicy, crate::StorePolicyError> {
        crate::store_policy::check(&self.connection, self.timeout, required).await
    }

    /// Creates a new saga at revision 1. An existing saga is never overwritten.
    pub async fn create(
        &self,
        tenant: Option<&str>,
        id: &Id,
        state: S,
    ) -> Result<Saga<S>, SagaError> {
        let location = self.locate(tenant, id)?;
        let instance = Uuid::new_v4().simple().to_string();
        let body = serde_json::to_vec(&state).map_err(|_| SagaError::Codec)?;
        let script = Script::new(CREATE);
        location
            .write(script.key(&location.key).arg(&instance).arg(body))
            .await?;
        Ok(Saga {
            location,
            instance,
            revision: 1,
            state,
        })
    }

    /// Loads state and revision in one Redis read; returns `None` when absent.
    pub async fn load(&self, tenant: Option<&str>, id: &Id) -> Result<Option<Saga<S>>, SagaError> {
        let location = self.locate(tenant, id)?;
        let mut command = redis::cmd("HMGET");
        command
            .arg(&location.key)
            .arg(&["instance", "revision", "state"]);
        let fields: (Option<String>, Option<String>, Option<Vec<u8>>) = tokio::time::timeout(
            location.timeout,
            command.query_async(&mut location.connection.clone()),
        )
        .await
        .map_err(|_| SagaError::Uncertain)?
        .map_err(|_| SagaError::Uncertain)?;
        let (instance, revision, body) = match fields {
            (None, None, None) => return Ok(None),
            (Some(instance), Some(revision), Some(body)) => (instance, revision, body),
            _ => return Err(SagaError::InvalidSnapshot),
        };
        let revision = revision
            .parse::<u64>()
            .ok()
            .filter(|revision| *revision > 0)
            .ok_or(SagaError::InvalidSnapshot)?;
        let state = serde_json::from_slice(&body).map_err(|_| SagaError::Codec)?;
        Ok(Some(Saga {
            location,
            instance,
            revision,
            state,
        }))
    }

    fn locate(&self, tenant: Option<&str>, id: &Id) -> Result<Location, SagaError> {
        let key = (self.key_for)(tenant, id);
        config::key(&key).map_err(|_| SagaError::Invalid("mapped key"))?;
        Ok(Location {
            connection: self.connection.clone(),
            timeout: self.timeout,
            key,
        })
    }
}

struct Location {
    connection: MultiplexedConnection,
    timeout: Duration,
    key: String,
}

impl Location {
    async fn write(&self, command: &ScriptInvocation<'_>) -> Result<(), SagaError> {
        let result: i32 = tokio::time::timeout(
            self.timeout,
            command.invoke_async(&mut self.connection.clone()),
        )
        .await
        .map_err(|_| SagaError::Uncertain)?
        .map_err(|_| SagaError::Uncertain)?;
        match result {
            1 => Ok(()),
            2 => Err(SagaError::AlreadyExists),
            0 => Err(SagaError::StaleRevision),
            -1 => Err(SagaError::Missing),
            _ => Err(SagaError::Uncertain),
        }
    }
}

/// A typed snapshot bound to its original Redis connection and identity.
pub struct Saga<S> {
    location: Location,
    instance: String,
    revision: u64,
    state: S,
}

impl<S> Saga<S> {
    /// The application state at the last confirmed revision, with any local edits.
    pub fn state(&self) -> &S {
        &self.state
    }

    /// Edits local state; [`Saga::save`] persists it.
    pub fn state_mut(&mut self) -> &mut S {
        &mut self.state
    }

    /// Revision of the last successful load, create or save on this handle.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Deletes the matching snapshot. An already absent saga counts as completed;
    /// a changed revision or replacement instance is a conflict.
    pub async fn complete(&self) -> Result<(), SagaError> {
        let script = Script::new(COMPARE_AND_WRITE);
        let result = self.location.write(&self.compare(&script)).await;
        match result {
            Err(SagaError::Missing) => Ok(()),
            other => other,
        }
    }

    fn compare<'a>(&self, script: &'a Script) -> ScriptInvocation<'a> {
        // A fresh instance starts at revision 1, too. Compare the instance as
        // well so a snapshot cannot affect a new saga at the same identity.
        let mut command = script.key(&self.location.key);
        command.arg(&self.instance).arg(self.revision);
        command
    }
}

impl<S: Serialize> Saga<S> {
    /// Replaces state and advances the matching revision. Never creates a saga.
    ///
    /// After a conflict or uncertain reply, reload before applying a transition again.
    pub async fn save(&mut self) -> Result<(), SagaError> {
        let next = self
            .revision
            .checked_add(1)
            .ok_or(SagaError::RevisionExhausted)?;
        let body = serde_json::to_vec(&self.state).map_err(|_| SagaError::Codec)?;
        let script = Script::new(COMPARE_AND_WRITE);
        self.location
            .write(self.compare(&script).arg(next).arg(body))
            .await?;
        self.revision = next;
        Ok(())
    }
}
