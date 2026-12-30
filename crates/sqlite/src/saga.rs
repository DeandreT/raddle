use chrono::{DateTime, Utc};
use serde::{Serialize, de::DeserializeOwned};
use sqlx::SqliteExecutor;

use crate::{Error, Scope};

pub(crate) const SAGA_ID_HEADER: &str = "saga-id";

/// Typed saga state serialized into the SQLite store as JSON.
pub trait SagaState: Serialize + DeserializeOwned + Send + Sync {
    /// Stable saga kind, independent of Rust type names.
    const NAME: &'static str;
}

/// Saga state and its optimistic revision for a stable tenant, kind, and ID.
#[derive(Clone)]
pub struct Saga<S> {
    tenant: String,
    id: String,
    incarnation: Vec<u8>,
    revision: i64,
    last_modified: Option<DateTime<Utc>>,
    state: S,
    completed: bool,
}

impl<S: SagaState> Saga<S> {
    /// Trusted tenant associated with this state.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Application-selected stable saga ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The revision observed on load or most recently staged in this scope.
    /// Discard snapshots from a failed or rolled-back scope.
    pub fn revision(&self) -> i64 {
        self.revision
    }

    /// SQLite's UTC time at the last insert or save, to millisecond precision.
    /// Legacy rows return `None` until saved. Like the revision, a staged
    /// timestamp is provisional until the scope commits.
    pub fn last_modified(&self) -> Option<DateTime<Utc>> {
        self.last_modified
    }

    /// The typed state.
    pub fn state(&self) -> &S {
        &self.state
    }

    /// Mutates the state locally. Use [`Scope::save_saga`] to persist it.
    pub fn state_mut(&mut self) -> &mut S {
        &mut self.state
    }

    /// Marks this saga for removal when its registered transition succeeds.
    /// The removal commits with the inbox and staged work.
    /// This flag is local to the snapshot; `Scope::save_saga` only saves state.
    pub fn mark_completed(&mut self) {
        self.completed = true;
    }

    pub(super) fn is_completed(&self) -> bool {
        self.completed
    }
}

impl Scope<'_> {
    /// Loads state for the persisted tenant of this inbox execution.
    /// A missing saga returns `None`; it does not insert a row.
    pub async fn load_saga<S: SagaState>(&mut self, id: &str) -> Result<Option<Saga<S>>, Error> {
        let operation = self.write_operation()?;
        let result = async {
            let tenant = saga_tenant(operation.scope)?.to_owned();
            load(operation.scope.connection(), &tenant, id).await
        }
        .await;
        operation.finish(result)
    }

    /// Stages a new saga at revision one. An existing identity is a conflict.
    /// The write shares the handler's transaction; failure or cancellation
    /// makes the scope rollback-only.
    pub async fn insert_saga<S: SagaState>(
        &mut self,
        id: &str,
        state: S,
    ) -> Result<Saga<S>, Error> {
        let operation = self.write_operation()?;
        let result = async {
            let tenant = saga_tenant(operation.scope)?.to_owned();
            validate::<S>(&tenant, id)?;
            let body = serde_json::to_string(&state).map_err(Error::SagaState)?;
            let (incarnation, stamp): (Vec<u8>, i64) = sqlx::query_as(
                "INSERT INTO raddle_sagas(tenant, kind, id, revision, state, incarnation, last_modified)
                 VALUES(?, ?, ?, 1, ?, randomblob(16), CAST(round(unixepoch('subsec') * 1000) AS INTEGER))
                 ON CONFLICT(tenant, kind, id) DO NOTHING RETURNING incarnation, last_modified",
            )
            .bind(&tenant)
            .bind(S::NAME)
            .bind(id)
            .bind(body)
            .fetch_optional(operation.scope.connection())
            .await?
            .ok_or(Error::SagaConflict)?;
            Ok(Saga {
                tenant,
                id: id.into(),
                incarnation,
                revision: 1,
                last_modified: Some(timestamp(stamp)?),
                state,
                completed: false,
            })
        }
        .await;
        operation.finish(result)
    }

    /// Replaces state loaded from this store only for the same saga instance
    /// and expected revision, then advances that revision. A foreign-tenant
    /// snapshot, conflict, or cancelled write makes the scope rollback-only.
    pub async fn save_saga<S: SagaState>(&mut self, saga: &mut Saga<S>) -> Result<(), Error> {
        let operation = self.write_operation()?;
        let result = async {
            check_saga_tenant(operation.scope, saga)?;
            let revision = saga.revision.checked_add(1).ok_or(Error::SagaConflict)?;
            let body = serde_json::to_string(&saga.state).map_err(Error::SagaState)?;
            let stamp: i64 = sqlx::query_scalar(
                "UPDATE raddle_sagas SET revision=?, state=?,
                     last_modified=CAST(round(unixepoch('subsec') * 1000) AS INTEGER)
                 WHERE tenant=? AND kind=? AND id=? AND incarnation=? AND revision=?
                 RETURNING last_modified",
            )
            .bind(revision)
            .bind(body)
            .bind(&saga.tenant)
            .bind(S::NAME)
            .bind(&saga.id)
            .bind(&saga.incarnation)
            .bind(saga.revision)
            .fetch_optional(operation.scope.connection())
            .await?
            .ok_or(Error::SagaConflict)?;
            saga.last_modified = Some(timestamp(stamp)?);
            saga.revision = revision;
            Ok(())
        }
        .await;
        operation.finish(result)
    }

    pub(super) async fn delete_saga<S: SagaState>(&mut self, saga: &Saga<S>) -> Result<(), Error> {
        let operation = self.write_operation()?;
        let result = async {
            check_saga_tenant(operation.scope, saga)?;
            let deleted = sqlx::query(
                "DELETE FROM raddle_sagas
                 WHERE tenant=? AND kind=? AND id=? AND incarnation=? AND revision=?",
            )
            .bind(&saga.tenant)
            .bind(S::NAME)
            .bind(&saga.id)
            .bind(&saga.incarnation)
            .bind(saga.revision)
            .execute(operation.scope.connection())
            .await?;
            if deleted.rows_affected() != 1 {
                return Err(Error::SagaConflict);
            }
            Ok(())
        }
        .await;
        operation.finish(result)
    }
}

fn timestamp(millis: i64) -> Result<DateTime<Utc>, Error> {
    DateTime::from_timestamp_millis(millis).ok_or(Error::Invalid("invalid saga timestamp"))
}

fn saga_tenant<'a>(scope: &'a Scope<'_>) -> Result<&'a str, Error> {
    scope
        .tenant()
        .ok_or(Error::Invalid("saga requires an inbox execution"))
}

fn check_saga_tenant<S>(scope: &Scope<'_>, saga: &Saga<S>) -> Result<(), Error> {
    if saga_tenant(scope)? != saga.tenant {
        return Err(Error::Invalid("saga tenant does not match inbox execution"));
    }
    Ok(())
}

pub(super) async fn load<'a, S: SagaState>(
    executor: impl SqliteExecutor<'a>,
    tenant: &'a str,
    id: &'a str,
) -> Result<Option<Saga<S>>, Error> {
    validate::<S>(tenant, id)?;
    let row: Option<(Vec<u8>, i64, String, Option<i64>)> = sqlx::query_as(
        "SELECT incarnation, revision, state, last_modified FROM raddle_sagas
         WHERE tenant=? AND kind=? AND id=?",
    )
    .bind(tenant)
    .bind(S::NAME)
    .bind(id)
    .fetch_optional(executor)
    .await?;
    row.map(|(incarnation, revision, state, stamp)| {
        Ok(Saga {
            tenant: tenant.into(),
            id: id.into(),
            incarnation,
            revision,
            last_modified: stamp.map(timestamp).transpose()?,
            state: serde_json::from_str(&state).map_err(Error::SagaState)?,
            completed: false,
        })
    })
    .transpose()
}

pub(super) fn validate<S: SagaState>(tenant: &str, id: &str) -> Result<(), Error> {
    if tenant.is_empty() || tenant.len() > 128 || id.is_empty() || id.len() > 256 {
        return Err(Error::Invalid("invalid saga identity"));
    }
    raddle::SubscriptionName::try_new(S::NAME).map_err(|_| Error::Invalid("invalid saga kind"))?;
    Ok(())
}
