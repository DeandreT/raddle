use chrono::{DateTime, Utc};
use serde::{Serialize, de::DeserializeOwned};
use sqlx::{Row, SqliteExecutor, sqlite::SqliteRow};

use crate::{Error, Scope};

mod retention;

pub(crate) const SAGA_ID_HEADER: &str = "saga-id";

/// Typed saga state serialized into the SQLite store as JSON.
pub trait SagaState: Serialize + DeserializeOwned + Send + Sync {
    /// Stable saga kind, independent of Rust type names.
    const NAME: &'static str;

    /// Keep the final state when a registered transition finishes. By default
    /// the transition physically deletes the row.
    const RETAIN_COMPLETED: bool = false;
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
    completed_at: Option<DateTime<Utc>>,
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

    /// Marks this saga for completion when its registered transition succeeds.
    /// The type's completion policy applies in the inbox transaction.
    /// This flag is local to the snapshot; `Scope::save_saga` only saves state.
    pub fn mark_completed(&mut self) {
        self.completed = true;
    }

    /// Whether the saga is retained as completed or marked to finish locally.
    pub fn is_completed(&self) -> bool {
        self.completed
    }

    /// Persisted SQLite completion time. An undated completion is still closed.
    pub fn completed_at(&self) -> Option<DateTime<Utc>> {
        self.completed_at
    }
}

impl Scope<'_> {
    /// Loads state for the persisted tenant of this inbox execution.
    /// A missing saga returns `None`; it does not insert a row.
    pub async fn load_saga<S: SagaState>(&mut self, id: &str) -> Result<Option<Saga<S>>, Error> {
        let operation = self.write_operation()?;
        let result = async {
            let tenant = saga_tenant(operation.scope)?.to_owned();
            if operation.scope.saga_blocked::<S>(id).await? {
                return Ok(None);
            }
            load(operation.scope.connection(), &tenant, id, false).await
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
            if operation.scope.saga_blocked::<S>(id).await? {
                return Err(Error::SagaConflict);
            }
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
                completed_at: None,
            })
        }
        .await;
        operation.finish(result)
    }

    /// Replaces state loaded from this store only for the same saga instance
    /// and expected revision, then advances that revision. A foreign-tenant
    /// snapshot, conflict, or cancelled write makes the scope rollback-only.
    pub async fn save_saga<S: SagaState>(&mut self, saga: &mut Saga<S>) -> Result<(), Error> {
        self.persist_saga(saga, false).await
    }

    pub(super) async fn persist_saga<S: SagaState>(
        &mut self,
        saga: &mut Saga<S>,
        finish: bool,
    ) -> Result<(), Error> {
        let operation = self.write_operation()?;
        let result = async {
            check_saga_tenant(operation.scope, saga)?;
            if operation.scope.saga_blocked::<S>(&saga.id).await? {
                return Err(Error::SagaConflict);
            }
            let revision = saga.revision.checked_add(1).ok_or(Error::SagaConflict)?;
            let body = serde_json::to_string(&saga.state).map_err(Error::SagaState)?;
            let stamp: i64 = sqlx::query_scalar(
                "WITH stamp(ms) AS MATERIALIZED (SELECT CAST(round(unixepoch('subsec') * 1000) AS INTEGER))
                 UPDATE raddle_sagas SET revision=?, state=?, completed=?,
                     last_modified=(SELECT ms FROM stamp),
                     completed_at=CASE WHEN ? THEN (SELECT ms FROM stamp) END
                 WHERE tenant=? AND kind=? AND id=? AND incarnation=? AND revision=? AND completed=0
                 RETURNING last_modified",
            )
            .bind(revision)
            .bind(body)
            .bind(finish)
            .bind(finish)
            .bind(&saga.tenant)
            .bind(S::NAME)
            .bind(&saga.id)
            .bind(&saga.incarnation)
            .bind(saga.revision)
            .fetch_optional(operation.scope.connection())
            .await?
            .ok_or(Error::SagaConflict)?;
            saga.last_modified = Some(timestamp(stamp)?);
            if finish {
                saga.completed_at = saga.last_modified;
            }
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
                 WHERE tenant=? AND kind=? AND id=? AND incarnation=? AND revision=? AND completed=0",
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
    include_completed: bool,
) -> Result<Option<Saga<S>>, Error> {
    validate::<S>(tenant, id)?;
    let row = sqlx::query(
        "SELECT * FROM raddle_sagas
         WHERE tenant=? AND kind=? AND id=? AND (completed=0 OR ?)",
    )
    .bind(tenant)
    .bind(S::NAME)
    .bind(id)
    .bind(include_completed)
    .fetch_optional(executor)
    .await?;
    row.map(decode).transpose()
}

fn decode<S: SagaState>(row: SqliteRow) -> Result<Saga<S>, Error> {
    Ok(Saga {
        tenant: row.try_get("tenant")?,
        id: row.try_get("id")?,
        incarnation: row.try_get("incarnation")?,
        revision: row.try_get("revision")?,
        last_modified: row
            .try_get::<Option<i64>, _>("last_modified")?
            .map(timestamp)
            .transpose()?,
        state: serde_json::from_str(row.try_get("state")?).map_err(Error::SagaState)?,
        completed: row.try_get("completed")?,
        completed_at: row
            .try_get::<Option<i64>, _>("completed_at")?
            .map(timestamp)
            .transpose()?,
    })
}

pub(super) fn validate<S: SagaState>(tenant: &str, id: &str) -> Result<(), Error> {
    if id.is_empty() || id.len() > 256 {
        return Err(Error::Invalid("invalid saga identity"));
    }
    validate_kind::<S>(tenant)
}

fn validate_kind<S: SagaState>(tenant: &str) -> Result<(), Error> {
    if tenant.is_empty() || tenant.len() > 128 {
        return Err(Error::Invalid("invalid saga identity"));
    }
    raddle::SubscriptionName::try_new(S::NAME).map_err(|_| Error::Invalid("invalid saga kind"))?;
    Ok(())
}
