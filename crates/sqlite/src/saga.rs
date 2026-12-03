use serde::{Serialize, de::DeserializeOwned};
use sqlx::SqliteExecutor;

use crate::{Error, Scope};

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
    revision: i64,
    state: S,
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

    /// The typed state.
    pub fn state(&self) -> &S {
        &self.state
    }

    /// Mutates the state locally. Use [`Scope::save_saga`] to persist it.
    pub fn state_mut(&mut self) -> &mut S {
        &mut self.state
    }
}

impl Scope<'_> {
    /// Loads state for the persisted tenant of this inbox execution.
    /// A missing saga returns `None`; it does not insert a row.
    pub async fn load_saga<S: SagaState>(&mut self, id: &str) -> Result<Option<Saga<S>>, Error> {
        let operation = self.staging_operation()?;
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
        let operation = self.staging_operation()?;
        let result = async {
            let tenant = saga_tenant(operation.scope)?.to_owned();
            validate::<S>(&tenant, id)?;
            let body = serde_json::to_string(&state).map_err(Error::SagaState)?;
            let inserted = sqlx::query(
                "INSERT INTO raddle_sagas(tenant, kind, id, revision, state) VALUES(?, ?, ?, 1, ?)
                 ON CONFLICT(tenant, kind, id) DO NOTHING",
            )
            .bind(&tenant)
            .bind(S::NAME)
            .bind(id)
            .bind(body)
            .execute(operation.scope.connection())
            .await?;
            if inserted.rows_affected() != 1 {
                return Err(Error::SagaConflict);
            }
            Ok(Saga {
                tenant,
                id: id.into(),
                revision: 1,
                state,
            })
        }
        .await;
        operation.finish(result)
    }

    /// Replaces state loaded from this store only at its expected revision and
    /// advances that revision. A foreign-tenant snapshot, conflict, or cancelled
    /// write makes the whole handler transaction rollback-only.
    pub async fn save_saga<S: SagaState>(&mut self, saga: &mut Saga<S>) -> Result<(), Error> {
        let operation = self.staging_operation()?;
        let result = async {
            if saga_tenant(operation.scope)? != saga.tenant {
                return Err(Error::Invalid("saga tenant does not match inbox execution"));
            }
            let revision = saga.revision.checked_add(1).ok_or(Error::SagaConflict)?;
            let body = serde_json::to_string(&saga.state).map_err(Error::SagaState)?;
            let updated = sqlx::query(
                "UPDATE raddle_sagas SET revision=?, state=?
                 WHERE tenant=? AND kind=? AND id=? AND revision=?",
            )
            .bind(revision)
            .bind(body)
            .bind(&saga.tenant)
            .bind(S::NAME)
            .bind(&saga.id)
            .bind(saga.revision)
            .execute(operation.scope.connection())
            .await?;
            if updated.rows_affected() != 1 {
                return Err(Error::SagaConflict);
            }
            saga.revision = revision;
            Ok(())
        }
        .await;
        operation.finish(result)
    }
}

fn saga_tenant<'a>(scope: &'a Scope<'_>) -> Result<&'a str, Error> {
    scope
        .tenant()
        .ok_or(Error::Invalid("saga requires an inbox execution"))
}

pub(super) async fn load<'a, S: SagaState>(
    executor: impl SqliteExecutor<'a>,
    tenant: &'a str,
    id: &'a str,
) -> Result<Option<Saga<S>>, Error> {
    validate::<S>(tenant, id)?;
    let row: Option<(i64, String)> = sqlx::query_as(
        "SELECT revision, state FROM raddle_sagas WHERE tenant=? AND kind=? AND id=?",
    )
    .bind(tenant)
    .bind(S::NAME)
    .bind(id)
    .fetch_optional(executor)
    .await?;
    row.map(|(revision, state)| {
        Ok(Saga {
            tenant: tenant.into(),
            id: id.into(),
            revision,
            state: serde_json::from_str(&state).map_err(Error::SagaState)?,
        })
    })
    .transpose()
}

fn validate<S: SagaState>(tenant: &str, id: &str) -> Result<(), Error> {
    if tenant.is_empty() || tenant.len() > 128 || id.is_empty() || id.len() > 256 {
        return Err(Error::Invalid("invalid saga identity"));
    }
    raddle::SubscriptionName::try_new(S::NAME).map_err(|_| Error::Invalid("invalid saga kind"))?;
    Ok(())
}
