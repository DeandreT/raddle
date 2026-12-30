use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, WireMessage};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Connection, Row};
use uuid::Uuid;

use crate::scope::StagingOperation;
use crate::{Delivery, DeliveryKind, Error, Scope};

pub(crate) const SAGA_ID_HEADER: &str = "saga-id";
pub(crate) const SAGA_TIMEOUT_SOURCE: &str = "raddle.sagas";

/// Versioned persisted state. Migrations are explicit application operations.
pub trait SagaState: Serialize + DeserializeOwned + Send + Sync {
    /// Stable saga identity, independent of Rust type paths.
    const NAME: &'static str;
    /// Positive persisted schema version.
    const VERSION: u32;
}

/// State and concurrency token loaded within a transaction.
pub struct Saga<S> {
    tenant: String,
    correlation: String,
    revision: i64,
    incarnation: Uuid,
    timer_floor: i64,
    state: S,
    completed: bool,
    last_modified: Option<DateTime<Utc>>,
    completed_at: Option<DateTime<Utc>>,
    timeout_generation: i64,
    timeout_due: Option<DateTime<Utc>>,
}

impl<S: SagaState> Saga<S> {
    fn schema(&self) -> (&'static str, u32) {
        (S::NAME, S::VERSION)
    }

    /// Borrows the current application state.
    pub fn state(&self) -> &S {
        &self.state
    }
    /// Mutates state locally; `Scope::save_saga` persists it.
    pub fn state_mut(&mut self) -> &mut S {
        &mut self.state
    }
    /// Marks completion and invalidates pending timeouts.
    pub fn finish(&mut self) {
        self.completed = true;
        self.timeout_due = None;
    }
    /// Whether this saga already completed.
    pub fn is_completed(&self) -> bool {
        self.completed
    }

    /// PostgreSQL time of insertion or the latest staged business save.
    /// Older rows have no timestamp until saved. Discard snapshots on rollback.
    pub fn last_modified(&self) -> Option<DateTime<Utc>> {
        self.last_modified
    }

    /// PostgreSQL time when completion was saved. Open sagas and historical
    /// completions of unknown age return `None`. Calling `finish` alone does
    /// not assign a timestamp.
    pub fn completed_at(&self) -> Option<DateTime<Utc>> {
        self.completed_at
    }

    /// Invalidates the current timeout without removing already queued messages.
    pub fn cancel_timeout(&mut self) {
        self.timeout_due = None;
    }
    /// Accepts only the current timeout after its persisted due time.
    pub fn accepts_timeout(&self, timeout: &SagaTimeout, now: DateTime<Utc>) -> bool {
        !self.completed
            && timeout.kind == S::NAME
            && timeout.correlation == self.correlation
            && self.timer_floor.checked_add(self.timeout_generation) == Some(timeout.generation)
            && self.timeout_due.is_some_and(|due| due <= now)
    }
}

/// A durable wakeup; handlers check generation and persisted due time before acting.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SagaTimeout {
    /// Stable saga type.
    pub kind: String,
    /// Business correlation key within the authenticated tenant.
    pub correlation: String,
    /// Superseded generations are harmless no-ops.
    pub generation: i64,
}

impl WireMessage for SagaTimeout {
    const NAME: &'static str = "raddle.saga-timeout";
    const VERSION: u32 = 1;
}

impl Scope<'_> {
    // Fence before invoking even create-on-load handlers. The lock survives
    // through the handler and its automatic final save.
    pub(crate) async fn current_timeout(&mut self, timeout: &SagaTimeout) -> Result<bool, Error> {
        let tenant = self.tenant().ok_or(Error::StaleClaim)?.to_owned();
        Ok(sqlx::query_scalar::<_, bool>(
            "SELECT true FROM raddle_sagas s
             LEFT JOIN raddle_saga_retired_keys k USING (tenant,kind,correlation)
             WHERE s.tenant=$1 AND s.kind=$2 AND s.correlation=$3 AND NOT s.completed
               AND s.timeout_due IS NOT NULL
               AND coalesce(k.timer_floor,0)+s.timeout_generation=$4 FOR UPDATE OF s",
        )
        .bind(tenant)
        .bind(&timeout.kind)
        .bind(&timeout.correlation)
        .bind(timeout.generation)
        .fetch_optional(self.connection())
        .await?
        .is_some())
    }

    /// Creates or locks a saga. Concurrent starts converge on one persisted row.
    ///
    /// Completed rows remain tombstones. Loading them never restarts the saga.
    /// Cancelling this operation after it starts makes the scope rollback-only.
    pub async fn saga<S: SagaState>(
        &mut self,
        tenant: &str,
        correlation: &str,
        initial: impl FnOnce() -> S,
    ) -> Result<Saga<S>, Error> {
        // A cancelled INSERT can still finish on the server. Keep the guard
        // armed through retirement verification and the final locked reload.
        let operation = StagingOperation::try_new(self)?;
        let result = operation
            .scope
            .load_saga(tenant, correlation, initial, false)
            .await;
        operation.finish(result)
    }

    pub(crate) async fn create_saga<S: SagaState>(
        &mut self,
        tenant: &str,
        correlation: &str,
        initial: impl FnOnce() -> S,
    ) -> Result<Saga<S>, Error> {
        let operation = StagingOperation::try_new(self)?;
        let result = operation
            .scope
            .load_saga(tenant, correlation, initial, true)
            .await;
        if matches!(result, Err(Error::IdentityConflict)) {
            // An awaited create-only conflict wrote nothing. The caller owns
            // its disposition; cancellation must never take this branch.
            operation.finish(Ok(()))?;
            return result;
        }
        operation.finish(result)
    }

    async fn load_saga<S: SagaState>(
        &mut self,
        tenant: &str,
        correlation: &str,
        initial: impl FnOnce() -> S,
        create_only: bool,
    ) -> Result<Saga<S>, Error> {
        if tenant.is_empty()
            || self.tenant().is_some_and(|trusted| trusted != tenant)
            || tenant.len() > 128
            || correlation.is_empty()
            || correlation.len() > 256
            || S::VERSION == 0
            || S::VERSION > i32::MAX as u32
        {
            return Err(Error::Invalid("invalid saga identity or version"));
        }
        raddle::SubscriptionName::try_new(S::NAME)
            .map_err(|_| Error::Invalid("invalid saga name"))?;
        let exists: bool = !create_only && sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM raddle_sagas WHERE tenant=$1 AND kind=$2 AND correlation=$3)")
            .bind(tenant).bind(S::NAME).bind(correlation).fetch_one(self.connection()).await?;
        if !exists {
            let state = serde_json::to_value(initial()).map_err(raddle::wire::WireError::from)?;
            let inserted = sqlx::query_scalar::<_, bool>(
                "INSERT INTO raddle_sagas(tenant,kind,correlation,schema_version,state,last_modified)
                 VALUES($1,$2,$3,$4,$5,clock_timestamp()) ON CONFLICT DO NOTHING
                 RETURNING current_setting('transaction_isolation') IN ('repeatable read','serializable')",
            )
            .bind(tenant).bind(S::NAME).bind(correlation).bind(S::VERSION as i32).bind(state)
            .fetch_optional(self.connection()).await?;
            match inserted {
                None if create_only => return Err(Error::IdentityConflict),
                Some(true) => {
                    // We own the live key, so no further retirement can race this
                    // load. A fixed snapshot may still predate a committed prune.
                    // ON CONFLICT checks the *current* unique tuple's visibility
                    // (40001 even for DO NOTHING). Undo the temporary zero row:
                    // an unused key must remain eligible for version-only migration.
                    let mut check = self.connection().begin().await?;
                    let result = sqlx::query(
                        "INSERT INTO raddle_saga_retired_keys(tenant,kind,correlation,timer_floor)
                         VALUES($1,$2,$3,0) ON CONFLICT (tenant,kind,correlation) DO NOTHING",
                    )
                    .bind(tenant)
                    .bind(S::NAME)
                    .bind(correlation)
                    .execute(&mut *check)
                    .await;
                    check.rollback().await?;
                    result?;
                }
                _ => {}
            }
        }
        let row = sqlx::query(
            "SELECT s.*,coalesce(k.timer_floor,0) AS timer_floor
            FROM raddle_sagas s LEFT JOIN raddle_saga_retired_keys k USING (tenant,kind,correlation)
            WHERE s.tenant=$1 AND s.kind=$2 AND s.correlation=$3 FOR UPDATE OF s",
        )
        .bind(tenant)
        .bind(S::NAME)
        .bind(correlation)
        .fetch_one(self.connection())
        .await?;
        if row.try_get::<i32, _>("schema_version")? != S::VERSION as i32 {
            return Err(Error::Invalid("saga state needs explicit migration"));
        }
        Ok(Saga {
            tenant: tenant.into(),
            correlation: correlation.into(),
            revision: row.try_get("revision")?,
            incarnation: row.try_get("incarnation")?,
            timer_floor: row.try_get("timer_floor")?,
            state: serde_json::from_value(row.try_get("state")?)
                .map_err(raddle::wire::WireError::from)?,
            completed: row.try_get("completed")?,
            last_modified: row.try_get("last_modified")?,
            completed_at: row.try_get("completed_at")?,
            timeout_generation: row.try_get("timeout_generation")?,
            timeout_due: row.try_get("timeout_due")?,
        })
    }

    /// Saves state with a revision check, in the same transaction as all outgoing effects.
    pub async fn save_saga<S: SagaState>(&mut self, saga: &mut Saga<S>) -> Result<(), Error> {
        if self.tenant().is_some_and(|trusted| trusted != saga.tenant) {
            self.mark_rollback_only();
            return Err(Error::StaleClaim);
        }
        let state = match serde_json::to_value(&saga.state) {
            Ok(state) => state,
            Err(error) => {
                self.mark_rollback_only();
                return Err(Error::Wire(error.into()));
            }
        };
        // A snapshot can outlive its loading transaction. Lock the expected
        // revision before sampling one instant for both fields.
        let result = sqlx::query_as::<_, (DateTime<Utc>, Option<DateTime<Utc>>)>(
            "WITH held AS MATERIALIZED (
                 SELECT tenant,kind,correlation FROM raddle_sagas
                 WHERE tenant=$1 AND kind=$2 AND correlation=$3 AND revision=$8
                   AND schema_version=$9 AND incarnation=$10 AND completed=false
                   AND timeout_generation <= $6 FOR UPDATE
             ), saved AS MATERIALIZED (
                 SELECT held.*,clock_timestamp() AS stamp FROM held
             )
             UPDATE raddle_sagas s SET state=$4,completed=$5,timeout_generation=$6,
                 timeout_due=$7,revision=s.revision+1,last_modified=saved.stamp,
                 completed_at=CASE WHEN $5 THEN saved.stamp ELSE NULL END
             FROM saved WHERE s.tenant=saved.tenant AND s.kind=saved.kind
                 AND s.correlation=saved.correlation
             RETURNING s.last_modified,s.completed_at",
        )
        .bind(&saga.tenant)
        .bind(S::NAME)
        .bind(&saga.correlation)
        .bind(state)
        .bind(saga.completed)
        .bind(saga.timeout_generation)
        .bind(saga.timeout_due)
        .bind(saga.revision)
        .bind(S::VERSION as i32)
        .bind(saga.incarnation)
        .fetch_optional(self.connection())
        .await;
        match result {
            Ok(Some((modified, completed))) => {
                saga.revision += 1;
                saga.last_modified = Some(modified);
                saga.completed_at = completed;
                Ok(())
            }
            Ok(None) => {
                self.mark_rollback_only();
                Err(Error::StaleClaim)
            }
            Err(error) => {
                self.mark_rollback_only();
                Err(error.into())
            }
        }
    }

    /// Replaces the saga's current timer and saves its generation atomically.
    pub async fn schedule_saga_timeout<S: SagaState>(
        &mut self,
        saga: &mut Saga<S>,
        subscription: &str,
        due: DateTime<Utc>,
    ) -> Result<(), Error> {
        if saga.completed || saga.timeout_generation >= i64::MAX - saga.timer_floor {
            self.mark_rollback_only();
            return Err(Error::Invalid(
                "completed saga or exhausted timer generation",
            ));
        }
        saga.timeout_generation += 1;
        saga.timeout_due = Some(due);
        let timeout = SagaTimeout {
            kind: S::NAME.into(),
            correlation: saga.correlation.clone(),
            generation: saga.timer_floor + saga.timeout_generation,
        };
        let envelope = Envelope::encode(&timeout)?;
        self.stage(
            SAGA_TIMEOUT_SOURCE,
            &saga.tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, subscription, due)],
        )
        .await?;
        self.save_saga(saga).await
    }

    /// Explicitly migrates one locked state schema. Advances the revision but
    /// preserves business modification and completion times, including unknowns.
    /// After key reuse, use `migrate_current_saga` with a loaded snapshot.
    pub async fn migrate_saga<S: SagaState>(
        &mut self,
        tenant: &str,
        correlation: &str,
        from_version: u32,
        migrate: impl FnOnce(Value) -> Result<S, Error>,
    ) -> Result<(), Error> {
        self.migrate_locked::<S>(tenant, correlation, from_version, None, migrate)
            .await
    }

    /// Migrate only the exact incarnation and revision of the supplied snapshot.
    pub async fn migrate_current_saga<S: SagaState>(
        &mut self,
        current: &Saga<impl SagaState>,
        migrate: impl FnOnce(Value) -> Result<S, Error>,
    ) -> Result<(), Error> {
        let (kind, version) = current.schema();
        if kind != S::NAME {
            self.mark_rollback_only();
            return Err(Error::Invalid("saga type mismatch"));
        }
        self.migrate_locked::<S>(
            &current.tenant,
            &current.correlation,
            version,
            Some((current.incarnation, current.revision)),
            migrate,
        )
        .await
    }

    async fn migrate_locked<S: SagaState>(
        &mut self,
        tenant: &str,
        correlation: &str,
        from_version: u32,
        expected: Option<(Uuid, i64)>,
        migrate: impl FnOnce(Value) -> Result<S, Error>,
    ) -> Result<(), Error> {
        let result = async {
            if self.tenant().is_some_and(|trusted| trusted != tenant) {
                return Err(Error::StaleClaim);
            }
            if from_version == 0 || from_version >= S::VERSION || S::VERSION > i32::MAX as u32 { return Err(Error::Invalid("invalid saga migration versions")); }
            let row = sqlx::query("SELECT s.schema_version,s.state,s.incarnation,s.revision,k.timer_floor
                FROM raddle_sagas s LEFT JOIN raddle_saga_retired_keys k USING (tenant,kind,correlation)
                WHERE s.tenant=$1 AND s.kind=$2 AND s.correlation=$3 FOR UPDATE OF s")
                .bind(tenant).bind(S::NAME).bind(correlation).fetch_optional(self.connection()).await?
                .ok_or(Error::StaleClaim)?;
            let actual = (row.try_get::<Uuid,_>("incarnation")?,row.try_get::<i64,_>("revision")?);
            if match expected {
                Some(token) => token != actual,
                None => row.try_get::<Option<i64>,_>("timer_floor")?.is_some(),
            } {
                return Err(Error::StaleClaim);
            }
            if row.try_get::<i32,_>("schema_version")? != from_version as i32 { return Err(Error::Invalid("unexpected saga schema version")); }
            let state = serde_json::to_value(migrate(row.try_get("state")?)?).map_err(raddle::wire::WireError::from)?;
            sqlx::query("UPDATE raddle_sagas SET state=$4,schema_version=$5,revision=revision+1 WHERE tenant=$1 AND kind=$2 AND correlation=$3")
                .bind(tenant).bind(S::NAME).bind(correlation).bind(state).bind(S::VERSION as i32).execute(self.connection()).await?;
            Ok(())
        }.await;
        if result.is_err() {
            self.mark_rollback_only();
        }
        result
    }
}
