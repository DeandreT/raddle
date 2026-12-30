use std::{borrow::Cow, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use sha2::{Digest, Sha256};
use sqlx::{Row, Sqlite, SqliteConnection, Transaction};
use uuid::Uuid;

use crate::clock::Clock;
use crate::execution::Execution;
use crate::saga::SAGA_ID_HEADER;
use crate::{Claim, Delivery, Error};

mod documents;
pub use documents::Documents;

#[derive(Clone, Copy)]
enum StageMode<'a> {
    Ordinary,
    Scheduled(Option<&'a str>),
    Received,
}

enum ScopeTransaction<'connection> {
    Enrolled(Transaction<'connection, Sqlite>),
    Execution(Execution),
}

impl ScopeTransaction<'_> {
    fn connection(&mut self) -> &mut SqliteConnection {
        match self {
            Self::Enrolled(transaction) => transaction,
            Self::Execution(execution) => execution.connection(),
        }
    }

    async fn commit(self) -> Result<(), sqlx::Error> {
        match self {
            Self::Enrolled(transaction) => transaction.commit().await,
            Self::Execution(execution) => execution.commit().await,
        }
    }

    async fn rollback(self) -> Result<(), sqlx::Error> {
        match self {
            Self::Enrolled(transaction) => transaction.rollback().await,
            Self::Execution(execution) => execution.rollback().await,
        }
    }
}

/// Owns the application's actual SQLite transaction and all staged effects.
pub struct Scope<'connection> {
    transaction: ScopeTransaction<'connection>,
    poisoned: bool,
    claim: Option<Claim>,
    saga_id: Option<String>,
}

// A caller may drop a borrowed write future and retain this Scope.
// Poison before that borrow is released unless the complete operation succeeded.
pub(super) struct WriteOperation<'scope, 'connection> {
    pub(super) scope: &'scope mut Scope<'connection>,
    success: bool,
}

impl WriteOperation<'_, '_> {
    pub(super) fn finish<T, E>(mut self, result: Result<T, E>) -> Result<T, E> {
        self.success = result.is_ok();
        result
    }
}

impl Drop for WriteOperation<'_, '_> {
    fn drop(&mut self) {
        if !self.success {
            self.scope.mark_rollback_only();
        }
    }
}

impl<'connection> Scope<'connection> {
    /// Enrolls an existing transaction. Prefer `BEGIN IMMEDIATE` for read/write operations.
    pub fn enroll(transaction: Transaction<'connection, Sqlite>) -> Self {
        Self {
            transaction: ScopeTransaction::Enrolled(transaction),
            poisoned: false,
            claim: None,
            saga_id: None,
        }
    }
    /// Gives application repositories the same connection.
    pub fn connection(&mut self) -> &mut SqliteConnection {
        self.transaction.connection()
    }
    /// Prevents commit after an application-level error.
    pub fn mark_rollback_only(&mut self) {
        self.poisoned = true;
    }
    pub(super) fn write_operation(&mut self) -> Result<WriteOperation<'_, 'connection>, Error> {
        if self.poisoned {
            return Err(Error::RollbackOnly);
        }
        Ok(WriteOperation {
            scope: self,
            success: false,
        })
    }
    /// Authenticated tenant for a worker execution; absent on producer scopes.
    pub fn tenant(&self) -> Option<&str> {
        self.claim.as_ref().map(Claim::tenant)
    }

    pub(super) fn inbox_job_id(&self) -> Option<&str> {
        self.claim.as_ref().map(|claim| claim.id.as_str())
    }

    /// Whether this handler received an explicitly scheduled delivery on its
    /// initial promotion. Producer scopes and recovered attempts return false.
    pub fn promoted_schedule(&self) -> bool {
        self.claim.as_ref().is_some_and(Claim::promoted_schedule)
    }

    /// Original envelope for a worker execution, absent on producer scopes.
    pub fn envelope(&self) -> Result<Option<Envelope>, Error> {
        self.claim.as_ref().map(Claim::envelope).transpose()
    }
    pub(crate) fn with_claim(mut self, claim: Claim) -> Self {
        self.claim = Some(claim);
        self
    }

    pub(crate) fn bind_saga(&mut self, id: String) {
        self.saga_id = Some(id);
    }

    pub(crate) fn execution(execution: Execution) -> Self {
        Self {
            transaction: ScopeTransaction::Execution(execution),
            poisoned: false,
            claim: None,
            saga_id: None,
        }
    }

    pub(crate) async fn start_deadline(&mut self, timeout: Duration) -> Result<(), Error> {
        let ScopeTransaction::Execution(execution) = &mut self.transaction else {
            return Err(Error::Invalid("not a worker execution"));
        };
        Ok(execution.set_deadline(timeout).await?)
    }

    pub(crate) async fn stop_deadline(&mut self) -> Result<bool, Error> {
        let ScopeTransaction::Execution(execution) = &mut self.transaction else {
            return Err(Error::Invalid("not a worker execution"));
        };
        Ok(execution.stop_deadline().await?)
    }

    /// Stages all local/remote destinations atomically with application writes.
    /// A failed or cancelled borrowed staging operation makes this scope rollback-only.
    /// An active saga supplies a default `saga-id` and restricts staging to the
    /// persisted inbox tenant.
    pub async fn stage(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
    ) -> Result<Vec<Uuid>, Error> {
        self.stage_deliveries(source, tenant, envelope, deliveries, StageMode::Ordinary)
            .await
    }

    /// Books one-off deliveries at their configured `available_at`, atomically
    /// with application writes. The trusted tenant argument scopes the booking;
    /// the original `saga-id` header, when present, is indexed for management.
    /// Ordinary delayed staging and retry work do not become bookings.
    pub async fn stage_scheduled(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
    ) -> Result<Vec<Uuid>, Error> {
        self.stage_scheduled_with_group(source, tenant, envelope, deliveries, None)
            .await
    }

    /// Books deliveries with an optional exact management group, independent of
    /// routing. Groups over 500 UTF-16 units retain producer identity but are
    /// stored as ungrouped. Reusing a booking with a different group conflicts.
    pub async fn stage_scheduled_with_group(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
        group_id: Option<&str>,
    ) -> Result<Vec<Uuid>, Error> {
        self.stage_deliveries(
            source,
            tenant,
            envelope,
            deliveries,
            StageMode::Scheduled(group_id),
        )
        .await
    }

    /// Stages validated ingress while retaining the original arrival time on
    /// redelivery. All other immutable delivery options must still match.
    pub async fn stage_received(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
    ) -> Result<Vec<Uuid>, Error> {
        self.stage_deliveries(source, tenant, envelope, deliveries, StageMode::Received)
            .await
    }

    /// Stages immutable ordinary local grouping custody alongside application writes.
    /// A failed or cancelled staging operation leaves the scope rollback-only.
    pub async fn stage_grouped(
        &mut self,
        source: &str,
        prepared: &crate::grouping::Prepared<'_>,
    ) -> Result<Uuid, Error> {
        let operation = self.write_operation()?;
        let result = operation
            .scope
            .stage_inner(
                source,
                prepared.tenant,
                prepared.envelope,
                std::slice::from_ref(prepared.delivery),
                StageMode::Ordinary,
                Some(prepared),
            )
            .await
            .and_then(|ids| match ids.as_slice() {
                [id] => Ok(*id),
                _ => Err(Error::Invalid("expected one grouped delivery")),
            });
        operation.finish(result)
    }

    async fn stage_deliveries(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
        mode: StageMode<'_>,
    ) -> Result<Vec<Uuid>, Error> {
        let operation = self.write_operation()?;
        let result = operation
            .scope
            .stage_inner(source, tenant, envelope, deliveries, mode, None)
            .await;
        operation.finish(result)
    }
    async fn stage_inner(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
        mode: StageMode<'_>,
        grouping: Option<&crate::grouping::Prepared<'_>>,
    ) -> Result<Vec<Uuid>, Error> {
        let domain = grouping.map(|value| value.grouping.domain());
        let slot = grouping.and_then(|value| value.slot);
        if grouping.is_none() {
            envelope.require_legacy_dispatch()?;
        }
        if source.is_empty()
            || source.len() > 128
            || tenant.is_empty()
            || tenant.len() > 128
            || deliveries.len() > 256
        {
            return Err(Error::Invalid("invalid custody bounds"));
        }
        let envelope = if let Some(id) = &self.saga_id {
            if self.tenant() != Some(tenant) {
                return Err(Error::Invalid(
                    "outgoing tenant does not match saga execution",
                ));
            }
            match envelope.headers().get(SAGA_ID_HEADER) {
                Some(value) if !value.is_empty() => Cow::Borrowed(envelope),
                _ => Cow::Owned(
                    envelope
                        .clone()
                        .with_header(SAGA_ID_HEADER.into(), id.clone())?,
                ),
            }
        } else {
            Cow::Borrowed(envelope)
        };
        envelope.validate(Default::default())?;
        let bytes = envelope.to_vec()?;
        let scheduled = matches!(mode, StageMode::Scheduled(_));
        let schedule_group = match mode {
            StageMode::Scheduled(group) => group,
            _ => None,
        };
        let stored_group = schedule_group.filter(|s| s.encode_utf16().count() <= 500);
        if stored_group.is_some_and(|s| s.contains('\0')) {
            return Err(Error::Invalid("invalid schedule group"));
        }
        let contract = scheduled.then(|| envelope.contract());
        let saga = contract.and_then(|_| envelope.headers().get("saga-id"));
        let mut ids = Vec::with_capacity(deliveries.len());
        let mut added = false;
        for delivery in deliveries {
            delivery.validate()?;
            if let Some(grouping) = grouping {
                grouping
                    .grouping
                    .enroll(self.transaction.connection(), &delivery.destination)
                    .await?;
            } else if delivery.kind == crate::DeliveryKind::Local {
                crate::grouping::require_legacy(
                    self.transaction.connection(),
                    &delivery.destination,
                )
                .await?;
            }
            let mut digest = Sha256::new();
            digest.update(&bytes);
            digest.update(
                serde_json::to_vec(&(
                    delivery.available_at,
                    delivery.expires_at,
                    &delivery.partition_key,
                    delivery.max_attempts,
                ))
                .map_err(raddle::wire::WireError::from)?,
            );
            if scheduled {
                digest.update(b"\0raddle.sqlite.scheduled");
                if let Some(group) = schedule_group {
                    digest.update(b"\0schedule-group\0");
                    digest.update(group.as_bytes());
                }
            }
            if let Some(domain) = domain {
                digest.update(b"\0raddle.sqlite.grouping.v1\0");
                digest.update(domain.as_bytes());
                digest.update(slot.unwrap_or(-1).to_be_bytes());
            }
            let fingerprint = digest.finalize().to_vec();
            let existing=sqlx::query("SELECT id,fingerprint,envelope,expires_at,partition_key,max_attempts,scheduled_contract FROM raddle_jobs WHERE source=? AND tenant=? AND destination=? AND kind=? AND message_id=?")
                .bind(source).bind(tenant).bind(&delivery.destination).bind(delivery.kind.as_str()).bind(envelope.id().to_string()).fetch_optional(self.transaction.connection()).await?;
            if let Some(existing) = existing {
                let equivalent = if matches!(mode, StageMode::Received) {
                    existing.try_get::<Vec<u8>, _>("envelope")? == bytes
                        && existing.try_get::<Option<i64>, _>("expires_at")?
                            == delivery.expires_at.map(|time| time.timestamp_millis())
                        && existing.try_get::<Option<String>, _>("partition_key")?
                            == delivery.partition_key
                        && existing.try_get::<i64, _>("max_attempts")?
                            == i64::from(delivery.max_attempts)
                        && existing
                            .try_get::<Option<String>, _>("scheduled_contract")?
                            .is_none()
                } else {
                    existing.try_get::<Vec<u8>, _>("fingerprint")? == fingerprint
                };
                if !equivalent {
                    return Err(Error::IdentityConflict);
                }
                ids.push(
                    Uuid::parse_str(existing.try_get("id")?)
                        .map_err(|_| Error::Invalid("corrupt job ID"))?,
                );
                continue;
            }
            let id = Uuid::new_v4();
            let insert = if domain.is_some() {
                "INSERT INTO raddle_jobs(id,source,tenant,destination,kind,message_id,envelope,fingerprint,available_at,expires_at,partition_key,max_attempts,scheduled_contract,scheduled_saga,grouping_domain,grouping_slot) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
            } else {
                "INSERT INTO raddle_jobs(id,source,tenant,destination,kind,message_id,envelope,fingerprint,available_at,expires_at,partition_key,max_attempts,scheduled_contract,scheduled_saga) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
            };
            let mut insert = sqlx::query(insert)
                .bind(id.to_string())
                .bind(source)
                .bind(tenant)
                .bind(&delivery.destination)
                .bind(delivery.kind.as_str())
                .bind(envelope.id().to_string())
                .bind(&bytes)
                .bind(fingerprint)
                .bind(delivery.available_at.timestamp_millis())
                .bind(delivery.expires_at.map(|time| time.timestamp_millis()))
                .bind(&delivery.partition_key)
                .bind(i64::from(delivery.max_attempts))
                .bind(contract)
                .bind(saga);
            if let Some(domain) = domain {
                insert = insert.bind(domain).bind(slot);
            }
            insert.execute(self.transaction.connection()).await?;
            if let Some(group) = stored_group {
                sqlx::query("UPDATE raddle_jobs SET scheduled_group=? WHERE id=?")
                    .bind(group)
                    .bind(id.to_string())
                    .execute(self.transaction.connection())
                    .await?;
            }
            ids.push(id);
            added = true;
        }
        sqlx::query("INSERT INTO raddle_quotas(tenant) VALUES(?) ON CONFLICT DO NOTHING")
            .bind(tenant)
            .execute(self.transaction.connection())
            .await?;
        let capacity: i64 =
            sqlx::query_scalar("SELECT max_pending FROM raddle_quotas WHERE tenant=?")
                .bind(tenant)
                .fetch_one(self.transaction.connection())
                .await?;
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM raddle_jobs WHERE tenant=? AND status IN ('ready','active')",
        )
        .bind(tenant)
        .fetch_one(self.transaction.connection())
        .await?;
        let completing = i64::from(
            self.claim
                .as_ref()
                .is_some_and(|claim| claim.tenant() == tenant),
        );
        if added && pending - completing > capacity {
            return Err(Error::Capacity);
        }
        Ok(ids)
    }
    /// Commits application writes, messages, and optional inbox completion together.
    pub async fn commit(mut self, now: DateTime<Utc>) -> Result<(), Error> {
        let clock = Clock::new(now);
        if self.poisoned {
            self.transaction.rollback().await?;
            return Err(Error::RollbackOnly);
        }
        if let Some(claim) = &self.claim {
            // Flush any previously queued SQLite operation before sampling time.
            // The execution already holds the single-writer transaction.
            sqlx::query("SELECT 1")
                .execute(self.transaction.connection())
                .await?;
            let now = clock.now()?;
            let result=sqlx::query("UPDATE raddle_jobs SET status='completed',completed_at=?,lease_until=NULL WHERE id=? AND generation=? AND status='active' AND lease_until>?")
                .bind(now).bind(&claim.id).bind(claim.generation).bind(now).execute(self.transaction.connection()).await?;
            if result.rows_affected() != 1 {
                self.transaction.rollback().await?;
                return Err(Error::StaleClaim);
            }
        }
        Ok(self.transaction.commit().await?)
    }
    /// Rolls back every effect explicitly; dropping the scope also rolls back.
    pub async fn rollback(self) -> Result<(), Error> {
        Ok(self.transaction.rollback().await?)
    }
}
