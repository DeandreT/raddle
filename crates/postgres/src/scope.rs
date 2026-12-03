use chrono::{DateTime, Utc};
use raddle::KafkaRecordCoordinates;
use raddle::wire::Envelope;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use uuid::Uuid;

use crate::{Claim, Delivery, Error};

/// An owned SQLx transaction whose durable effects share the application's connection.
///
/// No commit occurs until `commit` is called. Dropping the scope rolls back through
/// SQLx. Any failed staging operation poisons the scope, including validation
/// errors that would not themselves abort a PostgreSQL transaction.
pub struct Scope<'connection> {
    transaction: Transaction<'connection, Postgres>,
    poisoned: bool,
    claim: Option<Claim>,
}

// A borrowed future can be dropped while SQLx still has a statement in flight.
// Keep the surrounding transaction unusable unless the whole operation returns
// success, rather than allowing its caller to commit a partially staged batch.
struct StagingOperation<'scope, 'connection> {
    scope: &'scope mut Scope<'connection>,
    success: bool,
}

impl<'scope, 'connection> StagingOperation<'scope, 'connection> {
    fn new(scope: &'scope mut Scope<'connection>) -> Self {
        Self {
            scope,
            success: false,
        }
    }

    fn finish<T>(mut self, result: Result<T, Error>) -> Result<T, Error> {
        self.success = result.is_ok();
        result
    }
}

impl Drop for StagingOperation<'_, '_> {
    fn drop(&mut self) {
        if !self.success {
            self.scope.mark_rollback_only();
        }
    }
}

impl<'connection> Scope<'connection> {
    /// Takes ownership of an existing application transaction; never opens another.
    ///
    /// Repeatable Read and Serializable are supported. Concurrent admission may
    /// return PostgreSQL serialization failure (`40001`); retry the entire
    /// application transaction with a fresh snapshot, not just its staging call.
    pub fn enroll(transaction: Transaction<'connection, Postgres>) -> Self {
        Self {
            transaction,
            poisoned: false,
            claim: None,
        }
    }

    /// Gives application repositories the same transaction connection.
    ///
    /// Application errors must be propagated or followed by `mark_rollback_only`;
    /// swallowing a repository error cannot be detected by a wrapper.
    pub fn connection(&mut self) -> &mut PgConnection {
        &mut self.transaction
    }

    /// Prevents commit after an application-level failure, even if SQL succeeded.
    pub fn mark_rollback_only(&mut self) {
        self.poisoned = true;
    }

    /// Accepts one scoped idempotency key and its durable effects in this transaction.
    /// Repeated equivalent input returns the original message identity; changed input conflicts.
    pub async fn stage_idempotent(
        &mut self,
        source: &str,
        tenant: &str,
        key: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
    ) -> Result<Uuid, Error> {
        if self.poisoned {
            return Err(Error::RollbackOnly);
        }
        let operation = StagingOperation::new(self);
        let result = async {
            if source.is_empty() || source.len() > 128 || tenant.is_empty() || tenant.len() > 128 || key.is_empty() || key.len() > 128 || !key.bytes().all(|byte| byte.is_ascii_graphic()) { return Err(Error::Invalid("invalid idempotency key")); }
            let fingerprint = Sha256::digest(envelope.content_bytes()?).to_vec();
            let inserted = sqlx::query("INSERT INTO raddle_idempotency(tenant,source,key,request_hash,message_id) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING")
                .bind(tenant).bind(source).bind(key).bind(&fingerprint).bind(envelope.id()).execute(operation.scope.connection()).await?;
            if inserted.rows_affected() == 0 {
                let row = sqlx::query("SELECT request_hash,message_id FROM raddle_idempotency WHERE tenant=$1 AND source=$2 AND key=$3")
                    .bind(tenant).bind(source).bind(key).fetch_one(operation.scope.connection()).await?;
                if row.try_get::<Vec<u8>,_>("request_hash")? != fingerprint { return Err(Error::IdentityConflict); }
                return Ok(row.try_get("message_id")?);
            }
            operation.scope.stage(source, tenant, envelope, deliveries).await?;
            Ok(envelope.id())
        }.await;
        operation.finish(result)
    }

    /// Returns the authenticated tenant of the current delivery, if this is a worker scope.
    pub fn tenant(&self) -> Option<&str> {
        self.claim.as_ref().map(|claim| claim.tenant())
    }

    /// Original envelope for the current worker execution, including correlation metadata.
    /// Producer-owned scopes have no incoming envelope.
    pub fn envelope(&self) -> Result<Option<Envelope>, Error> {
        self.claim.as_ref().map(Claim::envelope).transpose()
    }

    pub(crate) fn with_claim(mut self, claim: Claim) -> Self {
        self.claim = Some(claim);
        self
    }

    /// Atomically stages independent subscriber jobs and outbox deliveries.
    ///
    /// Repeated identical custody is idempotent. Conflicting immutable content,
    /// including routing/schedule metadata, is rejected and poisons the scope.
    pub async fn stage(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
    ) -> Result<Vec<Uuid>, Error> {
        if self.poisoned {
            return Err(Error::RollbackOnly);
        }
        let operation = StagingOperation::new(self);
        let result = operation
            .scope
            .stage_inner(source, tenant, envelope, deliveries, false, None)
            .await;
        operation.finish(result)
    }

    /// Accepts already decoded canonical ingress with a retry-independent receipt
    /// time. Existing custody retains its original `available_at`; only this
    /// arrival-time difference is ignored. Content and all other delivery options
    /// still have to match (timestamps at PostgreSQL precision). Use `stage` for
    /// immutable explicit scheduling intent.
    ///
    /// Decrypt/validate/upcast BEFORE calling this method. Ciphertext nonces and
    /// rotated keys must never become the durable identity fingerprint.
    pub async fn stage_received(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
    ) -> Result<Vec<Uuid>, Error> {
        self.stage_ingress(source, tenant, envelope, deliveries, None)
            .await
    }

    /// Like [`Self::stage_received`], recording Kafka coordinates alongside the
    /// first accepted delivery. Equivalent duplicates reuse the original job and
    /// its original metadata, even if delivered at another Kafka position.
    pub async fn stage_received_kafka(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
        coordinates: &KafkaRecordCoordinates,
    ) -> Result<Vec<Uuid>, Error> {
        self.stage_ingress(source, tenant, envelope, deliveries, Some(coordinates))
            .await
    }

    async fn stage_ingress(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
        coordinates: Option<&KafkaRecordCoordinates>,
    ) -> Result<Vec<Uuid>, Error> {
        if self.poisoned {
            return Err(Error::RollbackOnly);
        }
        let operation = StagingOperation::new(self);
        let result = operation
            .scope
            .stage_inner(source, tenant, envelope, deliveries, true, coordinates)
            .await;
        operation.finish(result)
    }

    async fn stage_inner(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
        received: bool,
        coordinates: Option<&KafkaRecordCoordinates>,
    ) -> Result<Vec<Uuid>, Error> {
        if source.is_empty()
            || source.len() > 128
            || tenant.is_empty()
            || tenant.len() > 128
            || deliveries.len() > 256
        {
            return Err(Error::Invalid("invalid custody scope or fan-out size"));
        }
        envelope.validate(Default::default())?;
        sqlx::query("INSERT INTO raddle_quotas(tenant) VALUES($1) ON CONFLICT DO NOTHING")
            .bind(tenant)
            .execute(&mut *self.transaction)
            .await?;
        // A lock alone does not refresh a Repeatable Read snapshot. Writing a
        // new tuple version makes stale admissions fail with serialization
        // failure instead of counting jobs from before the preceding admission.
        let capacity: i32 =
            sqlx::query_scalar("UPDATE raddle_quotas SET max_pending=max_pending WHERE tenant=$1 RETURNING max_pending")
                .bind(tenant)
                .fetch_one(&mut *self.transaction)
                .await?;
        let bytes = envelope.to_vec()?;
        let mut ids = Vec::with_capacity(deliveries.len());
        let mut added = false;
        for delivery in deliveries {
            delivery.validate()?;
            // The tenant quota lock above serializes concurrent initial custody.
            // Compare canonical custody only after that lock, so a concurrent
            // nonce/key retry cannot race the first insert with another receipt time.
            let lookup = if received {
                "SELECT id,fingerprint,envelope,expires_at,partition_key,max_attempts FROM raddle_jobs WHERE source=$1 AND tenant=$2 AND destination=$3 AND kind=$4 AND message_id=$5"
            } else {
                "SELECT id,fingerprint FROM raddle_jobs WHERE source=$1 AND tenant=$2 AND destination=$3 AND kind=$4 AND message_id=$5"
            };
            let existing = sqlx::query(lookup)
                .bind(source)
                .bind(tenant)
                .bind(&delivery.destination)
                .bind(delivery.kind.as_str())
                .bind(envelope.id())
                .fetch_optional(&mut *self.transaction)
                .await?;
            if received && let Some(existing) = &existing {
                // Compare canonical content directly: PostgreSQL stores receipt
                // timestamps at microsecond precision, so rebuilding the original
                // full fingerprint from its stored time could lose nanoseconds.
                let expiry: Option<DateTime<Utc>> = existing.try_get("expires_at")?;
                if existing.try_get::<Vec<u8>, _>("envelope")? != bytes
                    || expiry.map(|time| time.timestamp_micros())
                        != delivery.expires_at.map(|time| time.timestamp_micros())
                    || existing.try_get::<Option<String>, _>("partition_key")?
                        != delivery.partition_key
                    || existing.try_get::<i32, _>("max_attempts")? != delivery.max_attempts as i32
                {
                    return Err(Error::IdentityConflict);
                }
                ids.push(existing.try_get("id")?);
                continue;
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
            let fingerprint = digest.finalize().to_vec();
            // Fingerprints are immutable. Reading existing custody without a
            // row lock avoids a quota-lock/inbox-lock inversion with workers.
            if let Some(existing) = existing {
                if existing.try_get::<Vec<u8>, _>("fingerprint")? != fingerprint {
                    return Err(Error::IdentityConflict);
                }
                ids.push(existing.try_get("id")?);
                continue;
            }
            let id = Uuid::new_v4();
            let inserted: Option<Uuid> = sqlx::query_scalar(
                "INSERT INTO raddle_jobs (id,source,tenant,destination,kind,message_id,envelope,fingerprint,partition_key,available_at,expires_at,max_attempts,kafka_topic,kafka_partition,kafka_offset) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) ON CONFLICT (source,tenant,destination,kind,message_id) DO NOTHING RETURNING id"
            ).bind(id).bind(source).bind(tenant).bind(&delivery.destination).bind(delivery.kind.as_str()).bind(envelope.id()).bind(&bytes).bind(&fingerprint).bind(&delivery.partition_key).bind(delivery.available_at).bind(delivery.expires_at).bind(delivery.max_attempts as i32)
                .bind(coordinates.map(KafkaRecordCoordinates::topic))
                .bind(coordinates.map(KafkaRecordCoordinates::partition))
                .bind(coordinates.map(KafkaRecordCoordinates::offset))
                .fetch_optional(&mut *self.transaction).await?;
            if let Some(id) = inserted {
                added = true;
                ids.push(id);
                continue;
            }
            let existing = sqlx::query("SELECT id,fingerprint FROM raddle_jobs WHERE source=$1 AND tenant=$2 AND destination=$3 AND kind=$4 AND message_id=$5")
                .bind(source).bind(tenant).bind(&delivery.destination).bind(delivery.kind.as_str()).bind(envelope.id()).fetch_one(&mut *self.transaction).await?;
            if existing.try_get::<Vec<u8>, _>("fingerprint")? != fingerprint {
                return Err(Error::IdentityConflict);
            }
            ids.push(existing.try_get("id")?);
        }
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND status IN ('ready','active')",
        )
        .bind(tenant)
        .fetch_one(&mut *self.transaction)
        .await?;
        let completing = i64::from(
            self.claim
                .as_ref()
                .is_some_and(|claim| claim.tenant() == tenant),
        );
        if added && pending - completing > i64::from(capacity) {
            return Err(Error::Capacity);
        }
        Ok(ids)
    }

    /// Commits business writes, staged effects, and optional inbox completion together.
    ///
    /// An I/O failure during commit has an uncertain outcome. Reconcile by message
    /// identity; never infer that it is safe to repeat external actions.
    pub async fn commit(mut self, now: DateTime<Utc>) -> Result<(), Error> {
        if self.poisoned {
            self.transaction.rollback().await?;
            return Err(Error::RollbackOnly);
        }
        if let Some(claim) = &self.claim {
            let result = sqlx::query("UPDATE raddle_jobs SET status='completed',completed_at=$4,owner=NULL,lease_until=NULL,last_error=NULL WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active'")
                .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(now).execute(&mut *self.transaction).await?;
            if result.rows_affected() != 1 {
                self.transaction.rollback().await?;
                return Err(Error::StaleClaim);
            }
        }
        self.transaction.commit().await?;
        Ok(())
    }

    /// Explicitly rolls back all application and messaging effects.
    pub async fn rollback(self) -> Result<(), Error> {
        Ok(self.transaction.rollback().await?)
    }
}
