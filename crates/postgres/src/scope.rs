use chrono::{DateTime, Utc};
use raddle::KafkaRecordCoordinates;
use raddle::wire::Envelope;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction, postgres::PgConnectOptions};
use uuid::Uuid;

use crate::cluster::{Cluster, ClusterError, Lease, exclusive_inbox_agent};
use crate::grouping::{self, Prepared};
use crate::{Claim, Delivery, DeliveryKind, Error};

struct GroupedStage<'a> {
    prepared: Prepared<'a>,
    root: &'a Envelope,
    path: &'a [(String, u32)],
    route_plan: Option<&'a [u8; 32]>,
}

enum Admission<'a> {
    Standard,
    Scheduled(Option<&'a str>),
    Received(Option<&'a KafkaRecordCoordinates>),
    UnknownJson(&'a [u8]),
    Exclusive(Option<&'a KafkaRecordCoordinates>),
    Grouped(GroupedStage<'a>),
}

fn validate_exclusive(envelope: &Envelope, delivery: &Delivery, agent: &str) -> Result<(), Error> {
    if delivery.kind != DeliveryKind::ExclusiveInbox
        || delivery.partition_key.as_deref() != Some(delivery.destination.as_str())
    {
        return Err(Error::Invalid("invalid exclusive inbox binding"));
    }
    if agent != exclusive_inbox_agent(&delivery.destination)? {
        return Err(ClusterError::StaleLease.into());
    }
    envelope.require_plaintext()?;
    if !envelope
        .dispatch()
        .is_some_and(|d| d.is_resolved() && d.group().is_some())
    {
        return Err(Error::Invalid(
            "exclusive ingress requires a resolved group",
        ));
    }
    Ok(())
}

/// An owned SQLx transaction whose durable effects share the application's connection.
///
/// No commit occurs until `commit` is called. Dropping the scope rolls back through
/// SQLx. Any failed staging operation poisons the scope, including validation
/// errors that would not themselves abort a PostgreSQL transaction.
pub struct Scope<'connection> {
    transaction: Transaction<'connection, Postgres>,
    poisoned: bool,
    claim: Option<Claim>,
    #[cfg(feature = "store-metrics")]
    metrics: Option<crate::store_metrics::StoreMetrics>,
    saga_id: Option<String>,
    store_options: Option<Arc<PgConnectOptions>>,
    grouped_pool: Option<PgPool>,
    guard_commit: bool,
}

// A borrowed future can be dropped while SQLx still has a statement in flight.
// Keep the surrounding transaction unusable unless the whole operation returns
// success, rather than allowing its caller to commit a partially staged batch.
pub(crate) struct StagingOperation<'scope, 'connection> {
    pub(crate) scope: &'scope mut Scope<'connection>,
    success: bool,
}

impl<'scope, 'connection> StagingOperation<'scope, 'connection> {
    pub(crate) fn try_new(scope: &'scope mut Scope<'connection>) -> Result<Self, Error> {
        if scope.poisoned {
            return Err(Error::RollbackOnly);
        }
        Ok(Self::new(scope))
    }

    fn new(scope: &'scope mut Scope<'connection>) -> Self {
        Self {
            scope,
            success: false,
        }
    }

    pub(crate) fn finish<T>(mut self, result: Result<T, Error>) -> Result<T, Error> {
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
            #[cfg(feature = "store-metrics")]
            metrics: None,
            saga_id: None,
            store_options: None,
            grouped_pool: None,
            guard_commit: false,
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
            envelope.require_legacy_dispatch()?;
            if source.is_empty() || source.len() > 128 || tenant.is_empty() || tenant.len() > 128 || key.is_empty() || key.len() > 128 || !key.bytes().all(|byte| byte.is_ascii_graphic()) { return Err(Error::Invalid("invalid idempotency key")); }
            let envelope = operation.scope.apply_saga_header(envelope)?;
            let fingerprint = Sha256::digest(envelope.content_bytes()?).to_vec();
            let inserted = sqlx::query("INSERT INTO raddle_idempotency(tenant,source,key,request_hash,message_id) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING")
                .bind(tenant).bind(source).bind(key).bind(&fingerprint).bind(envelope.id()).execute(operation.scope.connection()).await?;
            if inserted.rows_affected() == 0 {
                let row = sqlx::query("SELECT request_hash,message_id FROM raddle_idempotency WHERE tenant=$1 AND source=$2 AND key=$3")
                    .bind(tenant).bind(source).bind(key).fetch_one(operation.scope.connection()).await?;
                if row.try_get::<Vec<u8>,_>("request_hash")? != fingerprint { return Err(Error::IdentityConflict); }
                return Ok(row.try_get("message_id")?);
            }
            operation.scope.stage(source, tenant, &envelope, deliveries).await?;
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

    /// Returns an enriched envelope only when this exact ordinary inbox attempt
    /// has recorded activity. An original application header is not evidence of
    /// activity. [`Scope::envelope`] always retains the original headers.
    pub async fn attempt_envelope(&mut self) -> Result<Option<Envelope>, Error> {
        let Some(claim) = self.claim.as_ref().filter(|c| c.ordinary_inbox) else {
            return Ok(None);
        };
        let activity: Option<String> = sqlx::query_scalar(
            "SELECT previous_attempt_activity_id FROM raddle_jobs
             WHERE id=$1 AND activity_generation=$2 AND generation=$2 AND owner=$3 AND status='active'",
        )
        .bind(claim.id)
        .bind(claim.generation)
        .bind(claim.owner)
        .fetch_optional(&mut *self.transaction)
        .await?;
        let Some(value) = activity else {
            return Ok(None);
        };
        Ok(Some(claim.envelope()?.with_header(
            crate::PREVIOUS_ATTEMPT_ACTIVITY_ID.into(),
            value,
        )?))
    }

    #[cfg(feature = "store-metrics")]
    pub(crate) fn with_store_metrics(
        mut self,
        metrics: Option<crate::store_metrics::StoreMetrics>,
    ) -> Self {
        self.metrics = metrics;
        self
    }

    pub(crate) fn with_claim(mut self, claim: Claim) -> Self {
        self.claim = Some(claim);
        self
    }

    pub(crate) fn bind_saga(&mut self, id: &str) {
        self.saga_id = Some(id.into());
    }

    fn apply_saga_header<'a>(&self, envelope: &'a Envelope) -> Result<Cow<'a, Envelope>, Error> {
        let key = crate::saga::SAGA_ID_HEADER;
        match &self.saga_id {
            Some(id) if envelope.headers().get(key).is_none_or(String::is_empty) => Ok(Cow::Owned(
                envelope.clone().with_header(key.into(), id.clone())?,
            )),
            _ => Ok(Cow::Borrowed(envelope)),
        }
    }

    pub(crate) fn with_grouped_pool(mut self, pool: PgPool, guard_commit: bool) -> Self {
        self.store_options = Some(pool.connect_options());
        self.grouped_pool = Some(pool);
        self.guard_commit = guard_commit;
        self
    }

    pub(crate) fn with_store(mut self, store: &crate::Store) -> Self {
        self.store_options = Some(store.pool.connect_options());
        self
    }

    /// Whether this transaction was opened by the selected Store's pool.
    /// An application-enrolled transaction has no runtime store binding.
    pub fn shares_store(&self, store: &crate::Store) -> bool {
        self.store_options
            .as_ref()
            .is_some_and(|options| Arc::ptr_eq(options, &store.pool.connect_options()))
    }

    /// Whether this worker transaction can stage effects for the exact same
    /// configured SQLx pool. Cloning the Store preserves the pool binding.
    pub fn shares_grouped_store(&self, store: &crate::Store) -> bool {
        self.grouped_pool.as_ref().is_some_and(|pool| {
            std::sync::Arc::ptr_eq(&pool.connect_options(), &store.pool.connect_options())
        })
    }

    /// True only for a scope opened from a grouping-aware fenced claim.
    pub fn is_grouped_execution(&self) -> bool {
        self.claim
            .as_ref()
            .is_some_and(|claim| claim.grouping_mode.is_some())
    }

    /// Atomically stages independent subscriber jobs and outbox deliveries.
    ///
    /// During a registered saga transition, a missing `saga-id` header is
    /// populated from the active saga. Explicit nonempty headers are preserved.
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
        let result = async {
            let envelope = operation.scope.apply_saga_header(envelope)?;
            operation
                .scope
                .stage_inner(source, tenant, &envelope, deliveries, Admission::Standard)
                .await
        }
        .await;
        operation.finish(result)
    }

    /// Books local deliveries for one-off execution on the normal worker.
    ///
    /// New bookings must be in the future and precede any expiry. Each booking
    /// retains the canonical wire contract and the authorized custody tenant.
    /// Repeating the same booking returns its original delivery ID without
    /// resetting an operator's reschedule or cancellation. Ordinary `stage`
    /// calls, even with future eligibility, do not create managed bookings.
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

    /// Books local deliveries with an optional exact management group, independent
    /// of routing. Groups over 500 UTF-16 units retain producer identity but are
    /// stored as ungrouped. Reusing a booking with a different group conflicts.
    pub async fn stage_scheduled_with_group(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
        group_id: Option<&str>,
    ) -> Result<Vec<Uuid>, Error> {
        if self.poisoned {
            return Err(Error::RollbackOnly);
        }
        let operation = StagingOperation::new(self);
        let result = async {
            let envelope = operation.scope.apply_saga_header(envelope)?;
            operation
                .scope
                .stage_inner(
                    source,
                    tenant,
                    &envelope,
                    deliveries,
                    Admission::Scheduled(group_id),
                )
                .await
        }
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

    /// Accepts one explicitly tracked, unhandled JSON delivery. Only a new
    /// admission retains the original; duplicate checks use canonical content.
    pub async fn stage_unknown_json(
        &mut self,
        source: &str,
        tenant: &str,
        original: &[u8],
        delivery: &Delivery,
    ) -> Result<Vec<Uuid>, Error> {
        if self.poisoned {
            return Err(Error::RollbackOnly);
        }
        let operation = StagingOperation::new(self);
        let result = async {
            let envelope = Envelope::from_slice(original, Default::default())?;
            envelope.require_plaintext()?;
            if delivery.kind != DeliveryKind::Local {
                return Err(Error::Invalid("unknown JSON requires a local inbox"));
            }
            operation
                .scope
                .stage_inner(
                    source,
                    tenant,
                    &envelope,
                    std::slice::from_ref(delivery),
                    Admission::UnknownJson(original),
                )
                .await
        }
        .await;
        operation.finish(result)
    }

    /// Accepts canonical Kafka ingress and its native coordinates atomically.
    /// Equivalent duplicates keep the coordinates of the first admission.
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

    /// Admit one resolved business group to an assigned exclusive inbox.
    ///
    /// Supply the source, tenant and numbered destination from trusted routing
    /// configuration, never from message headers. Use the destination itself as
    /// the SQL predecessor key. The transport key remains part of the envelope.
    /// Both the owner-local shortcut and broker ingress must use the same custody
    /// identity. Equivalent redelivery keeps the first coordinates, including None.
    ///
    /// Give independent topologies disjoint destinations when they share a jobs
    /// table and tenant, even across brokers or projects. Source distinguishes
    /// custody identities, but claim and recovery select by tenant, kind and
    /// destination. Separate cluster namespaces do not isolate those jobs.
    ///
    /// Call on a fresh scope before other writes. This checks the destination's
    /// exact agent and holds [`Self::enforce_exclusive_admission`]'s fence until
    /// commit or rollback. Same-slot dispatch contention fails with `55P03`;
    /// retry outside the handler. Acknowledge only after successful commit.
    pub async fn stage_received_exclusive(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        delivery: &Delivery,
        (cluster, lease): (&Cluster, &Lease),
        coordinates: Option<&KafkaRecordCoordinates>,
    ) -> Result<Uuid, Error> {
        if self.poisoned {
            return Err(Error::RollbackOnly);
        }
        let operation = StagingOperation::new(self);
        let result = async {
            if tenant.contains('\0') || source.contains('\0') {
                return Err(Error::Invalid("invalid exclusive inbox origin"));
            }
            validate_exclusive(envelope, delivery, lease.agent())?;
            operation
                .scope
                .enforce_exclusive_admission(cluster, lease, &delivery.destination)
                .await?;
            operation
                .scope
                .stage_inner(
                    source,
                    tenant,
                    envelope,
                    std::slice::from_ref(delivery),
                    Admission::Exclusive(coordinates),
                )
                .await?
                .pop()
                .ok_or(Error::Invalid("exclusive custody missing"))
        }
        .await;
        operation.finish(result)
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
            .stage_inner(
                source,
                tenant,
                envelope,
                deliveries,
                Admission::Received(coordinates),
            )
            .await;
        operation.finish(result)
    }

    /// Accept one prepared local branch. The original input, resolved envelope,
    /// delivery job and its sequencing assignment share this transaction.
    pub async fn stage_grouped(
        &mut self,
        source: &str,
        original: &Envelope,
        path: &[(String, u32)],
        prepared: Prepared<'_>,
    ) -> Result<Uuid, Error> {
        self.stage_grouped_branch(source, original, path, None, prepared)
            .await
    }

    /// Like `stage_grouped`, also freezes the current routing plan's SHA-256
    /// digest. Accepted siblings keep their own results; a changed plan cannot
    /// add or replace a branch under a previously accepted root identity.
    pub async fn stage_grouped_branch(
        &mut self,
        source: &str,
        original: &Envelope,
        path: &[(String, u32)],
        route_plan: Option<&[u8; 32]>,
        prepared: Prepared<'_>,
    ) -> Result<Uuid, Error> {
        if self.poisoned {
            return Err(Error::RollbackOnly);
        }
        let operation = StagingOperation::new(self);
        let tenant = prepared.tenant.clone();
        let result = operation
            .scope
            .stage_inner(
                source,
                &tenant,
                prepared.envelope,
                std::slice::from_ref(prepared.delivery),
                Admission::Grouped(GroupedStage {
                    prepared,
                    root: original,
                    path,
                    route_plan,
                }),
            )
            .await
            .and_then(|ids| {
                ids.into_iter()
                    .next()
                    .ok_or(Error::Invalid("grouped custody missing"))
            });
        operation.finish(result)
    }

    async fn stage_inner(
        &mut self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        deliveries: &[Delivery],
        admission: Admission<'_>,
    ) -> Result<Vec<Uuid>, Error> {
        let (scheduled_contract, schedule_group) = match &admission {
            Admission::Scheduled(group) => (Some(envelope.contract()), *group),
            _ => (None, None),
        };
        let stored_group = schedule_group.filter(|s| s.encode_utf16().count() <= 500);
        if stored_group.is_some_and(|s| s.contains('\0')) {
            return Err(Error::Invalid("invalid schedule group"));
        }
        if !matches!(admission, Admission::Grouped(_) | Admission::Exclusive(_)) {
            envelope.require_legacy_dispatch()?;
        }
        let mut unknown_json = None;
        let (received, coordinates, grouped) = match admission {
            Admission::UnknownJson(bytes) => {
                unknown_json = Some(bytes);
                (true, None, None)
            }
            Admission::Standard | Admission::Scheduled(_) => (false, None, None),
            Admission::Received(coordinates) | Admission::Exclusive(coordinates) => {
                (true, coordinates, None)
            }
            Admission::Grouped(grouped) => (true, None, Some(grouped)),
        };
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
        if let Some(grouped) = &grouped {
            if let Some(id) = grouping::receipt(
                self.connection(),
                source,
                tenant,
                grouped.root,
                &grouped.prepared.delivery.destination,
                grouped.path,
                grouped.route_plan,
            )
            .await?
            {
                return Ok(vec![id]);
            }
            grouped
                .prepared
                .binding
                .enroll(self.connection(), &grouped.prepared.delivery.destination)
                .await?;
        }
        let domain = grouped
            .as_ref()
            .map(|grouped| grouped.prepared.binding.domain());
        let count = grouped
            .as_ref()
            .map(|grouped| grouped.prepared.binding.slot_count());
        let slot = grouped.as_ref().and_then(|grouped| grouped.prepared.slot);
        let group = grouped.as_ref().and_then(|grouped| grouped.prepared.group);
        let bytes = envelope.to_vec()?;
        let booking_clock: Option<DateTime<Utc>> = if scheduled_contract.is_some() {
            Some(
                sqlx::query_scalar("SELECT statement_timestamp()")
                    .fetch_one(&mut *self.transaction)
                    .await?,
            )
        } else {
            None
        };
        let mut ids = Vec::with_capacity(deliveries.len());
        let mut added = false;
        for delivery in deliveries {
            delivery.validate()?;
            if scheduled_contract.is_some() && delivery.kind != DeliveryKind::Local {
                return Err(Error::Invalid(
                    "scheduled bookings require local deliveries",
                ));
            }
            // The tenant quota lock above serializes concurrent initial custody.
            // Compare canonical custody only after that lock, so a concurrent
            // nonce/key retry cannot race the first insert with another receipt time.
            let lookup = if received {
                "SELECT id,fingerprint,COALESCE(admitted_envelope,envelope) AS envelope,expires_at,partition_key,max_attempts,grouping_domain,grouping_slot,grouping_group,scheduled_contract FROM raddle_jobs WHERE source=$1 AND tenant=$2 AND destination=$3 AND kind=$4 AND message_id=$5"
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
                if existing
                    .try_get::<Option<String>, _>("scheduled_contract")?
                    .is_some()
                    || existing.try_get::<Vec<u8>, _>("envelope")? != bytes
                    || expiry.map(|time| time.timestamp_micros())
                        != delivery.expires_at.map(|time| time.timestamp_micros())
                    || existing.try_get::<Option<String>, _>("partition_key")?
                        != delivery.partition_key
                    || existing.try_get::<i32, _>("max_attempts")? != delivery.max_attempts as i32
                    || existing.try_get::<Option<&str>, _>("grouping_domain")? != domain
                    || existing.try_get::<Option<i16>, _>("grouping_slot")? != slot
                    || existing.try_get::<Option<&[u8]>, _>("grouping_group")? != group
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
            if scheduled_contract.is_some() {
                digest.update(b"\0raddle-scheduled-delivery-v1");
                if let Some(group) = schedule_group {
                    digest.update(b"\0schedule-group\0");
                    digest.update(group.as_bytes());
                }
            }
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
            if let Some(now) = booking_clock {
                let due = delivery.available_at.timestamp_micros();
                if due <= now.timestamp_micros()
                    || delivery
                        .expires_at
                        .is_some_and(|expiry| expiry.timestamp_micros() <= due)
                {
                    return Err(Error::Invalid("booking must be future and precede expiry"));
                }
            }
            if grouped.is_none() && delivery.kind == DeliveryKind::Local {
                grouping::require_legacy_endpoint(&mut self.transaction, &delivery.destination)
                    .await?;
            }
            let id = Uuid::new_v4();
            let inserted: Option<Uuid> = sqlx::query_scalar(
                "INSERT INTO raddle_jobs (id,source,tenant,destination,kind,message_id,envelope,fingerprint,partition_key,available_at,expires_at,max_attempts,grouping_domain,grouping_slots,grouping_slot,grouping_group,kafka_topic,kafka_partition,kafka_offset,scheduled_contract)
                 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)
                 ON CONFLICT (source,tenant,destination,kind,message_id) DO NOTHING RETURNING id",
            )
            .bind(id)
            .bind(source)
            .bind(tenant)
            .bind(&delivery.destination)
            .bind(delivery.kind.as_str())
            .bind(envelope.id())
            .bind(&bytes)
            .bind(&fingerprint)
            .bind(&delivery.partition_key)
            .bind(delivery.available_at)
            .bind(delivery.expires_at)
            .bind(delivery.max_attempts as i32)
            .bind(domain)
            .bind(count)
            .bind(slot)
            .bind(group)
            .bind(coordinates.map(KafkaRecordCoordinates::topic))
            .bind(coordinates.map(KafkaRecordCoordinates::partition))
            .bind(coordinates.map(KafkaRecordCoordinates::offset))
            .bind(scheduled_contract)
            .fetch_optional(&mut *self.transaction)
            .await?;
            if let Some(id) = inserted {
                if let Some(group) = stored_group {
                    sqlx::query("UPDATE raddle_jobs SET scheduled_group=$2 WHERE id=$1")
                        .bind(id)
                        .bind(group)
                        .execute(&mut *self.transaction)
                        .await?;
                }
                if let Some(original) = unknown_json {
                    sqlx::query("UPDATE raddle_jobs SET unknown_json=$2 WHERE id=$1")
                        .bind(id)
                        .bind(original)
                        .execute(&mut *self.transaction)
                        .await?;
                }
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
        if let Some(grouped) = grouped {
            sqlx::query(
                "INSERT INTO raddle_grouping_receipts (source,tenant,root_id,destination,path,original,job_id,route_plan) \
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            )
            .bind(source)
            .bind(tenant)
            .bind(grouped.root.id())
            .bind(&grouped.prepared.delivery.destination)
            .bind(sqlx::types::Json(grouped.path))
            .bind(grouped.root.to_vec()?)
            .bind(ids.first().copied().ok_or(Error::Invalid("grouped custody missing"))?)
            .bind(grouped.route_plan.map(|plan| plan.as_slice()))
            .execute(self.connection())
            .await?;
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
            if self.guard_commit
                && let Some(pool) = &self.grouped_pool
            {
                // Persist uncertainty outside the work transaction before COMMIT.
                // A pending guard with a live job means no automated replay. On
                // success the inbox completion and clearing the guard are atomic.
                let mut guard =
                    grouping::commit_guard_connection(pool, &mut self.transaction).await?;
                sqlx::query(
                    "INSERT INTO raddle_policy_attempts(job_id,uncertain) VALUES ($1,true) \
                     ON CONFLICT (job_id) DO UPDATE SET uncertain=true",
                )
                .bind(claim.id)
                .execute(&mut guard)
                .await?;
                sqlx::query("UPDATE raddle_policy_attempts SET uncertain=false WHERE job_id=$1")
                    .bind(claim.id)
                    .execute(&mut *self.transaction)
                    .await?;
            }
            let result = sqlx::query("UPDATE raddle_jobs SET status='completed',completed_at=$4,owner=NULL,lease_until=NULL,last_error=NULL WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active'")
                .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(now).execute(&mut *self.transaction).await?;
            if result.rows_affected() != 1 {
                self.transaction.rollback().await?;
                return Err(Error::StaleClaim);
            }
        }
        self.transaction.commit().await?;
        #[cfg(feature = "store-metrics")]
        if let Some(metrics) = self.metrics
            && self.claim.is_some()
        {
            metrics.record_settlement("completed");
        }
        Ok(())
    }

    /// Explicitly rolls back all application and messaging effects.
    pub async fn rollback(self) -> Result<(), Error> {
        Ok(self.transaction.rollback().await?)
    }
}
use std::borrow::Cow;
use std::sync::Arc;

#[cfg(test)]
#[test]
fn exclusive_binding_requires_resolved_plaintext_and_the_named_predecessor() -> Result<(), Error> {
    use raddle::grouping::{Dispatch, DispatchOptions, GroupId};
    use raddle::wire::WireMessage;

    #[derive(serde::Serialize, serde::Deserialize)]
    struct Work {
        format: String,
    }
    impl WireMessage for Work {
        const NAME: &'static str = "exclusive.validation";
        const VERSION: u32 = 1;
    }
    let mut delivery = Delivery::new(DeliveryKind::ExclusiveInbox, "global-orders1", Utc::now());
    let agent = exclusive_inbox_agent(&delivery.destination)?;
    let raw = Envelope::encode(&Work {
        format: "plain".into(),
    })?;
    let resolved = Dispatch::resolved(Some(GroupId::new("")), Some("key".into()));
    let valid = raw.clone().with_dispatch(resolved.clone())?;
    assert!(validate_exclusive(&valid, &delivery, &agent).is_err());
    delivery.partition_key = Some(delivery.destination.clone());
    validate_exclusive(&valid, &delivery, &agent)?;
    for denied in [
        raw.clone(),
        raw.clone()
            .with_dispatch(Dispatch::explicit(DispatchOptions {
                group: Some(GroupId::new("explicit")),
                partition_key: None,
            }))?,
        raw.with_dispatch(Dispatch::resolved(None, None))?,
        Envelope::encode(&Work {
            format: "raddle-aes-v1".into(),
        })?
        .with_dispatch(resolved)?,
    ] {
        assert!(validate_exclusive(&denied, &delivery, &agent).is_err());
    }
    assert!(matches!(
        validate_exclusive(&valid, &delivery, "listener.pg-inbox.global-orders2"),
        Err(Error::Cluster(ClusterError::StaleLease))
    ));
    delivery.partition_key = Some("key".into());
    assert!(validate_exclusive(&valid, &delivery, &agent).is_err());
    delivery.partition_key = Some(delivery.destination.clone());
    delivery.kind = DeliveryKind::Local;
    assert!(validate_exclusive(&valid, &delivery, &agent).is_err());
    Ok(())
}
