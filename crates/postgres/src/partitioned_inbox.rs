//! Opt-in application inbox partitioned by incoming, scheduled and handled status.

use std::{future::Future, pin::Pin, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::Envelope;
use uuid::Uuid;

use crate::{Error, Scope, Store};

/// Uniqueness within a status partition. The mode is fixed per app schema.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i16)]
pub enum Identity {
    /// A tenant's message UUID is shared across endpoints.
    IdOnly = 0,
    /// Each endpoint gets its own identity for the same message UUID.
    IdAndDestination = 1,
}

/// One observed incoming delivery on the current business transaction.
pub struct Attempt {
    /// Original payload and message metadata.
    pub envelope: Envelope,
    /// Previous attempts retained with this row. Broker redelivery has its
    /// own count even if an older retry exists in the scheduled partition.
    pub previous_attempts: u32,
}

/// Outcome selected by an application handler.
pub enum Settlement {
    /// Commit the application effects and retain a handled identity.
    Handled,
    /// Roll back application effects and park the incoming row for retry.
    RetryAt(DateTime<Utc>),
}

/// A bounded due promotion, including superseded scheduled retries.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Promotion {
    /// Scheduled rows moved to the incoming partition.
    pub promoted: u64,
    /// Due retries discarded because incoming or retained handled custody won.
    pub superseded: u64,
}

/// Callback borrowing the transaction that will settle the delivery.
pub type Handler<'a> = Pin<Box<dyn Future<Output = Result<Settlement, Error>> + Send + 'a>>;

/// Independent app inbox using status-local uniqueness.
///
/// A redelivery can coexist with a scheduled retry. An incoming copy can
/// supersede it without inheriting its attempts. A handled copy suppresses
/// both ordinary duplicate admission and scheduled promotion, except that a
/// concurrent redelivery can miss a handled row being committed at the same
/// time. This mode is not a replacement for independent idempotency claims.
#[derive(Clone)]
pub struct Inbox {
    store: Store,
    identity: Identity,
    retain: TimeDelta,
}

impl Inbox {
    /// Explicitly provisions this mode in the app pool's default schema.
    /// The existing job store is not moved or reconfigured. Settle existing
    /// ordinary inbox rows on their original worker when switching modes.
    pub async fn open(store: Store, identity: Identity, retain: Duration) -> Result<Self, Error> {
        if !(Duration::from_millis(1)..=Duration::from_secs(365 * 24 * 3600)).contains(&retain) {
            return Err(Error::Invalid("invalid handled retention"));
        }
        let retain =
            TimeDelta::from_std(retain).map_err(|_| Error::Invalid("invalid handled retention"))?;
        let mut tx = store.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':raddle_partitioned_inbox', 0))")
            .execute(&mut *tx).await?;
        sqlx::raw_sql(include_str!("partitioned_inbox.sql"))
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO raddle_partitioned_inbox_profile VALUES (true, $1) ON CONFLICT DO NOTHING",
        )
        .bind(identity as i16)
        .execute(&mut *tx)
        .await?;
        let configured: i16 = sqlx::query_scalar(
            "SELECT identity_mode FROM raddle_partitioned_inbox_profile WHERE singleton",
        )
        .fetch_one(&mut *tx)
        .await?;
        if configured != identity as i16 {
            return Err(Error::Invalid(
                "partitioned inbox identity mode conflicts with the app schema",
            ));
        }
        tx.commit().await?;
        Ok(Self {
            store,
            identity,
            retain,
        })
    }

    /// Stores incoming custody, returning false for an existing incoming or
    /// retained handled identity. A scheduled sibling does not reject it.
    pub async fn receive(
        &self,
        tenant: &str,
        destination: &str,
        envelope: &Envelope,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let mut scope = self.begin_admission().await?;
        let stored = self
            .admit(
                &mut scope,
                tenant,
                destination,
                std::slice::from_ref(envelope),
                now,
                None,
            )
            .await?;
        scope.commit(now).await?;
        Ok(stored == 1)
    }

    /// Stores an explicitly scheduled original delivery. The current time is
    /// used only to check retained handled custody, never to make it due early.
    pub async fn schedule(
        &self,
        tenant: &str,
        destination: &str,
        envelope: &Envelope,
        due: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let mut scope = self.begin_admission().await?;
        let stored = self
            .admit(
                &mut scope,
                tenant,
                destination,
                std::slice::from_ref(envelope),
                now,
                Some(due),
            )
            .await?;
        scope.commit(now).await?;
        Ok(stored == 1)
    }

    pub(crate) async fn begin_admission(&self) -> Result<Scope<'static>, Error> {
        let mut scope = self.store.begin().await?;
        // The content check needs a fresh snapshot after waiting for another admission.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(scope.connection())
            .await?;
        Ok(scope)
    }

    pub(crate) async fn admit(
        &self,
        scope: &mut Scope<'_>,
        tenant: &str,
        destination: &str,
        envelopes: &[Envelope],
        now: DateTime<Utc>,
        due: Option<DateTime<Utc>>,
    ) -> Result<u64, Error> {
        validate_tenant(tenant)?;
        validate_destination(destination)?;
        let identity = self.identity_destination(destination);
        // Status-local keys cannot arbitrate simultaneous incoming and scheduled
        // inserts. Lock admissions in a stable order, then retain transport order.
        // Handlers do not take these locks: the documented transition race remains.
        let ids: Vec<_> = envelopes.iter().map(Envelope::id).collect();
        sqlx::query(
            "SELECT pg_advisory_xact_lock(k) FROM (
                SELECT DISTINCT hashtextextended(
                    ROW(current_schema(), 'raddle_partitioned_inbox'::text, $1::text, $2::text, id)::text, 0
                ) AS k FROM unnest($3::uuid[]) AS ids(id) ORDER BY k
             ) AS keys",
        )
        .bind(tenant)
        .bind(identity)
        .bind(&ids)
        .execute(scope.connection())
        .await?;
        let state = if due.is_some() {
            "scheduled"
        } else {
            "incoming"
        };
        let mut stored = 0;
        for envelope in envelopes {
            envelope.require_legacy_dispatch()?;
            envelope.validate(Default::default())?;
            let bytes = envelope.to_vec()?;
            let conflict: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM raddle_partitioned_inbox
                 WHERE tenant=$1 AND identity_destination=$2 AND message_id=$3
                   AND (state <> 'handled' OR handled_until > $4) AND envelope <> $5)",
            )
            .bind(tenant)
            .bind(identity)
            .bind(envelope.id())
            .bind(now)
            .bind(&bytes)
            .fetch_one(scope.connection())
            .await?;
            if conflict {
                return Err(Error::IdentityConflict);
            }
            let inserted = sqlx::query(
                "INSERT INTO raddle_partitioned_inbox
                    (tenant,identity_destination,destination,message_id,state,available_at,envelope)
                 SELECT $1,$2,$3,$4,$5,$6,$7
                 WHERE NOT EXISTS (
                     SELECT 1 FROM raddle_partitioned_inbox
                     WHERE tenant=$1 AND identity_destination=$2 AND message_id=$4
                           AND state='handled' AND handled_until>$8)
                 ON CONFLICT DO NOTHING",
            )
            .bind(tenant)
            .bind(identity)
            .bind(destination)
            .bind(envelope.id())
            .bind(state)
            .bind(due.unwrap_or(now))
            .bind(bytes)
            .bind(now)
            .execute(scope.connection())
            .await?;
            stored += inserted.rows_affected();
        }
        Ok(stored)
    }

    /// Processes due scheduled rows in timestamp and sequence order. An
    /// incoming or retained handled copy suppresses the scheduled row without
    /// blocking unrelated messages in the same poll.
    pub async fn promote(
        &self,
        tenant: &str,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Promotion, Error> {
        validate_tenant(tenant)?;
        validate_limit(limit)?;
        let mut tx = self
            .store
            .pool
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await?;
        let due: Vec<(String, Uuid)> = sqlx::query_as(
            "SELECT identity_destination, message_id FROM raddle_partitioned_inbox
             WHERE state='scheduled' AND tenant=$1 AND available_at<=$2
             ORDER BY available_at, queue_order LIMIT $3 FOR UPDATE SKIP LOCKED",
        )
        .bind(tenant)
        .bind(now)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;
        if due.is_empty() {
            tx.commit().await?;
            return Ok(Promotion::default());
        }
        // A retry can delete its incoming copy while leaving this scheduled
        // sibling unchanged. Recheck custody on a fresh snapshot after locking
        // the sibling. Never lock incoming here: handlers acquire it first.
        let (destinations, ids): (Vec<_>, Vec<_>) = due.into_iter().unzip();
        let (promoted, removed): (i64, i64) = sqlx::query_as(
            "WITH moved AS (
                DELETE FROM raddle_partitioned_inbox pending
                USING unnest($3::text[], $4::uuid[]) AS due(identity_destination, message_id)
                WHERE pending.state='scheduled' AND pending.tenant=$1
                      AND pending.identity_destination=due.identity_destination
                      AND pending.message_id=due.message_id
                RETURNING pending.*
             ), incoming AS (
                INSERT INTO raddle_partitioned_inbox
                    (tenant,identity_destination,destination,message_id,state,available_at,envelope,attempts)
                SELECT tenant,identity_destination,destination,message_id,'incoming',available_at,envelope,attempts
                FROM moved
                WHERE NOT EXISTS (
                    SELECT 1 FROM raddle_partitioned_inbox existing
                    WHERE existing.tenant=moved.tenant AND existing.identity_destination=moved.identity_destination
                          AND existing.message_id=moved.message_id
                          AND (existing.state='incoming' OR (existing.state='handled' AND existing.handled_until>$2)))
                ORDER BY available_at, queue_order
                ON CONFLICT DO NOTHING
                RETURNING message_id
             ) SELECT (SELECT count(*) FROM incoming),(SELECT count(*) FROM moved)",
        )
        .bind(tenant)
        .bind(now)
        .bind(destinations)
        .bind(ids)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Promotion {
            promoted: promoted as u64,
            superseded: (removed - promoted) as u64,
        })
    }

    /// Processes one incoming delivery for the configured tenant/endpoint.
    /// Uses the application's normal transaction and outbox scope. A callback
    /// error leaves incoming custody pending. Retry rolls back all callback
    /// writes and preserves an existing scheduled sibling if there is one.
    pub async fn handle_once<F>(
        &self,
        tenant: &str,
        destination: &str,
        now: DateTime<Utc>,
        handle: F,
    ) -> Result<Option<Uuid>, Error>
    where
        F: for<'a> FnOnce(Attempt, &'a mut Scope<'static>) -> Handler<'a> + Send,
    {
        validate_tenant(tenant)?;
        validate_destination(destination)?;
        let mut scope = self.store.begin().await?;
        let row: Option<(Uuid, Vec<u8>, i32)> = sqlx::query_as(
            "SELECT message_id,envelope,attempts FROM raddle_partitioned_inbox
             WHERE state='incoming' AND tenant=$1 AND destination=$2 AND available_at<=$3
             ORDER BY available_at, queue_order LIMIT 1 FOR UPDATE SKIP LOCKED",
        )
        .bind(tenant)
        .bind(destination)
        .bind(now)
        .fetch_optional(scope.connection())
        .await?;
        let Some((id, bytes, attempts)) = row else {
            return Ok(None);
        };
        let envelope = Envelope::from_slice(&bytes, Default::default())?;
        envelope.require_legacy_dispatch()?;
        if envelope.id() != id {
            return Err(Error::Invalid("partitioned inbox identity mismatch"));
        }
        sqlx::query("SAVEPOINT raddle_partitioned_inbox_handler")
            .execute(scope.connection())
            .await?;
        let outcome = handle(
            Attempt {
                envelope,
                previous_attempts: attempts as u32,
            },
            &mut scope,
        )
        .await;
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                scope.rollback().await?;
                return Err(error);
            }
        };
        let (state, available, attempts, retained_until) = match outcome {
            Settlement::Handled => {
                let retention = now
                    .checked_add_signed(self.retain)
                    .ok_or(Error::Invalid("handled retention overflow"))?;
                ("handled", now, attempts, Some(retention))
            }
            Settlement::RetryAt(due) => {
                // Rewind SQL effects only. Scope::commit must still reject a
                // swallowed staging failure and roll back the status change.
                sqlx::query("ROLLBACK TO SAVEPOINT raddle_partitioned_inbox_handler")
                    .execute(scope.connection())
                    .await?;
                let attempts = attempts
                    .checked_add(1)
                    .ok_or(Error::Invalid("retry attempts overflow"))?;
                ("scheduled", due, attempts, None)
            }
        };
        let identity_destination = self.identity_destination(destination);
        sqlx::query(
            "INSERT INTO raddle_partitioned_inbox AS retained
                (tenant,identity_destination,destination,message_id,state,available_at,envelope,attempts,handled_until)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
             ON CONFLICT (tenant,identity_destination,message_id,state) DO UPDATE
                 SET handled_until=excluded.handled_until, envelope=excluded.envelope,
                     destination=excluded.destination, attempts=excluded.attempts,
                     available_at=excluded.available_at
                 WHERE retained.state='handled' AND retained.handled_until<=$10"
        ).bind(tenant).bind(identity_destination).bind(destination).bind(id).bind(state)
        .bind(available).bind(bytes).bind(attempts).bind(retained_until).bind(now)
        .execute(scope.connection()).await?;
        sqlx::query(
            "DELETE FROM raddle_partitioned_inbox
             WHERE state='incoming' AND tenant=$1 AND identity_destination=$2 AND message_id=$3",
        )
        .bind(tenant)
        .bind(identity_destination)
        .bind(id)
        .execute(scope.connection())
        .await?;
        scope.commit(now).await?;
        Ok(Some(id))
    }

    /// Removes bounded expired handled protections without touching pending work.
    pub async fn prune_handled(
        &self,
        tenant: &str,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, Error> {
        validate_tenant(tenant)?;
        validate_limit(limit)?;
        let deleted = sqlx::query(
            "WITH expired AS (
                SELECT tenant,identity_destination,message_id FROM raddle_partitioned_inbox
                WHERE state='handled' AND tenant=$1 AND handled_until<=$2
                ORDER BY handled_until LIMIT $3 FOR UPDATE SKIP LOCKED)
             DELETE FROM raddle_partitioned_inbox done USING expired
             WHERE done.state='handled' AND done.tenant=expired.tenant
                   AND done.identity_destination=expired.identity_destination
                   AND done.message_id=expired.message_id",
        )
        .bind(tenant)
        .bind(now)
        .bind(i64::from(limit))
        .execute(&self.store.pool)
        .await?;
        Ok(deleted.rows_affected())
    }

    fn identity_destination<'a>(&self, destination: &'a str) -> &'a str {
        match self.identity {
            Identity::IdOnly => "",
            Identity::IdAndDestination => destination,
        }
    }
}

fn validate_tenant(tenant: &str) -> Result<(), Error> {
    if tenant.is_empty() || tenant.len() > 128 || tenant.chars().any(char::is_control) {
        return Err(Error::Invalid("invalid partitioned inbox tenant"));
    }
    Ok(())
}

fn validate_destination(destination: &str) -> Result<(), Error> {
    raddle::SubscriptionName::try_new(destination)
        .map(|_| ())
        .map_err(|_| Error::Invalid("invalid partitioned inbox destination"))
}

fn validate_limit(limit: u32) -> Result<(), Error> {
    if !(1..=256).contains(&limit) {
        return Err(Error::Invalid("invalid partitioned inbox batch"));
    }
    Ok(())
}
