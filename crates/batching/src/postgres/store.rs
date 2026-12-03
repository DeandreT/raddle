use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_postgres::Store;
use raddle_postgres::grouping::{Grouping, Mode, Reservation};
use sqlx::{PgConnection, PgPool, Row, postgres::PgRow};
use uuid::Uuid;

use super::{BatchClaim, Error};
use crate::{BatchKey, ExecutionQueue, Options};

/// Application-provided SQLx pool; migration is owned by `raddle_postgres::Store`.
#[derive(Clone)]
pub struct BatchStore {
    pub(super) pool: PgPool,
}

#[derive(Clone, Copy)]
struct Lane<'a> {
    tenant: &'a str,
    destination: &'a str,
    partition_key: Option<&'a str>,
    grouping: Option<&'a Grouping>,
    group: Option<&'a [u8]>,
    slot: Option<i16>,
}

impl BatchStore {
    /// Uses the same pool and migrations as the canonical PostgreSQL store.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Actually aggregates originals when size or time is reached. Does not claim
    /// an arbitrary database page as a batch. `partition_key` is the trusted group.
    ///
    /// Invoke for each authenticated tenant/group/consumer lane. A group has at
    /// most one unfinished batch. The first original's custody availability time
    /// anchors the timer, so restart does not reset accumulation. No synthetic
    /// payload is created. The key callback runs on canonical envelopes before
    /// membership is committed and must be deterministic across restarts.
    /// `InvalidMember`, malformed envelopes and invalid coalescing keys quarantine
    /// only the affected original; other errors are shared prerequisites. Failed
    /// preparation quarantine is postponed by the wait interval, never acknowledged.
    ///
    /// Pending admission is bounded by the canonical tenant quota (configure it
    /// with `Store::set_capacity`); `Options::capacity` is volatile-only. Dedicated queue use is
    /// an explicit opt-out from mixed unbatched sequencing.
    pub async fn assemble<F>(
        &self,
        queue: &ExecutionQueue,
        key: &BatchKey,
        options: Options,
        now: DateTime<Utc>,
        coalesce: F,
    ) -> Result<Option<Uuid>, Error>
    where
        F: Fn(&Envelope) -> Result<Option<String>, Error>,
    {
        let ExecutionQueue::Independent(destination) = queue;
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("destination"))?;
        self.assemble_lane(
            Lane {
                tenant: key.tenant(),
                destination,
                partition_key: key.group(),
                grouping: None,
                group: None,
                slot: None,
            },
            options,
            now,
            &coalesce,
            None,
        )
        .await
    }

    /// Finds due tenant/group lanes for an enrolled grouped subscription, then
    /// fixes original membership without claiming an execution slot or attempt.
    /// The canonical group bytes distinguish absent and empty; slot collisions
    /// serialize execution but never combine those groups' originals. The
    /// database clock is authoritative for grouped availability and expiry.
    pub async fn assemble_grouped<F>(
        &self,
        destination: &str,
        grouping: &Grouping,
        options: Options,
        _now: DateTime<Utc>,
        coalesce: F,
    ) -> Result<Option<Uuid>, Error>
    where
        F: Fn(&Envelope) -> Result<Option<String>, Error>,
    {
        if grouping.mode() != Mode::Batch {
            return Err(Error::Invalid("grouped batch mode is required"));
        }
        let store = Store::new(self.pool.clone());
        if !store.validate_grouping(destination, grouping).await? {
            return Ok(None);
        }
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&self.pool)
            .await?;
        let wait = options.wait().as_millis() as i64;
        let lanes = sqlx::query(
            "SELECT j.tenant,j.grouping_group,j.grouping_slot
               FROM raddle_jobs j
              WHERE j.destination=$1 AND j.grouping_domain=$2 AND j.status='ready'
                AND (j.available_at<=$3 OR j.expires_at<=$3 OR j.attempts>=j.max_attempts)
                AND NOT EXISTS (SELECT 1 FROM raddle_batches b WHERE b.destination=j.destination
                    AND b.tenant=j.tenant AND b.grouping_domain=j.grouping_domain
                    AND b.grouping_group IS NOT DISTINCT FROM j.grouping_group
                    AND b.grouping_slot IS NOT DISTINCT FROM j.grouping_slot AND b.status<>'completed')
              GROUP BY j.tenant,j.grouping_group,j.grouping_slot
              HAVING count(*) >= $4 OR min(j.available_at) + $5 * interval '1 millisecond' <= $3
                OR bool_or(j.expires_at<=$3 OR j.attempts>=j.max_attempts)
              ORDER BY min(j.sequence) LIMIT 16",
        )
        .bind(destination).bind(grouping.domain()).bind(now)
        .bind(options.size() as i64).bind(wait)
        .fetch_all(&self.pool).await?;
        for row in lanes {
            let lane = Lane {
                tenant: row.try_get("tenant")?,
                destination,
                partition_key: None,
                grouping: Some(grouping),
                group: row.try_get("grouping_group")?,
                slot: row.try_get("grouping_slot")?,
            };
            // Application code runs outside the membership writer transaction.
            // The next read compares the bounded original inventory under the
            // lane/row fences before any callback result is allowed to settle.
            let candidates = {
                let mut connection = self.pool.acquire().await?;
                let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                    .fetch_one(&mut *connection)
                    .await?;
                lane_candidates(&mut connection, lane, options, now, false).await?
            };
            let prepared = candidates
                .iter()
                .map(|row| {
                    Ok((
                        row.try_get::<Uuid, _>("id")?,
                        prepare_member(row, &coalesce),
                    ))
                })
                .collect::<Result<BTreeMap<_, _>, sqlx::Error>>()?;
            if let Some(id) = self
                .assemble_lane(lane, options, now, &coalesce, Some(prepared))
                .await?
            {
                return Ok(Some(id));
            }
        }
        Ok(None)
    }

    async fn assemble_lane<F>(
        &self,
        lane: Lane<'_>,
        options: Options,
        now: DateTime<Utc>,
        coalesce: &F,
        mut prepared_outside: Option<BTreeMap<Uuid, Result<Option<String>, Error>>>,
    ) -> Result<Option<Uuid>, Error>
    where
        F: Fn(&Envelope) -> Result<Option<String>, Error>,
    {
        let Lane {
            tenant,
            destination,
            partition_key,
            grouping,
            group,
            slot,
        } = lane;
        let domain = grouping.map(Grouping::domain);
        let slots = grouping.map(Grouping::slot_count);
        let mut tx = self.pool.begin().await?;
        // A transaction-scoped lane mutex handles concurrent first use. Hash
        // collisions only serialize unrelated lanes, never combine their data.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(json_build_array($1::text,$2::text,$3::text,$4::text,$5::bytea,$6::smallint)::text,0))")
            .bind(tenant).bind(destination).bind(partition_key).bind(domain).bind(group).bind(slot).execute(&mut *tx).await?;
        let live: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM raddle_batches WHERE tenant=$1 AND destination=$2 AND group_key IS NOT DISTINCT FROM $3 AND grouping_domain IS NOT DISTINCT FROM $4 AND grouping_group IS NOT DISTINCT FROM $5 AND grouping_slot IS NOT DISTINCT FROM $6 AND status <> 'completed')")
            .bind(tenant).bind(destination).bind(partition_key).bind(domain).bind(group).bind(slot).fetch_one(&mut *tx).await?;
        if live {
            return Ok(None);
        }
        let now = if grouping.is_some() {
            sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut *tx)
                .await?
        } else {
            now
        };
        // Canonical audited replay changes a dead original back to ready. Detach
        // only after its old batch is terminal, preserving failed-only replay.
        sqlx::query("DELETE FROM raddle_batch_members m USING raddle_jobs j,raddle_batches b WHERE m.job_id=j.id AND m.batch_id=b.id AND b.status='completed' AND j.status='ready' AND j.tenant=$1 AND j.destination=$2 AND j.grouping_domain IS NOT DISTINCT FROM $3")
            .bind(tenant).bind(destination).bind(domain).execute(&mut *tx).await?;
        let retry_at = super::until(now, options.wait())?;
        let expired = sqlx::query("SELECT j.id,CASE WHEN j.expires_at <= $4 THEN 'expired' ELSE 'attempts-exhausted' END AS code FROM raddle_jobs j WHERE j.tenant=$1 AND j.destination=$2 AND j.kind='local' AND ($5::text IS NOT NULL OR j.partition_key IS NOT DISTINCT FROM $3) AND j.grouping_domain IS NOT DISTINCT FROM $5 AND j.grouping_group IS NOT DISTINCT FROM $6 AND j.grouping_slot IS NOT DISTINCT FROM $7 AND j.status='ready' AND (j.expires_at <= $4 OR j.attempts >= j.max_attempts) AND NOT EXISTS(SELECT 1 FROM raddle_batch_members m WHERE m.job_id=j.id) ORDER BY j.sequence LIMIT 256 FOR UPDATE OF j SKIP LOCKED")
            .bind(tenant).bind(destination).bind(partition_key).bind(now).bind(domain).bind(group).bind(slot).fetch_all(&mut *tx).await?;
        for row in expired {
            quarantine_preparation(&mut tx, row.try_get("id")?, row.try_get("code")?, retry_at)
                .await?;
        }
        let rows = lane_candidates(&mut tx, lane, options, now, true).await?;
        if let Some(prepared) = &prepared_outside {
            let same_members = rows.len() == prepared.len()
                && rows.iter().all(|row| {
                    row.try_get::<Uuid, _>("id")
                        .is_ok_and(|id| prepared.contains_key(&id))
                });
            if !same_members {
                return Ok(None);
            }
        }
        let Some(first) = rows.first() else {
            tx.commit().await.map_err(Error::CustodyUncertain)?;
            return Ok(None);
        };
        let first_at = first.try_get("available_at")?;
        if rows.len() < options.size() && super::until(first_at, options.wait())? > now {
            tx.commit().await.map_err(Error::CustodyUncertain)?;
            return Ok(None);
        }
        let mut prepared = Vec::new();
        for row in rows {
            let job: Uuid = row.try_get("id")?;
            let preparation = if let Some(prepared) = &mut prepared_outside {
                prepared.remove(&job).ok_or(Error::Stale)?
            } else {
                prepare_member(&row, coalesce)
            };
            let coalesce_key = match preparation {
                Ok(key)
                    if key.as_ref().is_none_or(|key| {
                        !key.is_empty() && key.len() <= 128 && !key.contains('\0')
                    }) =>
                {
                    key
                }
                Ok(_) => {
                    quarantine_preparation(&mut tx, job, "batch-invalid-key", retry_at).await?;
                    continue;
                }
                Err(Error::InvalidMember(_)) => {
                    quarantine_preparation(&mut tx, job, "batch-invalid-member", retry_at).await?;
                    continue;
                }
                Err(Error::Wire(_)) => {
                    quarantine_preparation(&mut tx, job, "batch-invalid-envelope", retry_at)
                        .await?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            prepared.push((
                job,
                coalesce_key,
                row.try_get::<Option<DateTime<Utc>>, _>("expires_at")?,
            ));
        }
        if prepared.is_empty() {
            tx.commit().await.map_err(Error::CustodyUncertain)?;
            return Ok(None);
        }
        let expiry = prepared
            .iter()
            .map(|(_, _, expiry)| *expiry)
            .collect::<Option<Vec<_>>>()
            .and_then(|times| times.into_iter().max());
        let id = Uuid::new_v4();
        sqlx::query("INSERT INTO raddle_batches(id,tenant,destination,group_key,created_at,expires_at,status,available_at,grouping_domain,grouping_slots,grouping_slot,grouping_group) VALUES($1,$2,$3,$4,$5,$6,'ready',$5,$7,$8,$9,$10)")
            .bind(id).bind(tenant).bind(destination).bind(partition_key).bind(now).bind(expiry).bind(domain).bind(slots).bind(slot).bind(group).execute(&mut *tx).await?;
        for (ordinal, (job, coalesce_key, _)) in prepared.into_iter().enumerate() {
            sqlx::query("INSERT INTO raddle_batch_members(job_id,batch_id,ordinal,coalesce_key) VALUES($1,$2,$3,$4)")
                .bind(job).bind(id).bind(ordinal as i32).bind(coalesce_key).execute(&mut *tx).await?;
            // Existing generic job claimers cannot steal assembled members, even
            // after process death. The batch row below is their only lease root.
            sqlx::query("UPDATE raddle_jobs SET status='active',owner=$2,lease_until='infinity',generation=generation+CASE WHEN $3 THEN 0 ELSE 1 END WHERE id=$1")
                .bind(job).bind(id).bind(grouping.is_some()).execute(&mut *tx).await?;
        }
        tx.commit().await.map_err(Error::CustodyUncertain)?;
        Ok(Some(id))
    }

    /// Claims one assembled batch, fencing takeover and counting attempts for
    /// still-pending originals only. Terminal originals never execute again.
    pub async fn claim(
        &self,
        queue: &ExecutionQueue,
        now: DateTime<Utc>,
        lease: Duration,
    ) -> Result<Option<BatchClaim>, Error> {
        let ExecutionQueue::Independent(destination) = queue;
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("destination"))?;
        self.claim_inner(destination, None, None, None, now, lease)
            .await
    }

    /// Acquires one available shared execution slot before counting any
    /// original attempts. Other slots still progress when one is busy. The
    /// database clock is authoritative, independent of the caller's sample.
    pub async fn claim_grouped(
        &self,
        destination: &str,
        grouping: &Grouping,
        now: DateTime<Utc>,
        lease: Duration,
    ) -> Result<Option<BatchClaim>, Error> {
        if grouping.mode() != Mode::Batch {
            return Err(Error::Invalid("grouped batch mode is required"));
        }
        let store = Store::new(self.pool.clone());
        if !store.validate_grouping(destination, grouping).await? {
            return Ok(None);
        }
        let rows: Vec<(Uuid, Option<i16>)> = sqlx::query_as(
            "SELECT id,grouping_slot FROM (
                SELECT DISTINCT ON (grouping_slot) id,grouping_slot,available_at,created_at
                 FROM raddle_batches b WHERE destination=$1 AND grouping_domain=$2
                  AND available_at<=statement_timestamp()
                  AND (status='ready' OR (status='active' AND lease_until<=statement_timestamp()))
                  AND NOT EXISTS (SELECT 1 FROM raddle_batch_commit_guards g WHERE g.batch_id=b.id)
                 ORDER BY grouping_slot,available_at,created_at,id
             ) candidates ORDER BY available_at,created_at,id",
        )
        .bind(destination)
        .bind(grouping.domain())
        .fetch_all(&self.pool)
        .await?;
        for (id, slot) in rows {
            let reservation = if let Some(slot) = slot {
                let Some(reservation) = store.try_grouping_slot(grouping, slot).await? else {
                    continue;
                };
                Some(Arc::new(reservation))
            } else {
                None
            };
            if let Some(claim) = self
                .claim_inner(
                    destination,
                    Some(grouping.domain()),
                    Some(id),
                    reservation,
                    now,
                    lease,
                )
                .await?
            {
                return Ok(Some(claim));
            }
        }
        Ok(None)
    }

    async fn claim_inner(
        &self,
        destination: &str,
        domain: Option<&str>,
        candidate: Option<Uuid>,
        reservation: Option<Arc<Reservation>>,
        now: DateTime<Utc>,
        lease: Duration,
    ) -> Result<Option<BatchClaim>, Error> {
        let clock = super::EffectiveClock::new(now);
        if !(Duration::from_millis(1)..=Duration::from_secs(7200)).contains(&lease) {
            return Err(Error::Invalid("lease"));
        }
        let mut tx = self.pool.begin().await?;
        if let Some(slot) = &reservation {
            match slot.fence_transaction(&mut tx).await {
                Ok(()) => {}
                Err(raddle_postgres::Error::StaleClaim) => return Ok(None),
                Err(error) => return Err(error.into()),
            }
        }
        let grouped = domain.is_some();
        let now = clock.authority(&mut tx, grouped).await?;
        let row = sqlx::query("SELECT id,tenant,generation,attempts,expires_at FROM raddle_batches b WHERE destination=$1 AND available_at <= $2 AND (status='ready' OR (status='active' AND lease_until <= $2)) AND grouping_domain IS NOT DISTINCT FROM $3 AND ($4::uuid IS NULL OR id=$4) AND NOT EXISTS (SELECT 1 FROM raddle_batch_commit_guards g WHERE g.batch_id=b.id) ORDER BY available_at,created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED")
            .bind(destination).bind(now).bind(domain).bind(candidate).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let id: Uuid = row.try_get("id")?;
        let uncertain: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM raddle_batch_commit_guards WHERE batch_id=$1)",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        if uncertain {
            return Ok(None);
        }
        let expiry: Option<DateTime<Utc>> = row.try_get("expires_at")?;
        // Lock originals before counting attempts or expiry. The active job lease
        // is internal infinity; only this batch generation grants execution rights.
        let members =
            super::custody::lock_members(&mut tx, id, super::custody::MemberRead::Metadata).await?;
        let now = clock.authority(&mut tx, grouped).await?;
        super::custody::quarantine(
            &mut tx,
            id,
            &members,
            now,
            expiry.is_some_and(|expiry| expiry <= now),
        )
        .await?;
        let counts = super::custody::counts(&mut tx, id).await?;
        if counts.executable == 0 {
            super::custody::release(&mut tx, id, &counts, now).await?;
            tx.commit().await.map_err(Error::CustodyUncertain)?;
            return Ok(None);
        }
        let lease_start = if grouped {
            clock.authority(&mut tx, true).await?
        } else {
            now
        };
        let until = super::until(lease_start, lease)?;
        let owner = Uuid::new_v4();
        let generation: i64 = row.try_get("generation")?;
        let generation = generation
            .checked_add(1)
            .ok_or(Error::Invalid("generation overflow"))?;
        let attempts: i32 = row.try_get("attempts")?;
        let attempts = attempts
            .checked_add(1)
            .ok_or(Error::Invalid("attempt overflow"))?;
        // Exhaustion can remove the last unprobed unit after a crashed sweep.
        // Resume the already-probed remainder as an ordinary reduced retry.
        sqlx::query("UPDATE raddle_batches SET status='active',owner=$2,generation=$3,lease_until=$4,attempts=$5,probing=probing AND $6 WHERE id=$1")
            .bind(id).bind(owner).bind(generation).bind(until).bind(attempts).bind(counts.unprobed > 0).execute(&mut *tx).await?;
        sqlx::query("UPDATE raddle_jobs j SET attempts=attempts+1,generation=generation+CASE WHEN $4 THEN 1 ELSE 0 END FROM raddle_batch_members m WHERE m.job_id=j.id AND m.batch_id=$1 AND j.status='active' AND j.owner=$1 AND j.last_error IS DISTINCT FROM $2 AND j.last_error IS DISTINCT FROM $3")
            .bind(id).bind(super::custody::EXHAUSTION_PENDING).bind(super::custody::EXPIRY_PENDING).bind(domain.is_some()).execute(&mut *tx).await?;
        tx.commit().await.map_err(Error::CustodyUncertain)?;
        Ok(Some(BatchClaim {
            id,
            owner,
            generation,
            tenant: row.try_get("tenant")?,
            attempts: attempts as u32,
            grouped,
            _reservation: reservation,
        }))
    }

    /// Releases a retained grouped commit for retry after the operator verifies
    /// the original effects rolled back or are protected by stable idempotency.
    /// No original state or attempts are reset. Successfully committed siblings
    /// are never reintroduced by this audited operation.
    pub async fn reconcile_grouped_commit(
        &self,
        tenant: &str,
        id: Uuid,
        actor: &str,
        reason: &str,
    ) -> Result<bool, Error> {
        if actor.is_empty() || actor.len() > 128 || reason.is_empty() || reason.len() > 1024 {
            return Err(Error::Invalid("invalid batch commit recovery audit"));
        }
        let mut tx = self.pool.begin().await?;
        let generation: Option<i64> = sqlx::query_scalar(
            "SELECT generation FROM raddle_batches WHERE tenant=$1 AND id=$2 \
             AND grouping_domain IS NOT NULL AND status='active' \
             AND lease_until<=statement_timestamp() FOR UPDATE SKIP LOCKED",
        )
        .bind(tenant)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(generation) = generation else {
            return Ok(false);
        };
        let removed = sqlx::query(
            "DELETE FROM raddle_batch_commit_guards WHERE batch_id=$1 AND generation=$2",
        )
        .bind(id)
        .bind(generation)
        .execute(&mut *tx)
        .await?;
        if removed.rows_affected() != 1 {
            return Ok(false);
        }
        sqlx::query("INSERT INTO raddle_batch_commit_recovery(batch_id,generation,actor,reason,recovered_at) VALUES($1,$2,$3,$4,clock_timestamp())")
            .bind(id).bind(generation).bind(actor).bind(reason).execute(&mut *tx).await?;
        tx.commit().await.map_err(Error::CustodyUncertain)?;
        Ok(true)
    }

    /// Tenant/destination pending originals, including accumulation, execution and retries.
    /// This is database custody, never an acknowledgement inferred from handler return.
    pub async fn pending(&self, tenant: &str, queue: &ExecutionQueue) -> Result<i64, Error> {
        let ExecutionQueue::Independent(destination) = queue;
        Ok(sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND destination=$2 AND kind='local' AND status IN ('ready','active')")
            .bind(tenant).bind(destination).fetch_one(&self.pool).await?)
    }

    /// Enters one durable size-one sweep after a matching opaque failure. The
    /// caller matches its concrete domain error; no string/type erasure policy.
    /// Returns false if already used or below the bounded configured threshold.
    /// Each call records one matching failure; call once per rolled-back typed
    /// handler failure, not once per abandoned claim. `run_once` owns this step.
    pub async fn isolate_once(
        &self,
        claim: &BatchClaim,
        after: u32,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let clock = super::EffectiveClock::new(now);
        if !(1..=1000).contains(&after) {
            return Err(Error::Invalid("probe threshold"));
        }
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT isolation_used,matching_failures,lease_until FROM raddle_batches WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' FOR UPDATE")
            .bind(claim.id).bind(claim.owner).bind(claim.generation).fetch_optional(&mut *tx).await?.ok_or(Error::Stale)?;
        if row.try_get::<DateTime<Utc>, _>("lease_until")?
            <= clock.authority(&mut tx, claim.grouped).await?
        {
            return Err(Error::Stale);
        }
        if row.try_get::<bool, _>("isolation_used")? {
            return Ok(false);
        }
        let failures = row
            .try_get::<i32, _>("matching_failures")?
            .checked_add(1)
            .ok_or(Error::Invalid("failure count overflow"))?;
        sqlx::query("UPDATE raddle_batches SET matching_failures=$2 WHERE id=$1")
            .bind(claim.id)
            .bind(failures)
            .execute(&mut *tx)
            .await?;
        if failures < after as i32 {
            tx.commit().await.map_err(Error::CustodyUncertain)?;
            return Ok(false);
        }
        sqlx::query("UPDATE raddle_batches SET isolation_used=true,probing=true WHERE id=$1")
            .bind(claim.id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await.map_err(Error::CustodyUncertain)?;
        Ok(true)
    }
}

async fn lane_candidates(
    connection: &mut PgConnection,
    lane: Lane<'_>,
    options: Options,
    now: DateTime<Utc>,
    lock: bool,
) -> Result<Vec<PgRow>, Error> {
    const CANDIDATES: &str = "SELECT j.id,j.envelope,j.available_at,j.expires_at FROM raddle_jobs j
        WHERE j.tenant=$1 AND j.destination=$2 AND j.kind='local'
          AND ($6::text IS NOT NULL OR j.partition_key IS NOT DISTINCT FROM $3)
          AND j.grouping_domain IS NOT DISTINCT FROM $6 AND j.grouping_group IS NOT DISTINCT FROM $7
          AND j.grouping_slot IS NOT DISTINCT FROM $8 AND j.status='ready' AND j.available_at <= $4
          AND (j.expires_at IS NULL OR j.expires_at > $4) AND j.attempts < j.max_attempts
          AND NOT EXISTS (SELECT 1 FROM raddle_batch_members m JOIN raddle_batches b ON b.id=m.batch_id
                          WHERE m.job_id=j.id AND b.status<>'completed')
        ORDER BY j.sequence LIMIT $5";
    let statement = if lock {
        format!("{CANDIDATES} FOR UPDATE OF j SKIP LOCKED")
    } else {
        CANDIDATES.to_owned()
    };
    Ok(sqlx::query(&statement)
        .bind(lane.tenant)
        .bind(lane.destination)
        .bind(lane.partition_key)
        .bind(now)
        .bind(options.size() as i64)
        .bind(lane.grouping.map(Grouping::domain))
        .bind(lane.group)
        .bind(lane.slot)
        .fetch_all(connection)
        .await?)
}

fn prepare_member<F>(row: &PgRow, coalesce: &F) -> Result<Option<String>, Error>
where
    F: Fn(&Envelope) -> Result<Option<String>, Error>,
{
    let envelope = Envelope::from_slice(row.try_get::<&[u8], _>("envelope")?, Default::default())?;
    coalesce(&envelope)
}

async fn quarantine_preparation(
    connection: &mut PgConnection,
    job: Uuid,
    code: &str,
    retry_at: DateTime<Utc>,
) -> Result<(), Error> {
    sqlx::query("SAVEPOINT batch_preparation")
        .execute(&mut *connection)
        .await?;
    let result = sqlx::query("UPDATE raddle_jobs SET status='dead',last_error=$2,owner=NULL,lease_until=NULL WHERE id=$1 AND status='ready'")
        .bind(job).bind(code).execute(&mut *connection).await;
    if !result.is_ok_and(|result| result.rows_affected() == 1) {
        sqlx::query("ROLLBACK TO SAVEPOINT batch_preparation")
            .execute(&mut *connection)
            .await?;
        sqlx::query("UPDATE raddle_jobs SET available_at=$2,last_error='batch-preparation-retry' WHERE id=$1 AND status='ready'")
            .bind(job).bind(retry_at).execute(&mut *connection).await?;
    }
    sqlx::query("RELEASE SAVEPOINT batch_preparation")
        .execute(&mut *connection)
        .await?;
    Ok(())
}
