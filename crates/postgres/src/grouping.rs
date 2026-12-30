//! Database-wide sequencing for explicitly enrolled local subscriptions.

use std::sync::Arc;
use std::time::Duration;

use raddle::sequencing::SlotSet;
use raddle::wire::Envelope;
use sqlx::{Connection, PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::{Claim, Delivery, DeliveryKind, Error, Store};

mod ordered;

/// Retry and execution ownership of a grouped subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Mode {
    /// Individual jobs with the legacy finite attempt budget.
    Direct,
    /// Individual jobs counted by the endpoint's typed retry policy.
    Policy,
    /// Originals are claimed only through their assembled batch.
    Batch,
}

impl Mode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Policy => "policy",
            Self::Batch => "batch",
        }
    }
}

/// A finite, named PostgreSQL execution domain and one subscription's mode.
///
/// Subscribers with the same domain share execution slots across connections
/// and host processes using the same canonical schema. Slot count is immutable
/// once the first subscription is enrolled.
#[derive(Clone)]
pub struct Grouping {
    slots: Arc<SlotSet>,
    mode: Mode,
    ordered: Option<Arc<ordered::Plan>>,
}

impl Grouping {
    /// Uses the version-one native grouping hash and validates its bounds.
    pub fn new(domain: &str, slots: usize, mode: Mode) -> Result<Self, Error> {
        Ok(Self {
            slots: SlotSet::new(domain, slots).map_err(Error::Invalid)?,
            mode,
            ordered: None,
        })
    }

    /// Stable name shared by batch and individual subscribers.
    pub fn domain(&self) -> &str {
        self.slots.domain()
    }

    /// Number of finite execution slots.
    pub fn slot_count(&self) -> i16 {
        self.slots.len() as i16
    }

    /// Custody policy for this subscription.
    pub fn mode(&self) -> Mode {
        self.mode
    }

    fn stored_mode(&self) -> &'static str {
        if self.ordered.is_some() {
            "ordered"
        } else {
            self.mode.as_str()
        }
    }

    /// Enrollment for a validated, resolved envelope. Metadata is not itself a
    /// claim or tenant credential.
    pub fn prepare<'a>(
        &'a self,
        tenant: &str,
        envelope: &'a Envelope,
        delivery: &'a Delivery,
        exempt: bool,
    ) -> Result<Prepared<'a>, Error> {
        if delivery.kind != DeliveryKind::Local {
            return Err(Error::Invalid("grouped custody must be local"));
        }
        if self.mode == Mode::Batch && delivery.partition_key.is_some() {
            return Err(Error::Invalid(
                "grouped batches do not accept a separate SQL predecessor key",
            ));
        }
        envelope.require_plaintext()?;
        let dispatch = envelope
            .dispatch()
            .filter(|dispatch| dispatch.is_resolved())
            .ok_or(Error::Invalid("grouped custody needs resolved dispatch"))?;
        let group = dispatch.group();
        if let Some(plan) = &self.ordered {
            plan.validate_input(envelope, delivery, exempt || group.is_none())?;
        }
        let sequenced = !exempt && (self.mode != Mode::Batch || group.is_some());
        Ok(Prepared {
            binding: self,
            delivery,
            tenant: tenant.to_owned(),
            envelope,
            slot: sequenced.then(|| self.slots.slot(tenant, group, envelope.id()) as i16),
            group: group.map(|group| group.as_str().as_bytes()),
        })
    }

    pub(crate) async fn enroll(
        &self,
        connection: &mut PgConnection,
        destination: &str,
    ) -> Result<(), Error> {
        if let Some(plan) = &self.ordered {
            plan.check_alias(destination)?;
        }
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid grouped destination"))?;
        if self.validate_endpoint(connection, destination).await? {
            return Ok(());
        }
        let enabling: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_xact_lock(hashtextextended( \
               json_build_array('raddle.grouping.enroll', 'raddle_grouping_endpoints'::regclass::oid, $1::text)::text, 0))",
        )
        .bind(destination)
        .fetch_one(&mut *connection)
        .await?;
        if !enabling {
            return Err(Error::Invalid(
                "concurrent durable endpoint enrollment; retry admission",
            ));
        }
        if self.validate_endpoint(connection, destination).await? {
            return Ok(());
        }
        let legacy_live: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM raddle_jobs WHERE destination=$1 AND kind='local' \
                AND grouping_domain IS NULL AND status IN ('ready','active'))",
        )
        .bind(destination)
        .fetch_one(&mut *connection)
        .await?;
        if legacy_live {
            return Err(Error::Invalid(
                "drain legacy work before enabling durable grouping",
            ));
        }
        sqlx::query("INSERT INTO raddle_grouping_domains (name,slot_count) VALUES ($1,$2) ON CONFLICT (name) DO NOTHING")
            .bind(self.domain()).bind(self.slot_count()).execute(&mut *connection).await?;
        let count: i16 =
            sqlx::query_scalar("SELECT slot_count FROM raddle_grouping_domains WHERE name=$1")
                .bind(self.domain())
                .fetch_one(&mut *connection)
                .await?;
        if count != self.slot_count() {
            return Err(Error::Invalid(
                "durable grouping slot count differs from stored binding",
            ));
        }
        sqlx::query("INSERT INTO raddle_grouping_endpoints (destination,domain,slot_count,mode,handler_plan) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (destination) DO NOTHING")
            .bind(destination).bind(self.domain()).bind(count).bind(self.stored_mode()).bind(self.ordered.as_deref().map(sqlx::types::Json))
            .execute(&mut *connection).await?;
        self.validate_endpoint(connection, destination).await?;
        Ok(())
    }

    async fn validate_endpoint(
        &self,
        connection: &mut PgConnection,
        destination: &str,
    ) -> Result<bool, Error> {
        let row: Option<(String, i16, String, bool)> = sqlx::query_as(
            "SELECT domain,slot_count,mode,handler_plan IS NOT DISTINCT FROM $2::jsonb FROM raddle_grouping_endpoints WHERE destination=$1",
        )
        .bind(destination)
        .bind(self.ordered.as_deref().map(sqlx::types::Json))
        .fetch_optional(connection)
        .await?;
        match row {
            None => Ok(false),
            Some((domain, count, mode, true))
                if domain == self.domain()
                    && count == self.slot_count()
                    && mode == self.stored_mode() =>
            {
                Ok(true)
            }
            Some(_) => Err(Error::Invalid(
                "durable grouping endpoint binding differs from storage",
            )),
        }
    }
}

/// Immutable validated admission descriptor. The original public Delivery is unchanged.
pub struct Prepared<'a> {
    pub(crate) binding: &'a Grouping,
    pub(crate) delivery: &'a Delivery,
    pub(crate) tenant: String,
    pub(crate) envelope: &'a Envelope,
    pub(crate) slot: Option<i16>,
    pub(crate) group: Option<&'a [u8]>,
}

/// Nonblocking database-wide slot ownership. Keep it through commit/rollback and
/// joined application cleanup. A dropped or dead process closes the session.
pub struct Reservation {
    // A standalone connection cannot return an advisory lock to SQLx's pool.
    _connection: PgConnection,
    fence_key: i64,
}

impl std::fmt::Debug for Reservation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Reservation")
            .finish_non_exhaustive()
    }
}

impl Reservation {
    /// Fences transactional effects even if the separate reservation session
    /// disconnects while the business transaction is alive.
    pub async fn fence_transaction(&self, connection: &mut PgConnection) -> Result<(), Error> {
        let held: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(self.fence_key)
            .fetch_one(connection)
            .await?;
        if held { Ok(()) } else { Err(Error::StaleClaim) }
    }
}

async fn connect_unpooled(pool: &PgPool) -> Result<PgConnection, Error> {
    Ok(tokio::time::timeout(
        pool.options().get_acquire_timeout(),
        PgConnection::connect_with(&pool.connect_options()),
    )
    .await
    .map_err(|_| sqlx::Error::PoolTimedOut)??)
}

/// Opens a second session in the canonical schema for a commit guard that must
/// survive rollback of the business transaction. Never waits on pool capacity.
pub async fn commit_guard_connection(
    pool: &PgPool,
    transaction: &mut PgConnection,
) -> Result<PgConnection, Error> {
    let search_path: String = sqlx::query_scalar(
        "SELECT quote_ident(nspname) FROM pg_namespace \
         JOIN pg_class ON relnamespace=pg_namespace.oid WHERE pg_class.oid='raddle_jobs'::regclass",
    )
    .fetch_one(transaction)
    .await?;
    let mut connection = connect_unpooled(pool).await?;
    sqlx::query("SELECT set_config('search_path',$1,false)")
        .bind(search_path)
        .execute(&mut connection)
        .await?;
    Ok(connection)
}

impl Store {
    /// Persists and checks an endpoint's immutable grouping enrollment at
    /// startup, independently of whether it has accepted any work.
    pub async fn enroll_grouping(
        &self,
        destination: &str,
        grouping: &Grouping,
    ) -> Result<(), Error> {
        let mut tx = self.pool.begin().await?;
        grouping.enroll(&mut tx, destination).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Checks an enrolled endpoint against persisted configuration. Returns false
    /// for a subscription that has not yet accepted grouped work.
    pub async fn validate_grouping(
        &self,
        destination: &str,
        grouping: &Grouping,
    ) -> Result<bool, Error> {
        grouping
            .validate_endpoint(&mut *self.pool.acquire().await?, destination)
            .await
    }

    /// Attempts ownership without holding an inbox row or waiting for a busy
    /// slot. Both grouped batch and individual claims use this same resource.
    /// Exempt work does not need a reservation.
    pub async fn try_grouping_slot(
        &self,
        grouping: &Grouping,
        slot: i16,
    ) -> Result<Option<Reservation>, Error> {
        if !(0..grouping.slot_count()).contains(&slot) {
            return Err(Error::Invalid("invalid durable grouping slot"));
        }
        // Use the schema the ordinary pool actually resolved, including pools
        // whose after_connect sets search_path.
        let (key, fence_key): (i64, i64) = sqlx::query_as(
            "SELECT hashtextextended(json_build_array('raddle.durable-grouping.v1', \
                'raddle_grouping_domains'::regclass::oid, $1::text, $2::smallint)::text, 0), \
                hashtextextended(json_build_array('raddle.durable-grouping.fence.v1', \
                'raddle_grouping_domains'::regclass::oid, $1::text, $2::smallint)::text, 0)",
        )
        .bind(grouping.domain())
        .bind(slot)
        .fetch_one(&self.pool)
        .await?;
        let mut connection = connect_unpooled(&self.pool).await?;
        let held: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(key)
            .fetch_one(&mut connection)
            .await?;
        Ok(held.then_some(Reservation {
            _connection: connection,
            fence_key,
        }))
    }

    /// Looks up original branch identity ahead of projections and grouping
    /// callbacks. Changed content conflicts even if current rules would group it
    /// the same way. As with other inbox tombstones, pruning ends deduplication.
    pub async fn grouped_receipt(
        &self,
        source: &str,
        tenant: &str,
        root: &Envelope,
        destination: &str,
        path: &[(String, u32)],
        route_plan: &[u8; 32],
    ) -> Result<Option<Uuid>, Error> {
        receipt(
            &mut *self.pool.acquire().await?,
            source,
            tenant,
            root,
            destination,
            path,
            Some(route_plan),
        )
        .await
    }

    /// Claims at most one delivery per available slot and a bounded page of
    /// exemptions. Holding a claim/clone also holds its slot. The database clock
    /// starts the lease only after the available slot has actually been acquired.
    pub async fn claim_grouped_for(
        &self,
        destination: &str,
        grouping: &Grouping,
        limit: u32,
        lease: Duration,
    ) -> Result<Vec<Claim>, Error> {
        self.claim_grouped_while(destination, grouping, limit, lease, || true)
            .await
    }

    /// As `claim_grouped_for`, with a fresh local admission check immediately
    /// before each candidate's claim mutation. Returning false drops the unused
    /// reservation without starting another lease or attempt.
    pub async fn claim_grouped_while(
        &self,
        destination: &str,
        grouping: &Grouping,
        limit: u32,
        lease: Duration,
        accepting: impl Fn() -> bool + Send,
    ) -> Result<Vec<Claim>, Error> {
        if grouping.mode == Mode::Batch
            || !(1..=256).contains(&limit)
            || !(Duration::from_millis(1)..=Duration::from_secs(7200)).contains(&lease)
        {
            return Err(Error::Invalid("invalid grouped claim bounds or mode"));
        }
        if !self.validate_grouping(destination, grouping).await? {
            return Ok(Vec::new());
        }
        if let Some(plan) = &grouping.ordered {
            if destination == plan.input {
                return Err(Error::Invalid("ordered input has no direct handler"));
            }
            if accepting() {
                self.expand_ordered(grouping).await?;
            }
        }
        let policy = grouping.mode == Mode::Policy;
        let rows = sqlx::query(
            "WITH eligible AS (
                 SELECT j.id, j.grouping_slot, j.sequence
                   FROM raddle_jobs j
                  WHERE j.destination=$1 AND j.grouping_domain=$2
                    AND (j.ordered_sequence IS NULL OR (j.ordered_position>0 AND NOT EXISTS (
                        SELECT FROM raddle_jobs p WHERE p.tenant=j.tenant AND p.grouping_domain=j.grouping_domain
                          AND p.grouping_slot=j.grouping_slot AND p.grouping_group=j.grouping_group
                          AND p.ordered_sequence IS NOT NULL AND p.status IN ('ready','active')
                          AND (p.ordered_sequence,p.ordered_position)<(j.ordered_sequence,j.ordered_position))))
                    AND (j.status='ready' OR (j.status='active' AND j.lease_until<=statement_timestamp()))
                    AND (j.available_at<=statement_timestamp() OR j.expires_at<=statement_timestamp()
                         OR (NOT $3 AND j.attempts>=j.max_attempts))
                    AND NOT EXISTS (SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=j.id AND p.uncertain)
                    AND (j.expires_at<=statement_timestamp() OR (NOT $3 AND j.attempts>=j.max_attempts)
                         OR NOT EXISTS (
                        SELECT 1 FROM raddle_jobs p WHERE j.partition_key IS NOT NULL
                          AND p.tenant=j.tenant AND p.kind=j.kind AND p.destination=j.destination
                          AND p.partition_key=j.partition_key AND p.sequence<j.sequence
                          AND p.status IN ('ready','active')))
             ), sequenced AS (
                 SELECT DISTINCT ON (grouping_slot) id, grouping_slot, sequence
                   FROM eligible WHERE grouping_slot IS NOT NULL ORDER BY grouping_slot, sequence
             ), exempt AS (
                 SELECT id, grouping_slot, sequence FROM eligible
                  WHERE grouping_slot IS NULL ORDER BY sequence LIMIT $4
             )
             SELECT id, grouping_slot FROM (TABLE sequenced UNION ALL TABLE exempt) work
              ORDER BY sequence",
        )
        .bind(destination)
        .bind(grouping.domain())
        .bind(policy)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        let mut claims = Vec::with_capacity(limit as usize);
        for row in rows {
            if !accepting() {
                break;
            }
            let slot: Option<i16> = row.try_get("grouping_slot")?;
            let reservation = if let Some(slot) = slot {
                let Some(reservation) = self.try_grouping_slot(grouping, slot).await? else {
                    continue;
                };
                Some(Arc::new(reservation))
            } else {
                None
            };
            if !accepting() {
                break;
            }
            if let Some(claim) = self
                .claim_grouped_job(row.try_get("id")?, destination, policy, lease, reservation)
                .await?
            {
                claims.push(claim);
                if claims.len() == limit as usize {
                    break;
                }
            }
        }
        Ok(claims)
    }

    async fn claim_grouped_job(
        &self,
        id: Uuid,
        destination: &str,
        policy: bool,
        lease: Duration,
        reservation: Option<Arc<Reservation>>,
    ) -> Result<Option<Claim>, Error> {
        let mut tx = self.pool.begin().await?;
        if let Some(reservation) = &reservation {
            match reservation.fence_transaction(&mut tx).await {
                Ok(()) => {}
                Err(Error::StaleClaim) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        if policy {
            let available: bool = sqlx::query_scalar(
                "SELECT NOT EXISTS (SELECT 1 FROM raddle_endpoint_policy_pauses \
                    WHERE destination=$1 AND paused_until>statement_timestamp())",
            )
            .bind(destination)
            .fetch_one(&mut *tx)
            .await?;
            if !available {
                return Ok(None);
            }
        }
        let row = sqlx::query(
            "WITH candidate AS (
                 SELECT j.id, j.expires_at<=statement_timestamp() AS expired,
                        NOT $2 AND j.attempts>=j.max_attempts AS exhausted
                   FROM raddle_jobs j
                  WHERE j.id=$1
                    AND (j.ordered_sequence IS NULL OR (j.ordered_position>0 AND NOT EXISTS (
                        SELECT FROM raddle_jobs p WHERE p.tenant=j.tenant AND p.grouping_domain=j.grouping_domain
                          AND p.grouping_slot=j.grouping_slot AND p.grouping_group=j.grouping_group
                          AND p.ordered_sequence IS NOT NULL AND p.status IN ('ready','active')
                          AND (p.ordered_sequence,p.ordered_position)<(j.ordered_sequence,j.ordered_position))))
                    AND (j.status='ready' OR (j.status='active' AND j.lease_until<=statement_timestamp()))
                    AND (j.available_at<=statement_timestamp() OR j.expires_at<=statement_timestamp()
                         OR (NOT $2 AND j.attempts>=j.max_attempts))
                    AND NOT EXISTS (SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=j.id AND p.uncertain)
                    AND (j.expires_at<=statement_timestamp() OR (NOT $2 AND j.attempts>=j.max_attempts)
                         OR NOT EXISTS (
                        SELECT 1 FROM raddle_jobs p WHERE j.partition_key IS NOT NULL
                          AND p.tenant=j.tenant AND p.kind=j.kind AND p.destination=j.destination
                          AND p.partition_key=j.partition_key AND p.sequence<j.sequence
                          AND p.status IN ('ready','active')))
                  FOR UPDATE OF j SKIP LOCKED
             ), state AS (
                 SELECT *, COALESCE(expired,false) OR exhausted AS terminal FROM candidate
             )
             UPDATE raddle_jobs j
                SET status=CASE WHEN s.terminal THEN 'dead' ELSE 'active' END,
                    last_error=CASE WHEN s.expired THEN 'expired' WHEN s.exhausted THEN 'attempts-exhausted' ELSE j.last_error END,
                    owner=CASE WHEN s.terminal THEN NULL ELSE $3 END,
                    lease_until=CASE WHEN s.terminal THEN NULL ELSE clock_timestamp() + $4 * interval '1 millisecond' END,
                    generation=j.generation + CASE WHEN s.terminal THEN 0 ELSE 1 END,
                    attempts=j.attempts + CASE WHEN s.terminal OR $2 THEN 0 ELSE 1 END
               FROM state s WHERE j.id=s.id
             RETURNING j.id,j.owner,j.generation,j.envelope,j.source,j.tenant,j.destination,j.attempts,j.max_attempts,
                       j.kafka_topic,j.kafka_partition,j.kafka_offset,s.terminal",
        )
        .bind(id)
        .bind(policy)
        .bind(Uuid::new_v4())
        .bind(lease.as_millis() as i64)
        .fetch_optional(&mut *tx)
        .await?;
        if row.is_some() {
            // The SKIP LOCKED statement's snapshot can predate a marker written
            // by an old owner about to release its work transaction. Check again
            // once this transaction holds the job, before committing any claim.
            let uncertain: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM raddle_policy_attempts WHERE job_id=$1 AND uncertain)",
            )
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
            if uncertain {
                return Ok(None);
            }
        }
        let claim = match row {
            Some(row) if !row.try_get::<bool, _>("terminal")? => {
                let mode = if policy { Mode::Policy } else { Mode::Direct };
                Some(Claim::from_row(&row, Some(mode), reservation)?)
            }
            _ => None,
        };
        tx.commit().await?;
        Ok(claim)
    }
}

pub(crate) async fn receipt(
    connection: &mut PgConnection,
    source: &str,
    tenant: &str,
    root: &Envelope,
    destination: &str,
    path: &[(String, u32)],
    route_plan: Option<&[u8; 32]>,
) -> Result<Option<Uuid>, Error> {
    let row = sqlx::query(
        "SELECT original,route_plan,destination=$4 AND path=$5 AS same_branch,job_id \
           FROM raddle_grouping_receipts WHERE source=$1 AND tenant=$2 AND root_id=$3 \
            AND ($6 OR (destination=$4 AND path=$5)) \
          ORDER BY same_branch DESC LIMIT 1",
    )
    .bind(source)
    .bind(tenant)
    .bind(root.id())
    .bind(destination)
    .bind(sqlx::types::Json(path))
    .bind(route_plan.is_some())
    .fetch_optional(connection)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let original: &[u8] = row.try_get("original")?;
    let existing_plan: Option<&[u8]> = row.try_get("route_plan")?;
    if original != root.to_vec()? || existing_plan != route_plan.map(|plan| plan.as_slice()) {
        return Err(Error::IdentityConflict);
    }
    Ok(row
        .try_get::<bool, _>("same_branch")?
        .then_some(row.try_get("job_id")?))
}

pub(crate) async fn require_legacy_endpoint(
    connection: &mut PgConnection,
    destination: &str,
) -> Result<(), Error> {
    sqlx::query(
        "SELECT pg_advisory_xact_lock_shared(hashtextextended( \
           json_build_array('raddle.grouping.enroll', 'raddle_grouping_endpoints'::regclass::oid, $1::text)::text, 0))",
    )
    .bind(destination)
    .execute(&mut *connection)
    .await?;
    let enrolled: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM raddle_grouping_endpoints WHERE destination=$1)",
    )
    .bind(destination)
    .fetch_one(connection)
    .await?;
    if enrolled {
        Err(Error::Invalid("grouped endpoint requires prepared custody"))
    } else {
        Ok(())
    }
}
