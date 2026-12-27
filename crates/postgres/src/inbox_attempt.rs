use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::Envelope;
use uuid::Uuid;

use crate::store::{ORDINARY_INBOX_CUSTODY, lock_replay_quota};
use crate::{Claim, Delivery, DeliveryKind, Error, FailureDisposition, RetryPolicy, Store};

/// Diagnostic application header exposed by [`crate::Scope::attempt_envelope`].
pub const PREVIOUS_ATTEMPT_ACTIVITY_ID: &str = "previous-attempt-activity-id";

/// When a held local delivery should next become eligible.
pub enum AttemptDue {
    /// Apply the existing attempt-based backoff and jitter.
    Retry(RetryPolicy),
    /// Explicit future schedule.
    At(DateTime<Utc>),
}

fn validate(wire: &Envelope, activity: &str) -> Result<(), Error> {
    if activity.is_empty()
        || activity.len() > 256
        || !activity.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(Error::Invalid("invalid previous attempt activity"));
    }
    // Apply normal header and envelope limits before committing the booking.
    wire.clone()
        .with_header(PREVIOUS_ATTEMPT_ACTIVITY_ID.into(), activity.into())?;
    Ok(())
}

impl Store {
    /// Books a missing ordinary local delivery with diagnostic context for its first handler.
    /// Existing custody cannot be overwritten by this producer operation.
    pub async fn book_inbox_attempt(
        &self,
        source: &str,
        tenant: &str,
        wire: &Envelope,
        delivery: &Delivery,
        activity: &str,
    ) -> Result<Uuid, Error> {
        if delivery.kind != DeliveryKind::Local
            || tenant.is_empty()
            || tenant.len() > 128
            || tenant.contains('\0')
        {
            return Err(Error::Invalid("invalid inbox booking"));
        }
        validate(wire, activity)?;
        let mut scope = self.begin().await?;
        lock_replay_quota(scope.connection(), tenant).await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM raddle_jobs WHERE source=$1 AND tenant=$2
             AND kind='local' AND destination=$3 AND message_id=$4)",
        )
        .bind(source)
        .bind(tenant)
        .bind(&delivery.destination)
        .bind(wire.id())
        .fetch_one(scope.connection())
        .await?;
        if exists {
            return Err(Error::IdentityConflict);
        }
        let id = scope
            .stage_scheduled(source, tenant, wire, std::slice::from_ref(delivery))
            .await?[0];
        sqlx::query("UPDATE raddle_jobs SET previous_attempt_activity_id=$2,activity_generation=1 WHERE id=$1")
            .bind(id).bind(activity).execute(scope.connection()).await?;
        scope.commit(Utc::now()).await?;
        Ok(id)
    }

    /// Releases an already claimed ordinary delivery for its next attempt.
    /// Exhaustion is refused; use [`Store::fail`] for terminal settlement.
    pub async fn reschedule_inbox_attempt(
        &self,
        claim: &Claim,
        due: AttemptDue,
        activity: &str,
    ) -> Result<(), Error> {
        if !claim.ordinary_inbox || claim.terminal(FailureDisposition::Retry) {
            return Err(Error::Invalid("ineligible inbox attempt"));
        }
        validate(&claim.envelope()?, activity)?;
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await?;
        let held = sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM raddle_jobs WHERE id=$1 AND tenant=$2 AND kind='local'
             AND owner=$3 AND generation=$4 AND status='active' FOR UPDATE SKIP LOCKED",
        )
        .bind(claim.id)
        .bind(&claim.tenant)
        .bind(claim.owner)
        .bind(claim.generation)
        .fetch_optional(&mut *tx)
        .await?;
        if held.is_none() {
            return Err(Error::StaleClaim);
        }
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await?;
        let at = match due {
            AttemptDue::At(at) => at,
            AttemptDue::Retry(policy) => {
                now + TimeDelta::from_std(policy.delay(claim))
                    .map_err(|_| Error::Invalid("invalid retry delay"))?
            }
        };
        if at.timestamp_micros() <= now.timestamp_micros() {
            return Err(Error::Invalid("attempt must be scheduled in the future"));
        }
        let changed = sqlx::query(&format!(
            "UPDATE raddle_jobs j SET status='ready',available_at=$2,owner=NULL,lease_until=NULL,
                last_error='retry',previous_attempt_activity_id=$3,activity_generation=generation+1
             WHERE id=$1 AND {ORDINARY_INBOX_CUSTODY} AND lease_until>statement_timestamp()
               AND (expires_at IS NULL OR expires_at>$2)"
        ))
        .bind(claim.id)
        .bind(at)
        .bind(activity)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::StaleClaim);
        }
        tx.commit().await?;
        #[cfg(feature = "store-metrics")]
        self.record_failure_settlement(claim, FailureDisposition::Retry);
        Ok(())
    }
}
