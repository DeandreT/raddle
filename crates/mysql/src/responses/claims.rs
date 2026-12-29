use std::time::Duration;

use raddle::SubscriptionName;
use sqlx::{MySql, MySqlConnection, Transaction};
use uuid::Uuid;

use super::{Error, MAX_PAYLOAD_BYTES, Store, validate_key, validate_tenant};

/// Separate claim lifetime, renewed on successful answer recording.
#[derive(Clone, Copy, Debug)]
pub struct ResponseRetention(u32);

impl ResponseRetention {
    /// Whole seconds from one second through 365 days. After expiry a new
    /// attempt may execute, even if the previous business commit succeeded.
    pub fn new(duration: Duration) -> Result<Self, Error> {
        if duration.subsec_nanos() != 0 || !(1..=31_536_000).contains(&duration.as_secs()) {
            return Err(Error::Invalid("response retention"));
        }
        Ok(Self(duration.as_secs() as u32))
    }
}

/// A separately committed claim or a previously recorded answer.
#[non_exhaustive]
pub enum ClaimStart {
    /// Business SQL may run on this attempt's transaction.
    Pending(ClaimedWork),
    /// Return the retained bytes without running business work.
    Replayed(Vec<u8>),
}

struct Attempt {
    store: Store,
    tenant: String,
    operation: SubscriptionName,
    key: String,
    id: Uuid,
    retention: ResponseRetention,
}

impl Attempt {
    // UTC_TIMESTAMP is fixed at statement start. Lock first, then test the
    // deadline in the mutation so time spent waiting cannot extend the lease.
    async fn lock(&self, tx: &mut MySqlConnection) -> Result<(), Error> {
        sqlx::query(
            "SELECT 1 FROM raddle_mysql_response_claims
                     WHERE tenant=? AND operation=? AND request_key=? AND attempt=? FOR UPDATE",
        )
        .bind(self.tenant.as_bytes())
        .bind(self.operation.as_str().as_bytes())
        .bind(self.key.as_bytes())
        .bind(self.id.as_bytes().as_slice())
        .fetch_optional(tx)
        .await?
        .ok_or(Error::Conflict)?;
        Ok(())
    }
}

/// Dropping this handle rolls back business writes but leaves the visible claim.
pub struct ClaimedWork {
    tx: Transaction<'static, MySql>,
    attempt: Attempt,
}

/// Only a successfully fenced business commit yields the right to record.
pub struct CommittedWork(Attempt);

impl Store {
    /// Deletes one oldest-first batch of expired separate claims and answers
    /// across this store's tenants. Does not touch indefinite atomic responses.
    /// Each call commits independently. A timed-out delete may have committed;
    /// retrying is safe. Accepts 1–1000 rows.
    pub async fn prune_response_claims(&self, limit: u32) -> Result<u64, Error> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid("response cleanup batch size"));
        }
        tokio::time::timeout(super::REQUEST_TIMEOUT, async {
            let mut tx = self.pool.begin().await?;
            let result = sqlx::query(
                "DELETE FROM raddle_mysql_response_claims
                 WHERE expires_at<=UTC_TIMESTAMP(6)
                 ORDER BY expires_at,tenant,operation,request_key LIMIT ?",
            )
            .bind(limit)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(result.rows_affected())
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Commits a visible attempt before opening its business transaction.
    /// Use the same authorized scope and complete fingerprint as `begin_response`.
    /// Bound the entire operation with a caller deadline. The database clock
    /// determines expiry; an abandoned attempt is not renewed by duplicates.
    pub async fn claim_response(
        &self,
        tenant: &str,
        operation: &str,
        key: &str,
        fingerprint: [u8; 32],
        retention: ResponseRetention,
    ) -> Result<ClaimStart, Error> {
        validate_tenant(tenant)?;
        validate_key(key)?;
        let operation =
            SubscriptionName::try_new(operation).map_err(|_| Error::Invalid("operation"))?;
        let op = operation.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        // Match the atomic lock order for already retained keys.
        exclude_atomic(&mut tx, tenant, op, key).await?;
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO raddle_mysql_response_claims
             (tenant,operation,request_key,fingerprint,attempt,expires_at)
             VALUES (?,?,?,?,?,TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6)))
             ON DUPLICATE KEY UPDATE attempt=raddle_mysql_response_claims.attempt",
        )
        .bind(tenant.as_bytes())
        .bind(op)
        .bind(key.as_bytes())
        .bind(fingerprint.as_slice())
        .bind(id.as_bytes().as_slice())
        .bind(retention.0)
        .execute(&mut *tx)
        .await?;
        // READ COMMITTED does not reserve an absent atomic key. A competing
        // atomic writer could have committed after the first read. Now that
        // we own the claims row, its reciprocal locking read must wait or
        // deadlock. Propagate any lock error before exposing business work.
        exclude_atomic(&mut tx, tenant, op, key).await?;
        // Evaluate the clock after the insert has acquired the key lock.
        let (owner, stored, answer, expired): (Vec<u8>, Vec<u8>, Option<Vec<u8>>, bool) =
            sqlx::query_as(
                "SELECT attempt,fingerprint,response,expires_at<=UTC_TIMESTAMP(6)
                            FROM raddle_mysql_response_claims
                            WHERE tenant=? AND operation=? AND request_key=? FOR UPDATE",
            )
            .bind(tenant.as_bytes())
            .bind(op)
            .bind(key.as_bytes())
            .fetch_one(&mut *tx)
            .await?;
        if expired {
            sqlx::query(
                "UPDATE raddle_mysql_response_claims
                         SET attempt=?, fingerprint=?, work_committed=FALSE, response=NULL,
                             expires_at=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6))
                         WHERE tenant=? AND operation=? AND request_key=?",
            )
            .bind(id.as_bytes().as_slice())
            .bind(fingerprint.as_slice())
            .bind(retention.0)
            .bind(tenant.as_bytes())
            .bind(op)
            .bind(key.as_bytes())
            .execute(&mut *tx)
            .await?;
        } else if owner != id.as_bytes().as_slice() {
            tx.rollback().await?;
            if stored != fingerprint {
                return Err(Error::Mismatch);
            }
            return answer.map(ClaimStart::Replayed).ok_or(Error::Unanswered);
        }
        tx.commit().await?;
        let mut tx = self.response_transaction().await?;
        sqlx::query("SAVEPOINT raddle_response_handler")
            .execute(&mut *tx)
            .await?;
        Ok(ClaimStart::Pending(ClaimedWork {
            tx,
            attempt: Attempt {
                store: self.clone(),
                tenant: tenant.into(),
                operation,
                key: key.into(),
                id,
                retention,
            },
        }))
    }
}

async fn exclude_atomic(
    tx: &mut MySqlConnection,
    tenant: &str,
    operation: &[u8],
    key: &str,
) -> Result<(), Error> {
    // Never treat a legacy NULL as an abandoned separate attempt.
    if sqlx::query(
        "SELECT 1 FROM raddle_mysql_stored_responses
         WHERE tenant=? AND operation=? AND request_key=? FOR UPDATE",
    )
    .bind(tenant.as_bytes())
    .bind(operation)
    .bind(key.as_bytes())
    .fetch_optional(tx)
    .await?
    .is_some()
    {
        return Err(Error::ModeConflict);
    }
    Ok(())
}

impl ClaimedWork {
    /// InnoDB business DML only. No transaction control, DDL or outside effects.
    pub fn connection(&mut self) -> &mut MySqlConnection {
        &mut self.tx
    }

    /// Roll back a definite refusal before releasing only this attempt.
    pub async fn refuse(self) -> Result<(), Error> {
        self.tx.rollback().await?;
        let a = self.attempt;
        let mut tx = a.store.pool.begin().await?;
        a.lock(&mut tx).await?;
        let result = sqlx::query(
            "DELETE FROM raddle_mysql_response_claims
                WHERE tenant=? AND operation=? AND request_key=? AND attempt=?
                AND work_committed=FALSE AND expires_at>UTC_TIMESTAMP(6)",
        )
        .bind(a.tenant.as_bytes())
        .bind(a.operation.as_str().as_bytes())
        .bind(a.key.as_bytes())
        .bind(a.id.as_bytes().as_slice())
        .execute(&mut *tx)
        .await?;
        fenced(result.rows_affected())?;
        Ok(tx.commit().await?)
    }

    /// Fence and mark the attempt inside the business transaction. Losing the
    /// lease rolls back the writes; an uncertain commit never releases a claim.
    pub async fn commit(mut self) -> Result<CommittedWork, Error> {
        let a = self.attempt;
        sqlx::query("RELEASE SAVEPOINT raddle_response_handler")
            .execute(&mut *self.tx)
            .await?;
        a.lock(&mut self.tx).await?;
        let result = sqlx::query(
            "UPDATE raddle_mysql_response_claims SET work_committed=TRUE
                WHERE tenant=? AND operation=? AND request_key=? AND attempt=?
                AND work_committed=FALSE AND expires_at>UTC_TIMESTAMP(6)",
        )
        .bind(a.tenant.as_bytes())
        .bind(a.operation.as_str().as_bytes())
        .bind(a.key.as_bytes())
        .bind(a.id.as_bytes().as_slice())
        .execute(&mut *self.tx)
        .await?;
        fenced(result.rows_affected())?;
        self.tx.commit().await?;
        Ok(CommittedWork(a))
    }
}

impl CommittedWork {
    /// Records at most 1 MiB after commit. On failure do not rerun the handler:
    /// the effects already committed and the answer may have committed too.
    pub async fn record(self, response: &[u8]) -> Result<(), Error> {
        if response.len() > MAX_PAYLOAD_BYTES {
            return Err(Error::Invalid("response exceeds 1 MiB"));
        }
        let a = self.0;
        let mut tx = a.store.pool.begin().await?;
        a.lock(&mut tx).await?;
        let result = sqlx::query(
            "UPDATE raddle_mysql_response_claims
                SET response=?, expires_at=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6))
                WHERE tenant=? AND operation=? AND request_key=? AND attempt=?
                AND work_committed=TRUE AND response IS NULL AND expires_at>UTC_TIMESTAMP(6)",
        )
        .bind(response)
        .bind(a.retention.0)
        .bind(a.tenant.as_bytes())
        .bind(a.operation.as_str().as_bytes())
        .bind(a.key.as_bytes())
        .bind(a.id.as_bytes().as_slice())
        .execute(&mut *tx)
        .await?;
        fenced(result.rows_affected())?;
        Ok(tx.commit().await?)
    }
}

fn fenced(affected: u64) -> Result<(), Error> {
    if affected == 1 {
        Ok(())
    } else {
        Err(Error::Conflict)
    }
}
