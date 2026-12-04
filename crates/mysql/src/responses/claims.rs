use raddle::SubscriptionName;
use sqlx::{MySql, Transaction};
use uuid::Uuid;

use super::{Error, MySqlConnection, validate_key, validate_response, validate_tenant};
use crate::Store;

/// Outcome of trying to commit a claim before doing business work.
#[non_exhaustive]
pub enum ClaimStart {
    /// This attempt owns the committed claim.
    Claimed(ResponseClaim),
    /// A matching result was already recorded.
    Replayed(Vec<u8>),
}

/// An attempt's ownership of a durable, unanswered claim. Dropping this
/// handle leaves the claim in place, including after cancellation or a crash.
pub struct ResponseClaim {
    store: Store,
    tenant: String,
    operation: SubscriptionName,
    key: String,
    token: Uuid,
}

/// InnoDB business work for a separately claimed response.
pub struct ResponseWork {
    pub(super) tx: Transaction<'static, MySql>,
}

/// A retention window for new separately committed claims, from 1 second
/// through 30 days in whole seconds. Never applied retroactively.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResponseRetention(u32);

impl ResponseRetention {
    /// The configured window must be a whole number of seconds.
    pub fn new(window: Duration) -> Result<Self, Error> {
        if !(1..=2_592_000).contains(&window.as_secs()) || window.subsec_nanos() != 0 {
            return Err(Error::Invalid("response retention"));
        }
        Ok(Self(window.as_secs() as u32))
    }
}

impl Store {
    /// Commits an unanswered claim before returning ownership to an adapter.
    /// Matching unanswered keys return [`Error::Unanswered`]; different inputs
    /// return [`Error::Mismatch`] even before an answer exists. Claims are not
    /// expired or stolen by this API.
    pub async fn claim_response(
        &self,
        tenant: &str,
        operation: &str,
        key: &str,
        fingerprint: [u8; 32],
    ) -> Result<ClaimStart, Error> {
        self.claim_response_inner(tenant, operation, key, fingerprint, None)
            .await
    }

    /// As [`Store::claim_response`], but assigns a DB-clock deadline at the
    /// initial insert. Repeats, recording and restarts do not extend it.
    /// Expiration only makes the row eligible for an explicit prune.
    pub async fn claim_response_with_retention(
        &self,
        tenant: &str,
        operation: &str,
        key: &str,
        fingerprint: [u8; 32],
        retention: ResponseRetention,
    ) -> Result<ClaimStart, Error> {
        self.claim_response_inner(tenant, operation, key, fingerprint, Some(retention))
            .await
    }

    async fn claim_response_inner(
        &self,
        tenant: &str,
        operation: &str,
        key: &str,
        fingerprint: [u8; 32],
        retention: Option<ResponseRetention>,
    ) -> Result<ClaimStart, Error> {
        validate_tenant(tenant)?;
        let operation =
            SubscriptionName::try_new(operation).map_err(|_| Error::Invalid("operation"))?;
        validate_key(key)?;
        let token = Uuid::new_v4();
        let mut tx = self.pool.begin().await?;
        let inserted = sqlx::query(
            "INSERT INTO raddle_mysql_stored_responses
                 (tenant,operation,request_key,fingerprint,claim_token,expires_at)
             VALUES (?,?,?,?,?,TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6)))",
        )
        .bind(tenant.as_bytes())
        .bind(operation.as_str().as_bytes())
        .bind(key.as_bytes())
        .bind(fingerprint.as_slice())
        .bind(token.as_bytes().as_slice())
        .bind(retention.map(|window| window.0));
        match inserted.execute(&mut *tx).await {
            Ok(_) => {
                tx.commit().await?;
                Ok(ClaimStart::Claimed(ResponseClaim {
                    store: self.clone(),
                    tenant: tenant.into(),
                    operation,
                    key: key.into(),
                    token,
                }))
            }
            Err(sqlx::Error::Database(error)) if error.is_unique_violation() => {
                // The duplicate check holds a shared row lock. Use a current
                // read without upgrading it to an exclusive lock.
                let (stored, response): (Vec<u8>, Option<Vec<u8>>) = sqlx::query_as(
                    "SELECT fingerprint,response FROM raddle_mysql_stored_responses
                     WHERE tenant=? AND operation=? AND request_key=? LOCK IN SHARE MODE",
                )
                .bind(tenant.as_bytes())
                .bind(operation.as_str().as_bytes())
                .bind(key.as_bytes())
                .fetch_one(&mut *tx)
                .await?;
                tx.rollback().await?;
                if stored != fingerprint {
                    return Err(Error::Mismatch);
                }
                response.map(ClaimStart::Replayed).ok_or(Error::Unanswered)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Runs one application-scheduled expiry pass for a trusted tenant in this
    /// store. At most `limit` (1–1000) expired answered or unanswered claims
    /// are removed in one transaction using the database's UTC clock.
    /// Rows without an explicit deadline are never eligible.
    pub async fn prune_http_responses(&self, tenant: &str, limit: u32) -> Result<u64, Error> {
        validate_tenant(tenant)?;
        self.prune_response_batch(Some(tenant), limit).await
    }

    /// Retires one batch of expired HTTP response claims across all tenants
    /// of this explicitly authorized store. This does not open other stores
    /// or affect rows without saved deadlines. Accepts a limit of 1–1000.
    pub async fn prune_store_http_responses(&self, limit: u32) -> Result<u64, Error> {
        self.prune_response_batch(None, limit).await
    }

    async fn prune_response_batch(&self, tenant: Option<&str>, limit: u32) -> Result<u64, Error> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid("response cleanup bound"));
        }
        tokio::time::timeout(super::REQUEST_TIMEOUT, async {
            let mut tx = self.pool.begin().await?;
            let delete = match tenant {
                Some(tenant) => sqlx::query(
                    "DELETE FROM raddle_mysql_stored_responses
                     WHERE tenant=? AND expires_at<=UTC_TIMESTAMP(6)
                     ORDER BY expires_at,operation,request_key LIMIT ?",
                )
                .bind(tenant.as_bytes()),
                None => sqlx::query(
                    "DELETE FROM raddle_mysql_stored_responses
                     WHERE expires_at<=UTC_TIMESTAMP(6)
                     ORDER BY expires_at,tenant,operation,request_key LIMIT ?",
                ),
            };
            let removed = delete.bind(limit).execute(&mut *tx).await?.rows_affected();
            tx.commit().await?;
            Ok(removed)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}

impl ResponseClaim {
    /// Opens the handler transaction without holding a lock on the claim row.
    pub async fn begin_work(&self) -> Result<ResponseWork, Error> {
        ResponseWork::new(self.store.begin_response_transaction().await?).await
    }

    /// Records a reply after the business commit. Only this attempt's
    /// unanswered claim can be completed.
    pub async fn record(self, response: &[u8]) -> Result<(), Error> {
        validate_response(response)?;
        let mut tx = self.store.pool.begin().await?;
        let recorded = sqlx::query(
            "UPDATE raddle_mysql_stored_responses SET response=?, claim_token=NULL
             WHERE tenant=? AND operation=? AND request_key=? AND claim_token=?
               AND response IS NULL",
        )
        .bind(response)
        .bind(self.tenant.as_bytes())
        .bind(self.operation.as_str().as_bytes())
        .bind(self.key.as_bytes())
        .bind(self.token.as_bytes().as_slice())
        .execute(&mut *tx)
        .await?;
        if recorded.rows_affected() != 1 {
            return Err(Error::Conflict);
        }
        Ok(tx.commit().await?)
    }

    /// Gives back this unanswered claim after a confirmed precommit refusal
    /// or rollback. Never release after an uncertain business commit.
    pub async fn release(self) -> Result<(), Error> {
        let mut tx = self.store.pool.begin().await?;
        sqlx::query(
            "DELETE FROM raddle_mysql_stored_responses
             WHERE tenant=? AND operation=? AND request_key=? AND claim_token=?
               AND response IS NULL",
        )
        .bind(self.tenant.as_bytes())
        .bind(self.operation.as_str().as_bytes())
        .bind(self.key.as_bytes())
        .bind(self.token.as_bytes().as_slice())
        .execute(&mut *tx)
        .await?;
        Ok(tx.commit().await?)
    }
}

impl ResponseWork {
    pub(super) async fn new(mut tx: Transaction<'static, MySql>) -> Result<Self, Error> {
        sqlx::query("SAVEPOINT raddle_response_handler")
            .execute(&mut *tx)
            .await?;
        Ok(Self { tx })
    }

    /// Use ordinary transactional InnoDB SQL. Do not issue transaction or
    /// session control, implicitly committing SQL, or nontransactional writes.
    pub fn connection(&mut self) -> &mut MySqlConnection {
        &mut self.tx
    }

    pub(super) async fn verify_transaction(&mut self) -> Result<(), Error> {
        sqlx::query("RELEASE SAVEPOINT raddle_response_handler")
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Commits the enrolled business writes, leaving response recording separate.
    pub async fn commit(mut self) -> Result<(), Error> {
        self.verify_transaction().await?;
        Ok(self.tx.commit().await?)
    }

    /// Confirms rollback before an adapter releases its unanswered claim.
    pub async fn rollback(self) -> Result<(), Error> {
        Ok(self.tx.rollback().await?)
    }
}
use std::time::Duration;
