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
        validate_tenant(tenant)?;
        let operation =
            SubscriptionName::try_new(operation).map_err(|_| Error::Invalid("operation"))?;
        validate_key(key)?;
        let token = Uuid::new_v4();
        let mut tx = self.pool.begin().await?;
        let inserted = sqlx::query(
            "INSERT INTO raddle_mysql_stored_responses
                 (tenant,operation,request_key,fingerprint,claim_token)
             VALUES (?,?,?,?,?)",
        )
        .bind(tenant.as_bytes())
        .bind(operation.as_str().as_bytes())
        .bind(key.as_bytes())
        .bind(fingerprint.as_slice())
        .bind(token.as_bytes().as_slice());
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
