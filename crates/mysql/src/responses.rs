//! Stored responses for explicitly bound application request handlers.

use std::{future::Future, pin::Pin, time::Duration};

use raddle::SubscriptionName;
use sha2::{Digest, Sha256};
pub use sqlx::MySqlConnection;
use sqlx::{MySql, Transaction};

use crate::Store;

mod claims;
pub use claims::{ClaimStart, ClaimedWork, CommittedWork, ResponseRetention};

const MAX_PAYLOAD_BYTES: usize = 1_048_576;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Failure to execute a request or read its stored response.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A binding, key, request, or response is outside the supported bounds.
    #[error("invalid stored-response request: {0}")]
    Invalid(&'static str),
    /// The same key already committed a response for different request content.
    #[error("request key was used for different input")]
    Mismatch,
    /// A separate attempt is still retained without an answer.
    #[error("response not yet recorded")]
    Unanswered,
    /// The key is retained under the other response policy.
    #[error("cannot switch response mode for a retained key")]
    ModeConflict,
    /// The application refused the request; no response or effects are retained.
    #[error("request was rejected")]
    Rejected,
    /// The stored response row violated the provider's custody invariant.
    #[error("invalid stored-response state")]
    Conflict,
    /// A database operation failed; an interrupted commit may have succeeded.
    #[error("stored-response database operation failed")]
    Database(#[from] sqlx::Error),
    /// The request deadline elapsed; an interrupted commit may have succeeded.
    #[error("stored-response request timed out")]
    Timeout,
}

/// A committed response. Both variants contain the original response bytes.
#[derive(PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// This call ran the handler and committed its response and effects.
    Executed(Vec<u8>),
    /// A previous call committed this result. The handler was not run again.
    Replayed(Vec<u8>),
}

/// A request handler borrowing the transaction that will store its result.
pub type ResponseFuture<'scope> =
    Pin<Box<dyn Future<Output = Result<Vec<u8>, Error>> + Send + 'scope>>;

/// One registered request operation and its trusted tenant binding.
pub struct RequestHandler<F> {
    store: Store,
    tenant: String,
    operation: SubscriptionName,
    handler: F,
}

impl Store {
    /// Registers a request handler in a trusted, authorized tenant and operation.
    ///
    /// The handler receives the request bytes and the InnoDB connection. Its
    /// response and database effects commit together. Use InnoDB tables and
    /// ordinary business SQL; transaction/session control, implicitly
    /// committing SQL (such as DDL), and nontransactional effects break this
    /// contract.
    pub fn request_handler<F>(
        &self,
        tenant: &str,
        operation: &str,
        handler: F,
    ) -> Result<RequestHandler<F>, Error>
    where
        F: for<'scope> Fn(&'scope [u8], &'scope mut MySqlConnection) -> ResponseFuture<'scope>
            + Send
            + Sync,
    {
        validate_tenant(tenant)?;
        Ok(RequestHandler {
            store: self.clone(),
            tenant: tenant.into(),
            operation: SubscriptionName::try_new(operation)
                .map_err(|_| Error::Invalid("operation"))?,
            handler,
        })
    }
}

impl<F> RequestHandler<F>
where
    F: for<'scope> Fn(&'scope [u8], &'scope mut MySqlConnection) -> ResponseFuture<'scope>
        + Send
        + Sync,
{
    /// Executes one keyed request or returns the committed response for the
    /// same key and exact request bytes. Keys are retained with their results.
    ///
    /// Keys must contain 1–128 printable ASCII bytes without spaces. Request
    /// and response bytes are each limited to 1 MiB. Include every input
    /// that determines the operation's result in the request bytes.
    ///
    /// Concurrent callers wait on the key within the 30-second deadline. If
    /// the first call rolls back, another can execute. A different request
    /// fingerprint is rejected once a response is committed. After an
    /// uncertain commit, retry with the same key and request.
    pub async fn execute(&self, key: &str, request: &[u8]) -> Result<Outcome, Error> {
        validate_key(key)?;
        if request.len() > MAX_PAYLOAD_BYTES {
            return Err(Error::Invalid("request exceeds 1 MiB"));
        }
        tokio::time::timeout(REQUEST_TIMEOUT, self.execute_inner(key, request))
            .await
            .map_err(|_| Error::Timeout)?
    }

    async fn execute_inner(&self, key: &str, request: &[u8]) -> Result<Outcome, Error> {
        match self
            .store
            .begin_response_inner(
                &self.tenant,
                &self.operation,
                key,
                Sha256::digest(request).into(),
            )
            .await?
        {
            ResponseStart::Replayed(response) => Ok(Outcome::Replayed(response)),
            ResponseStart::Pending(mut pending) => {
                let response = (self.handler)(request, pending.connection()).await?;
                pending.commit(&response).await?;
                Ok(Outcome::Executed(response))
            }
        }
    }
}

/// Result of enrolling a request in the response store.
#[non_exhaustive]
pub enum ResponseStart {
    /// The caller can execute business SQL and complete the response.
    Pending(PendingResponse),
    /// The matching response was previously committed.
    Replayed(Vec<u8>),
}

/// Owns the InnoDB work and response claim until commit. Dropping it rolls both back.
pub struct PendingResponse {
    tx: Transaction<'static, MySql>,
    tenant: String,
    operation: SubscriptionName,
    key: String,
}

impl Store {
    /// Starts atomic response replay for an adapter which already fingerprinted
    /// a bounded request. The fingerprint must cover all inputs to the operation.
    ///
    /// The adapter supplies an authorized tenant and stable operation. Keep a
    /// deadline around this call and any pending work through commit. On an
    /// uncertain commit, retry with the same identity and fingerprint.
    pub async fn begin_response(
        &self,
        tenant: &str,
        operation: &str,
        key: &str,
        fingerprint: [u8; 32],
    ) -> Result<ResponseStart, Error> {
        validate_tenant(tenant)?;
        let operation =
            SubscriptionName::try_new(operation).map_err(|_| Error::Invalid("operation"))?;
        validate_key(key)?;
        self.begin_response_inner(tenant, &operation, key, fingerprint)
            .await
    }

    async fn begin_response_inner(
        &self,
        tenant: &str,
        operation: &SubscriptionName,
        key: &str,
        fingerprint: [u8; 32],
    ) -> Result<ResponseStart, Error> {
        let mut tx = self.response_transaction().await?;
        // The no-op duplicate update takes an exclusive row lock without
        // replacing the original fingerprint. Only this transaction can see
        // a claim without a response: recording the response precedes commit.
        sqlx::query(
            "INSERT INTO raddle_mysql_stored_responses (tenant,operation,request_key,fingerprint)
             VALUES (?,?,?,?)
             ON DUPLICATE KEY UPDATE fingerprint=raddle_mysql_stored_responses.fingerprint",
        )
        .bind(tenant.as_bytes())
        .bind(operation.as_str().as_bytes())
        .bind(key.as_bytes())
        .bind(fingerprint.as_slice())
        .execute(&mut *tx)
        .await?;
        // Take the same locks in the same order as separate enrollment.
        // Even an expired claim blocks a mode change until explicit cleanup.
        if sqlx::query(
            "SELECT 1 FROM raddle_mysql_response_claims
                       WHERE tenant=? AND operation=? AND request_key=? FOR UPDATE",
        )
        .bind(tenant.as_bytes())
        .bind(operation.as_str().as_bytes())
        .bind(key.as_bytes())
        .fetch_optional(&mut *tx)
        .await?
        .is_some()
        {
            return Err(Error::ModeConflict);
        }
        let (stored, response): (Vec<u8>, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT fingerprint,response FROM raddle_mysql_stored_responses
             WHERE tenant=? AND operation=? AND request_key=? FOR UPDATE",
        )
        .bind(tenant.as_bytes())
        .bind(operation.as_str().as_bytes())
        .bind(key.as_bytes())
        .fetch_one(&mut *tx)
        .await?;
        if stored != fingerprint {
            return Err(Error::Mismatch);
        }
        if let Some(response) = response {
            tx.rollback().await?;
            return Ok(ResponseStart::Replayed(response));
        }

        sqlx::query("SAVEPOINT raddle_response_handler")
            .execute(&mut *tx)
            .await?;
        Ok(ResponseStart::Pending(PendingResponse {
            tx,
            tenant: tenant.into(),
            operation: operation.clone(),
            key: key.into(),
        }))
    }

    async fn response_transaction(&self) -> Result<Transaction<'static, MySql>, Error> {
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        // A deadlock can end the transaction inside a handler. Keep its later
        // DML uncommitted and require the original savepoint before commit.
        sqlx::query("SET SESSION autocommit=0")
            .execute(&mut *connection)
            .await?;
        Ok(Transaction::<MySql>::begin(connection, None).await?)
    }
}

impl PendingResponse {
    /// Runs ordinary business SQL on this InnoDB transaction. Transaction or
    /// session control, implicitly committing SQL, and nontransactional writes
    /// break the contract.
    pub fn connection(&mut self) -> &mut MySqlConnection {
        &mut self.tx
    }

    /// Commits business writes and the opaque response (at most 1 MiB) together.
    pub async fn commit(mut self, response: &[u8]) -> Result<(), Error> {
        if response.len() > MAX_PAYLOAD_BYTES {
            return Err(Error::Invalid("response exceeds 1 MiB"));
        }
        sqlx::query("RELEASE SAVEPOINT raddle_response_handler")
            .execute(&mut *self.tx)
            .await?;
        let recorded = sqlx::query(
            "UPDATE raddle_mysql_stored_responses SET response=?
             WHERE tenant=? AND operation=? AND request_key=? AND response IS NULL",
        )
        .bind(response)
        .bind(self.tenant.as_bytes())
        .bind(self.operation.as_str().as_bytes())
        .bind(self.key.as_bytes())
        .execute(&mut *self.tx)
        .await?;
        if recorded.rows_affected() != 1 {
            return Err(Error::Conflict);
        }
        Ok(self.tx.commit().await?)
    }
}

fn validate_tenant(tenant: &str) -> Result<(), Error> {
    if tenant.len() > 128 || tenant.trim().is_empty() || tenant.chars().any(char::is_control) {
        return Err(Error::Invalid("tenant"));
    }
    Ok(())
}

fn validate_key(key: &str) -> Result<(), Error> {
    if key.is_empty() || key.len() > 128 || !key.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(Error::Invalid("request key"));
    }
    Ok(())
}
