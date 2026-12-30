//! Native SQL Server storage via an application-owned Tiberius connection factory.

use std::{future::Future, pin::Pin, time::Duration};

use futures_util::io::{AsyncRead, AsyncWrite};
use tiberius::{Client, Row, ToSql};

mod custody;
pub mod external_tables;
mod migrations;
mod projection;
mod records;
mod shards;

pub use custody::{DeadLetter, Delivery, Disposition, Lane, Layout, QueuePublisher};
pub use projection::ProjectionProgress;
pub use records::{Document, Event, SagaVersion};
pub use shards::{ShardedQueuePublisher, ShardedQueueReceiver};

/// A SQL Server storage operation failed or could not confirm its outcome.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid metadata, identifier, version, or request bounds.
    #[error("invalid SQL Server storage operation: {0}")]
    Invalid(&'static str),
    /// The client connected to a database other than the configured one.
    #[error("SQL Server client did not connect to the configured storage database")]
    WrongDatabase,
    /// The factory did not supply a fresh session without an active transaction.
    #[error("SQL Server storage requires a fresh session")]
    WrongSession,
    /// The expected revision or immutable identity no longer matches.
    #[error("SQL Server storage concurrency conflict")]
    Conflict,
    /// A failed or cancelled storage write makes this scope rollback-only.
    #[error("SQL Server storage transaction is rollback-only")]
    RollbackOnly,
    /// The operation timed out without confirming its result.
    #[error("SQL Server storage operation timed out")]
    Timeout,
    /// A database statement or commit did not confirm its outcome.
    #[error("SQL Server storage operation failed")]
    Database(#[from] tiberius::error::Error),
    /// The stored row is inconsistent with the native format.
    #[error("invalid persisted SQL Server storage data")]
    Corrupt,
    /// Envelope validation or encoding failed.
    #[error("SQL Server storage envelope rejected")]
    Wire(#[from] raddle::wire::WireError),
    /// State could not be encoded or decoded.
    #[error("SQL Server storage state failed serialization")]
    State(#[from] serde_json::Error),
}

/// Binds a client factory to a database and schema. A distinct store/factory
/// can be registered for each database. The factory must return an exclusively
/// owned, freshly connected client, with no ambient transaction.
#[derive(Clone)]
pub struct Store<F> {
    connect: F,
    database: String,
    schema: String,
    timeout: Duration,
}

/// The business transaction of a single trusted tenant.
pub struct Scope<'a, S: AsyncRead + AsyncWrite + Unpin + Send> {
    client: &'a mut Client<S>,
    schema: &'a str,
    tenant: &'a str,
    unfinished_writes: &'a mut UnfinishedWrites,
}

struct UnfinishedWrites(usize);

impl UnfinishedWrites {
    fn begin_delivery(&mut self) -> Result<(), Error> {
        if self.0 != 0 {
            return Err(Error::Invalid("nested or unfinished delivery"));
        }
        self.start();
        Ok(())
    }

    fn require_idle(&self) -> Result<(), Error> {
        if self.0 == 0 {
            Ok(())
        } else {
            Err(Error::RollbackOnly)
        }
    }

    fn start(&mut self) {
        self.0 += 1;
    }

    fn finish<T>(&mut self, result: Result<T, Error>) -> Result<T, Error> {
        if result.is_ok() {
            self.0 -= 1;
        }
        result
    }
}

/// An asynchronous operation borrowing the active Tiberius transaction.
pub type Work<'a, T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>;

impl<F, S, O> Store<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Configures storage without opening a connection or issuing SQL.
    pub fn new(connect: F, database: &str, schema: &str, timeout: Duration) -> Result<Self, Error> {
        if !super::identifier(database) || !super::identifier(schema) {
            return Err(Error::Invalid("database or schema"));
        }
        if !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout) {
            return Err(Error::Invalid("operation timeout"));
        }
        Ok(Self {
            connect,
            database: database.into(),
            schema: schema.into(),
            timeout,
        })
    }

    /// Executes business DML and native storage operations in one transaction.
    /// Propagate operation errors. Do not issue transaction control,
    /// change databases, or perform irreversible external work in the callback.
    /// On cancellation the owned socket is dropped. A lost commit response
    /// cannot prove whether the transaction committed.
    pub async fn transaction<T: Send>(
        &self,
        tenant: &str,
        work: impl for<'a> FnOnce(Scope<'a, S>) -> Work<'a, T> + Send,
    ) -> Result<T, Error> {
        validate_key(tenant)?;
        tokio::time::timeout(self.timeout, async {
            let mut client = (self.connect)().await?;
            let active = client.simple_query("SELECT DB_NAME(), @@TRANCOUNT").await?
                .into_row().await?.ok_or(Error::Corrupt)?;
            if active.try_get::<&str, _>(0)? != Some(self.database.as_str()) {
                return Err(Error::WrongDatabase);
            }
            if active.try_get::<i32, _>(1)? != Some(0) {
                return Err(Error::WrongSession);
            }
            client.simple_query("SET XACT_ABORT ON; SET TRANSACTION ISOLATION LEVEL READ COMMITTED; BEGIN TRANSACTION;")
                .await?.into_results().await?;
            let mut unfinished_writes = UnfinishedWrites(0);
            let result = work(Scope {
                client: &mut client, schema: &self.schema, tenant,
                unfinished_writes: &mut unfinished_writes,
            }).await;
            let result = result.and_then(|value| unfinished_writes.require_idle().map(|()| value));
            match result {
                Ok(value) => {
                    client.simple_query("IF XACT_STATE()<>1 OR @@TRANCOUNT<>1 THROW 51000, 'Storage transaction lost', 1; COMMIT TRANSACTION;")
                        .await?.into_results().await?;
                    Ok(value)
                }
                Err(error) => {
                    // The driver owns this session exclusively. An interrupted
                    // rollback also closes the socket on exit.
                    client.simple_query("IF XACT_STATE()<>0 ROLLBACK TRANSACTION;")
                        .await?.into_results().await?;
                    Err(error)
                }
            }
        }).await.map_err(|_| Error::Timeout)?
    }
}

impl<S> Scope<'_, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// The configured tenant, independent of envelope metadata.
    pub fn tenant(&self) -> &str {
        self.tenant
    }

    /// The transaction's Tiberius client for ordinary parameterized DML.
    pub fn client(&mut self) -> &mut Client<S> {
        self.client
    }

    fn table(&self, name: &'static str) -> String {
        format!("[{}].[{name}]", self.schema)
    }

    async fn one(&mut self, sql: String, params: &[&dyn ToSql]) -> Result<Option<Row>, Error> {
        Ok(self.client.query(sql, params).await?.into_row().await?)
    }

    fn start_write(&mut self) {
        self.unfinished_writes.start();
    }

    fn finish_write<T>(&mut self, result: Result<T, Error>) -> Result<T, Error> {
        self.unfinished_writes.finish(result)
    }
}

fn validate_key(value: &str) -> Result<(), Error> {
    if value.is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        return Err(Error::Invalid("tenant or record key"));
    }
    Ok(())
}

fn destination(value: &str) -> Result<(), Error> {
    raddle::SubscriptionName::try_new(value)
        .map(|_| ())
        .map_err(|_| Error::Invalid("destination"))
}
