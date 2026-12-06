//! SQL Server logical claims on an explicitly configured database and schema.

use std::{future::Future, time::Duration};

use chrono::{DateTime, Utc};
use futures_util::io::{AsyncRead, AsyncWrite};
use sha2::{Digest, Sha256};
use tiberius::{Client, Row, ToSql};
use uuid::Uuid;

/// Comparison used within the selected schema.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    /// Exact UTF-8 identity indexed by its binary SHA-256 hash.
    Hash,
    /// Text ordered according to the database's column collation.
    String,
}

/// A claim could not be completed or observed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid schema, identifier or request bounds.
    #[error("invalid SQL Server logical claim")]
    Invalid,
    /// A committed claim or refusal could not be confirmed.
    #[error("SQL Server logical claim outcome is uncertain")]
    Uncertain,
}

/// Logical reservations are independent of physical envelope custody.
pub struct Claims<F> {
    connect: F,
    mode: Mode,
    table: String,
    timeout: Duration,
}

impl<F, S, O> Claims<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Uses an existing application-owned schema. The factory must return a
    /// connected client with no active transaction.
    pub fn new(connect: F, schema: &str, mode: Mode, timeout: Duration) -> Result<Self, Error> {
        if !super::identifier(schema)
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
        {
            return Err(Error::Invalid);
        }
        let name = match mode {
            Mode::Hash => "raddle_logical_deduplication_hashed",
            Mode::String => "raddle_logical_deduplication",
        };
        Ok(Self {
            connect,
            mode,
            table: format!("[{schema}].[{name}]"),
            timeout,
        })
    }

    /// Provisions just the selected mode using a transaction-owned setup lock.
    /// Switching modes neither deletes nor consults the other claim table.
    pub async fn provision(&self) -> Result<(), Error> {
        let table = &self.table;
        let (key, definition) = match self.mode {
            Mode::Hash => ("id_hash", "id_hash binary(32) NOT NULL,"),
            Mode::String => ("logical_id", ""),
        };
        let sql = format!(
            "SET NOCOUNT ON; SET XACT_ABORT ON; BEGIN TRANSACTION;
             DECLARE @locked int;
             EXEC @locked=sys.sp_getapplock @Resource=@P1,
                 @LockMode='Exclusive', @LockOwner='Transaction', @LockTimeout=@P2;
             IF @locked<0 THROW 50001, 'Cannot lock logical claims setup', 1;
             IF OBJECT_ID(N'{table}',N'U') IS NULL
             BEGIN
                 CREATE TABLE {table} (
                     {definition} logical_id nvarchar(250) NOT NULL,
                     envelope_id binary(16) NULL, expires_at bigint NOT NULL,
                     PRIMARY KEY ({key})
                 );
                 CREATE INDEX raddle_logical_claim_expiry ON {table}(expires_at,{key});
             END;
             COMMIT TRANSACTION; SELECT CAST(1 AS bit);"
        );
        let lock = format!("raddle.logical-claims.{}", table.to_ascii_lowercase());
        self.query_one(sql, &[&lock, &(self.timeout.as_millis() as i32)])
            .await?;
        Ok(())
    }

    /// Reserves a key at the store scope. An explicit owner can take over its
    /// own reservation after recovery and extend the deadline; a different
    /// envelope or an anonymous attempt cannot.
    pub async fn reserve(
        &self,
        id: &str,
        owner: Option<Uuid>,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, Error> {
        validate_id(id)?;
        if owner.is_some_and(|id| id.is_nil()) {
            return Err(Error::Invalid);
        }
        let table = &self.table;
        let (key, insert) = match self.mode {
            Mode::Hash => (
                "id_hash",
                format!(
                    "INSERT INTO {table}(id_hash,logical_id,envelope_id,expires_at) VALUES(@P1,@P2,@P3,@P4);"
                ),
            ),
            Mode::String => (
                "logical_id",
                format!(
                    "INSERT INTO {table}(logical_id,envelope_id,expires_at) VALUES(@P2,@P3,@P4);"
                ),
            ),
        };
        let sql = format!(
            "SET NOCOUNT ON; SET XACT_ABORT ON; BEGIN TRANSACTION;
             DECLARE @granted bit=0, @found bit=0, @prior binary(16);
             SELECT @found=1,@prior=envelope_id FROM {table} WITH (UPDLOCK,HOLDLOCK) WHERE {key}=@P1;
             IF @found=0
             BEGIN
                 {insert}
                 SET @granted=1;
             END
             ELSE IF @P3 IS NOT NULL AND @prior=@P3
             BEGIN
                 UPDATE {table} SET expires_at=CASE WHEN expires_at<@P4 THEN @P4 ELSE expires_at END
                 WHERE {key}=@P1;
                 SET @granted=1;
             END;
             COMMIT TRANSACTION; SELECT @granted;"
        );
        let hash = Sha256::digest(id.as_bytes());
        let hash_key = hash.as_slice();
        let key: &dyn ToSql = match self.mode {
            Mode::Hash => &hash_key,
            Mode::String => &id,
        };
        let owner = owner.as_ref().map(|value| value.as_bytes().as_slice());
        let row = self
            .query_one(sql, &[key, &id, &owner, &expires_at.timestamp_micros()])
            .await?;
        decision(&row)
    }

    /// Reads the claim without taking ownership or extending retention.
    pub async fn exists(&self, id: &str) -> Result<bool, Error> {
        validate_id(id)?;
        let table = &self.table;
        let key = self.key_column();
        let sql = format!(
            "SELECT CAST(CASE WHEN EXISTS(SELECT 1 FROM {table} WHERE {key}=@P1) THEN 1 ELSE 0 END AS bit);"
        );
        let hash = Sha256::digest(id.as_bytes());
        let row = match self.mode {
            Mode::Hash => self.query_one(sql, &[&&hash[..]]).await?,
            Mode::String => self.query_one(sql, &[&id]).await?,
        };
        decision(&row)
    }

    /// Removes the exact owner's reservation. `None` releases only ownerless
    /// claims.
    pub async fn release(&self, id: &str, owner: Option<Uuid>) -> Result<bool, Error> {
        validate_id(id)?;
        let table = &self.table;
        let key = self.key_column();
        let sql = format!(
            "SET NOCOUNT ON; SET XACT_ABORT ON; BEGIN TRANSACTION;
             DELETE FROM {table} WHERE {key}=@P1
                 AND (envelope_id=@P2 OR (envelope_id IS NULL AND @P2 IS NULL));
             DECLARE @deleted bit=CAST(@@ROWCOUNT AS bit);
             COMMIT TRANSACTION; SELECT @deleted;"
        );
        let hash = Sha256::digest(id.as_bytes());
        let owner = owner.as_ref().map(|value| value.as_bytes().as_slice());
        let row = match self.mode {
            Mode::Hash => self.query_one(sql, &[&&hash[..], &owner]).await?,
            Mode::String => self.query_one(sql, &[&id, &owner]).await?,
        };
        decision(&row)
    }

    /// Deletes one bounded batch of expired claims using the supplied cutoff.
    pub async fn reap(&self, now: DateTime<Utc>, limit: u16) -> Result<u64, Error> {
        if !(1..=1000).contains(&limit) {
            return Err(Error::Invalid);
        }
        let key = self.key_column();
        let table = &self.table;
        let sql = format!(
            "SET NOCOUNT ON; SET XACT_ABORT ON; BEGIN TRANSACTION;
             ;WITH expired AS (
                 SELECT TOP (@P2) {key} FROM {table}
                 WHERE expires_at<=@P1 ORDER BY expires_at,{key}
             )
             DELETE FROM expired;
             DECLARE @removed bigint=ROWCOUNT_BIG();
             COMMIT TRANSACTION; SELECT @removed;"
        );
        let row = self
            .query_one(sql, &[&now.timestamp_micros(), &i32::from(limit)])
            .await?;
        let removed: i64 = row
            .try_get(0)
            .map_err(|_| Error::Uncertain)?
            .ok_or(Error::Uncertain)?;
        u64::try_from(removed).map_err(|_| Error::Uncertain)
    }

    fn key_column(&self) -> &'static str {
        match self.mode {
            Mode::Hash => "id_hash",
            Mode::String => "logical_id",
        }
    }

    async fn query_one(&self, sql: String, params: &[&dyn ToSql]) -> Result<Row, Error> {
        tokio::time::timeout(self.timeout, async {
            let mut client = (self.connect)().await?;
            client
                .query(sql, params)
                .await
                .map_err(|_| Error::Uncertain)?
                .into_row()
                .await
                .map_err(|_| Error::Uncertain)?
                .ok_or(Error::Uncertain)
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }
}

fn validate_id(id: &str) -> Result<(), Error> {
    if id.trim().is_empty() || id.contains('\0') || id.encode_utf16().count() > 250 {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn decision(row: &Row) -> Result<bool, Error> {
    row.try_get(0)
        .map_err(|_| Error::Uncertain)?
        .ok_or(Error::Uncertain)
}
