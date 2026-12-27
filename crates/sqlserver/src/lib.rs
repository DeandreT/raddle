//! Shared SQL Server fixed-window counters with an application-owned connection source.

use std::{future::Future, num::NonZeroU32, time::Duration};

use chrono::{DateTime, Utc};
use futures_util::io::{AsyncRead, AsyncWrite};
use raddle_policies::FixedWindowAcquisition;
use tiberius::Client;

pub mod logical_claims;
pub mod storage;

const TICKS_PER_SECOND: i64 = 10_000_000;
const SECONDS_FROM_ORIGIN_TO_UNIX: i64 = 62_135_596_800;

/// A shared quota request could not be fulfilled or its outcome was unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Configuration, key or window failed validation.
    #[error("invalid shared SQL Server rate limit")]
    Invalid,
    /// The connection, database round-trip or commit did not confirm a permit.
    #[error("SQL Server rate-limit outcome is uncertain")]
    Uncertain,
}

/// One explicit UTC-aligned fixed window, independent of worker startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimitBucket {
    start: i64,
    end: i64,
    limit: NonZeroU32,
}

impl RateLimitBucket {
    /// Aligns the supplied time and positive width from 0001-01-01 UTC, at
    /// 100ns precision. Workers must use the same clock and window policy.
    pub fn aligned(now: DateTime<Utc>, width: Duration, limit: NonZeroU32) -> Result<Self, Error> {
        let nanos = width.as_nanos();
        if nanos == 0 || !nanos.is_multiple_of(100) {
            return Err(Error::Invalid);
        }
        let width = i64::try_from(nanos / 100).map_err(|_| Error::Invalid)?;
        let now = now
            .timestamp()
            .checked_add(SECONDS_FROM_ORIGIN_TO_UNIX)
            .filter(|seconds| *seconds >= 0)
            .and_then(|seconds| seconds.checked_mul(TICKS_PER_SECOND))
            .and_then(|ticks| ticks.checked_add(i64::from(now.timestamp_subsec_nanos() / 100)))
            .ok_or(Error::Invalid)?;
        let start = now - now % width;
        let end = start.checked_add(width).ok_or(Error::Invalid)?;
        Ok(Self { start, end, limit })
    }
}

/// A SQL Server store for shared fixed-window acquisitions.
pub struct RateLimitStore<F> {
    connect: F,
    schema: String,
    table: String,
    timeout: Duration,
}

impl<F, S, O> RateLimitStore<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Binds this API to a configured database and table. The connection
    /// factory must provide a freshly connected owned client with no active
    /// transaction. Provision explicitly before allowing acquisitions.
    pub fn new(connect: F, schema: &str, table: &str, timeout: Duration) -> Result<Self, Error> {
        if !identifier(schema)
            || !identifier(table)
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            connect,
            schema: schema.into(),
            table: format!("[{schema}].[{table}]"),
            timeout,
        })
    }

    /// Creates the dedicated quota table and schema if absent. Concurrent
    /// provisioners take a SQL Server transaction-owned schema lock.
    pub async fn provision(&self) -> Result<(), Error> {
        let schema = &self.schema;
        let table = &self.table;
        let key = format!(
            "raddle.rate-limit.provision.{}",
            schema.to_ascii_lowercase()
        );
        let wait_ms = self.timeout.as_millis() as i32;
        let statement = format!(
            "SET XACT_ABORT ON;
             BEGIN TRANSACTION;
             DECLARE @lock_result int;
             EXEC @lock_result = sys.sp_getapplock @Resource=@P1,
                 @LockMode='Exclusive', @LockOwner='Transaction', @LockTimeout=@P2;
             IF @lock_result < 0 THROW 50001, 'Cannot lock rate-limit schema', 1;
             IF SCHEMA_ID(N'{schema}') IS NULL EXEC(N'CREATE SCHEMA [{schema}]');
             IF OBJECT_ID(N'{table}', N'U') IS NULL
                 CREATE TABLE {table} (
                     quota_key varbinary(500) NOT NULL,
                     window_start bigint NOT NULL,
                     window_end bigint NOT NULL,
                     quota_limit bigint NOT NULL,
                     current_count bigint NOT NULL,
                     PRIMARY KEY (quota_key,window_start)
                 );
             COMMIT TRANSACTION;"
        );
        tokio::time::timeout(self.timeout, async {
            let mut client = (self.connect)().await?;
            client
                .execute(statement, &[&key, &wait_ms])
                .await
                .map_err(|_| Error::Uncertain)?;
            Ok(())
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    /// Adds the requested quantity for this exact key/window. Denials count,
    /// as do grants. An error or timeout leaves the acquisition outcome unknown.
    pub async fn try_acquire(
        &self,
        key: &str,
        bucket: RateLimitBucket,
        quantity: NonZeroU32,
    ) -> Result<FixedWindowAcquisition, Error> {
        if key.is_empty() || key.len() > 500 {
            return Err(Error::Invalid);
        }
        let table = &self.table;
        // HOLDLOCK protects the missing-key range as well as an existing row,
        // so two connections cannot initialize independent counters.
        let statement = format!(
            "SET XACT_ABORT ON;
             BEGIN TRANSACTION;
             DECLARE @current bigint;
             UPDATE {table} WITH (UPDLOCK,HOLDLOCK)
                SET @current = current_count =
                    CASE WHEN current_count >= 9223372036854775807-@P5 THEN 9223372036854775807
                         ELSE current_count+@P5 END,
                    window_end=@P3, quota_limit=@P4
                WHERE quota_key=@P1 AND window_start=@P2;
             IF @@ROWCOUNT=0
             BEGIN
                 SET @current=@P5;
                 INSERT INTO {table}(quota_key,window_start,window_end,quota_limit,current_count)
                 VALUES (@P1,@P2,@P3,@P4,@current);
             END;
             COMMIT TRANSACTION;
             SELECT @current;"
        );
        tokio::time::timeout(self.timeout, async {
            let mut client = (self.connect)().await?;
            let row = client
                .query(
                    statement,
                    &[
                        &key.as_bytes(),
                        &bucket.start,
                        &bucket.end,
                        &i64::from(bucket.limit.get()),
                        &i64::from(quantity.get()),
                    ],
                )
                .await
                .map_err(|_| Error::Uncertain)?
                .into_row()
                .await
                .map_err(|_| Error::Uncertain)?
                .ok_or(Error::Uncertain)?;
            let count: i64 = row
                .try_get(0)
                .map_err(|_| Error::Uncertain)?
                .ok_or(Error::Uncertain)?;
            let current_count = u64::try_from(count).map_err(|_| Error::Uncertain)?;
            let allowed = current_count <= u64::from(bucket.limit.get());
            let retry_at = (!allowed).then(|| {
                Duration::new(
                    (bucket.end / TICKS_PER_SECOND) as u64,
                    ((bucket.end % TICKS_PER_SECOND) * 100) as u32,
                )
            });
            Ok(FixedWindowAcquisition {
                allowed,
                current_count,
                retry_at,
            })
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }
}

fn identifier(value: &str) -> bool {
    value.len() <= 128
        && value
            .bytes()
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}
