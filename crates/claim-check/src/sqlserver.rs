use std::{future::Future, time::Duration};

use chrono::{DateTime, Utc};
use futures_util::io::{AsyncRead, AsyncWrite};
use tiberius::{Client, error::Error as DriverError};
use tokio::sync::OnceCell;

use crate::{Authority, Error, Payload, Put, Store, Tenant, Token, token::Record};

/// Claim-check bytes in a dedicated SQL Server `varbinary(max)` table.
pub struct SqlServer<F> {
    connect: F,
    authority: Authority,
    schema: String,
    name: String,
    table: String,
    timeout: Duration,
    provisioned: OnceCell<()>,
}

impl<F, S, O> SqlServer<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// The factory supplies an owned, freshly connected Tiberius client for
    /// the configured database, with no open transaction. It may use custom
    /// authentication and transport. Each operation has one time budget.
    ///
    /// First use provisions the schema, table and index if absent. The
    /// application can provision explicitly at startup with [`Self::provision`].
    pub fn new(
        connect: F,
        authority: Authority,
        schema: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Self, Error> {
        if !identifier(schema)
            || !identifier(table)
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            connect,
            authority,
            schema: schema.to_owned(),
            name: table.to_owned(),
            table: format!("[{schema}].[{table}]"),
            timeout,
            provisioned: OnceCell::new(),
        })
    }

    /// Creates the configured schema, immutable payload table and expiry index
    /// if absent. A database-scoped lock serializes provisioning across clients.
    pub async fn provision(&self) -> Result<(), Error> {
        tokio::time::timeout(self.timeout, self.ensure_provisioned())
            .await
            .map_err(|_| Error::Uncertain)?
    }

    async fn ensure_provisioned(&self) -> Result<(), Error> {
        self.provisioned
            .get_or_try_init(|| async {
                let mut client = (self.connect)().await?;
                let resource = format!(
                    "raddle.claim-check.provision.{}",
                    self.schema.to_ascii_lowercase()
                );
                let wait_ms = self.timeout.as_millis() as i32;
                let schema = &self.schema;
                let name = &self.name;
                let table = &self.table;
                let statement = format!(
                    "SET XACT_ABORT ON;
                     BEGIN TRANSACTION;
                     DECLARE @lock_result int;
                     EXEC @lock_result = sys.sp_getapplock @Resource=@P1,
                         @LockMode='Exclusive', @LockOwner='Transaction', @LockTimeout=@P2;
                     IF @lock_result < 0 THROW 50001, 'Cannot lock claim-check schema', 1;
                     IF SCHEMA_ID(N'{schema}') IS NULL EXEC(N'CREATE SCHEMA [{schema}]');
                     IF OBJECT_ID(N'{table}', N'U') IS NULL
                         CREATE TABLE {table} (
                             namespace nvarchar(43) COLLATE Latin1_General_100_BIN2 NOT NULL,
                             object_name nvarchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL,
                             expires_ms bigint NOT NULL,
                             mime nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                             body varbinary(max) NOT NULL,
                             PRIMARY KEY (namespace, object_name)
                         );
                     IF NOT EXISTS (
                         SELECT 1 FROM sys.indexes
                         WHERE object_id = OBJECT_ID(N'{table}', N'U') AND name = N'{name}_expiry'
                     )
                         CREATE INDEX [{name}_expiry] ON {table} (namespace, expires_ms);
                     COMMIT TRANSACTION;"
                );
                client
                    .execute(statement, &[&resource, &wait_ms])
                    .await
                    .map_err(driver_error)?;
                Ok(())
            })
            .await?;
        Ok(())
    }

    /// Deletes at most `limit` expired objects in this tenant. A database
    /// clock check prevents early removal when the caller's clock is fast.
    pub async fn sweep(
        &self,
        tenant: &Tenant,
        cutoff: DateTime<Utc>,
        limit: u16,
    ) -> Result<u64, Error> {
        if !(1..=4096).contains(&limit) || cutoff > Utc::now() {
            return Err(Error::Invalid);
        }
        let namespace = self.authority.namespace(tenant)?;
        let statement = format!(
            "DELETE TOP (@P3) FROM {}
             WHERE namespace = @P1 AND expires_ms < @P2
               AND expires_ms < DATEDIFF_BIG(millisecond, CONVERT(datetime2, '19700101'), SYSUTCDATETIME());
             SELECT CAST(@@ROWCOUNT AS bigint);",
            self.table
        );
        tokio::time::timeout(self.timeout, async {
            self.ensure_provisioned().await?;
            let mut client = (self.connect)().await?;
            let row = client
                .query(
                    statement,
                    &[&namespace, &cutoff.timestamp_millis(), &i32::from(limit)],
                )
                .await
                .map_err(driver_error)?
                .into_row()
                .await
                .map_err(driver_error)?
                .ok_or(Error::Uncertain)?;
            let count: i64 = row
                .try_get(0)
                .map_err(driver_error)?
                .ok_or(Error::Uncertain)?;
            u64::try_from(count).map_err(|_| Error::Uncertain)
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    async fn read_payload(
        &self,
        client: &mut Client<S>,
        namespace: &str,
        name: &str,
        record: Record,
    ) -> Result<Payload, Error> {
        let statement = format!(
            "SELECT CASE WHEN DATALENGTH(body) = @P3 AND mime = @P4
                              AND DATALENGTH(mime) = DATALENGTH(@P4) AND expires_ms = @P5
                         THEN body END
             FROM {} WHERE namespace = @P1 AND object_name = @P2",
            self.table
        );
        let row = client
            .query(
                statement,
                &[
                    &namespace,
                    &name,
                    &(record.length as i64),
                    &record.content_type,
                    &record.expires,
                ],
            )
            .await
            .map_err(driver_error)?
            .into_row()
            .await
            .map_err(driver_error)?
            .ok_or_else(|| record.missing())?;
        let body: &[u8] = row
            .try_get(0)
            .map_err(driver_error)?
            .ok_or(Error::Corrupt)?;
        record.payload(body.to_vec())
    }
}

impl<F, S, O> Store for SqlServer<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    async fn put(&self, tenant: &Tenant, put: Put<'_>) -> Result<Token, Error> {
        let (token, record) = self.authority.issue(tenant, put)?;
        let namespace = self.authority.namespace(tenant)?;
        let name = token.name(&record);
        let statement = format!(
            "INSERT INTO {table} (namespace, object_name, expires_ms, mime, body)
             SELECT @P1, @P2, @P3, @P4, @P5
             WHERE NOT EXISTS (
                 SELECT 1 FROM {table} WITH (UPDLOCK, HOLDLOCK)
                 WHERE namespace = @P1 AND object_name = @P2
             );
             SELECT @@ROWCOUNT;",
            table = self.table
        );
        tokio::time::timeout(self.timeout, async {
            self.ensure_provisioned().await?;
            let mut client = (self.connect)().await?;
            let row = client
                .query(
                    statement,
                    &[
                        &namespace,
                        &name,
                        &record.expires,
                        &put.content_type,
                        &put.bytes,
                    ],
                )
                .await
                .map_err(driver_error)?
                .into_row()
                .await
                .map_err(driver_error)?
                .ok_or(Error::Uncertain)?;
            match row.try_get::<i32, _>(0).map_err(driver_error)? {
                Some(0) => {
                    self.read_payload(&mut client, &namespace, &name, record)
                        .await?;
                }
                Some(1) => {}
                _ => return Err(Error::Uncertain),
            }
            Ok(token)
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
        let record = self.authority.verify(tenant, token)?;
        let namespace = self.authority.namespace(tenant)?;
        let name = token.name(&record);
        tokio::time::timeout(self.timeout, async {
            self.ensure_provisioned().await?;
            let mut client = (self.connect)().await?;
            self.read_payload(&mut client, &namespace, &name, record)
                .await
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
        let record = self.authority.verify(tenant, token)?;
        let namespace = self.authority.namespace(tenant)?;
        let name = token.name(&record);
        let statement = format!(
            "DELETE FROM {} WHERE namespace = @P1 AND object_name = @P2",
            self.table
        );
        tokio::time::timeout(self.timeout, async {
            self.ensure_provisioned().await?;
            let mut client = (self.connect)().await?;
            client
                .execute(statement, &[&namespace, &name])
                .await
                .map_err(driver_error)?;
            Ok(())
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }
}

fn identifier(value: &str) -> bool {
    value.len() <= 120
        && value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn driver_error(error: DriverError) -> Error {
    match error.code() {
        Some(229 | 262 | 2760 | 515 | 547 | 2627 | 8152 | 2628) => Error::Rejected,
        _ => Error::Uncertain,
    }
}
