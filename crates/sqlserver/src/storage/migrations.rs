use std::future::Future;

use futures_util::io::{AsyncRead, AsyncWrite};
use sha2::{Digest, Sha256};
use tiberius::Client;

use super::{Error, Layout, Scope, Store};

const INITIAL: &str = include_str!("migrations/001_initial.sql");
const SEQUENTIAL: &str = include_str!("migrations/002_sequential.sql");

impl<F, S, O> Store<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Explicitly applies the native custody and record schema. Sequential
    /// layout is additive; re-provisioning in compatibility mode keeps the
    /// stronger indexes. SQL Server serializes concurrent upgrades using a
    /// transaction-owned application lock scoped to the storage schema.
    pub async fn provision(&self, layout: Layout) -> Result<(), Error> {
        let schema = self.schema.clone();
        let wait = self.timeout.as_millis() as i32;
        self.transaction("storage-provision", move |mut scope| {
            Box::pin(async move {
                let lock = format!("raddle.storage.provision.{}", schema.to_ascii_lowercase());
                scope
                    .client
                    .execute(
                        "DECLARE @result int;
                 EXEC @result=sys.sp_getapplock @Resource=@P1, @LockMode='Exclusive',
                      @LockOwner='Transaction', @LockTimeout=@P2;
                 IF @result < 0 THROW 51001, 'Cannot lock native storage schema', 1;",
                        &[&lock, &wait],
                    )
                    .await?;
                let history = scope.table("raddle_storage_migrations");
                scope
                    .client
                    .simple_query(format!(
                        "IF SCHEMA_ID(N'{schema}') IS NULL EXEC(N'CREATE SCHEMA [{schema}]');
                         IF OBJECT_ID(N'{history}', N'U') IS NULL
                            CREATE TABLE {history} (
                                version smallint PRIMARY KEY, checksum binary(32) NOT NULL
                            );"
                    ))
                    .await?
                    .into_results()
                    .await?;
                apply(&mut scope, &history, 1, INITIAL).await?;
                if layout == Layout::Sequential {
                    apply(&mut scope, &history, 2, SEQUENTIAL).await?;
                }
                Ok(())
            })
        })
        .await
    }
}

async fn apply<S>(
    scope: &mut Scope<'_, S>,
    history: &str,
    version: i16,
    template: &str,
) -> Result<(), Error>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let checksum: [u8; 32] = Sha256::digest(template.as_bytes()).into();
    let row = scope
        .one(
            format!("SELECT checksum FROM {history} WHERE version=@P1"),
            &[&version],
        )
        .await?;
    if let Some(row) = row {
        if row.try_get::<&[u8], _>(0)? != Some(checksum.as_slice()) {
            return Err(Error::Invalid(
                "migration checksum differs from the applied version",
            ));
        }
        return Ok(());
    }
    scope
        .client
        .simple_query(template.replace("__schema__", scope.schema))
        .await?
        .into_results()
        .await?;
    scope
        .client
        .execute(
            format!("INSERT INTO {history}(version,checksum) VALUES (@P1,@P2);"),
            &[&version, &checksum.as_slice()],
        )
        .await?;
    Ok(())
}
