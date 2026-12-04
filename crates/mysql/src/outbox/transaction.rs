use std::{future::Future, pin::Pin};

use raddle::wire::{Envelope, EnvelopeLimits};
use sqlx::{Acquire, MySqlConnection};

use crate::Store;

use super::{Error, validate_destination, validate_tenant};

/// Borrowed business operation; an error rolls back all its writes and staging.
pub type BusinessFuture<'scope, R, E> = Pin<Box<dyn Future<Output = Result<R, E>> + Send + 'scope>>;

/// Business writes and outbox staging on the same InnoDB transaction.
pub struct Scope<'scope> {
    connection: &'scope mut MySqlConnection,
    tenant: &'scope str,
    staging_failed: &'scope mut bool,
}

impl Scope<'_> {
    /// Runs ordinary transactional business SQL. Use InnoDB tables; issuing
    /// transaction/session control or implicitly committing SQL (such as DDL)
    /// breaks this contract.
    pub fn connection(&mut self) -> &mut MySqlConnection {
        self.connection
    }

    /// Stages one unchanged envelope for a provisioned native queue in this
    /// transaction's tenant and database. Failed or cancelled staging prevents
    /// commit, even if the application catches the error.
    pub async fn stage_native(
        &mut self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), Error> {
        stage_native(
            self.connection,
            self.staging_failed,
            self.tenant,
            destination,
            envelope,
        )
        .await
    }
}

pub(crate) async fn stage_native(
    connection: &mut MySqlConnection,
    staging_failed: &mut bool,
    tenant: &str,
    destination: &str,
    envelope: &Envelope,
) -> Result<(), Error> {
    if *staging_failed {
        return Err(Error::StagingFailed);
    }
    *staging_failed = true;
    validate_destination(destination)?;
    envelope.validate(EnvelopeLimits::default())?;
    let inserted = sqlx::query(
        "INSERT INTO raddle_mysql_outbox (envelope_id, envelope, tenant, destination, delivery)
         SELECT ?, ?, tenant, destination, 'native' FROM raddle_mysql_native_queues
         WHERE tenant=? AND destination=?",
    )
    .bind(envelope.id())
    .bind(envelope.to_vec()?)
    .bind(tenant.as_bytes())
    .bind(destination.as_bytes())
    .execute(connection)
    .await?;
    if inserted.rows_affected() == 0 {
        return Err(Error::UnregisteredQueue);
    }
    *staging_failed = false;
    Ok(())
}

impl Store {
    /// Runs an application transaction and commits its business writes and
    /// staged messages together on success. Supply an independently
    /// authenticated or configured tenant; envelope headers do not route work.
    /// An error or cancellation rolls back uncommitted work. If the explicit
    /// commit's outcome is uncertain, reconcile before repeating business SQL.
    pub async fn outbox_transaction<R, E, F>(&self, tenant: &str, work: F) -> Result<R, E>
    where
        E: From<Error>,
        F: for<'scope> FnOnce(Scope<'scope>) -> BusinessFuture<'scope, R, E>,
    {
        validate_tenant(tenant)?;
        let mut connection = self.pool.acquire().await.map_err(Error::from)?;
        connection.close_on_drop();
        // A deadlock may end the transaction while the callback still holds
        // the connection. Its next DML must remain uncommitted.
        sqlx::query("SET SESSION autocommit=0")
            .execute(&mut *connection)
            .await
            .map_err(Error::from)?;
        let mut tx = connection.begin().await.map_err(Error::from)?;
        sqlx::query("SAVEPOINT raddle_outbox_business")
            .execute(&mut *tx)
            .await
            .map_err(Error::from)?;
        let mut staging_failed = false;
        let result = work(Scope {
            connection: &mut tx,
            tenant,
            staging_failed: &mut staging_failed,
        })
        .await?;
        if staging_failed {
            return Err(Error::StagingFailed.into());
        }
        // Prove the original transaction still exists before committing.
        sqlx::query("RELEASE SAVEPOINT raddle_outbox_business")
            .execute(&mut *tx)
            .await
            .map_err(Error::from)?;
        tx.commit().await.map_err(Error::from)?;
        Ok(result)
    }
}
