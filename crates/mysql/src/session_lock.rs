//! MySQL-family session coordination on dedicated backend connections.

use std::future::Future;
use std::pin::Pin;

use sqlx::pool::PoolConnection;
use sqlx::{Acquire, MySql, MySqlConnection};

use crate::Store;

/// Failure to acquire, confirm, use, or release a native session lock.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The lock name is invalid or the connection has no default database.
    #[error("invalid native session lock configuration")]
    Invalid,
    /// The session no longer owns the lock.
    #[error("native session lock was lost")]
    Lost,
    /// The database did not confirm the operation.
    #[error("native session lock operation failed")]
    Database(#[from] sqlx::Error),
}

/// Exclusive ownership on a dedicated MySQL-protocol session. Dropping the
/// guard closes the connection, including after cancellation. It never returns
/// a potentially lock-holding session to the work pool.
pub struct SessionLock {
    connection: PoolConnection<MySql>,
    key: String,
    connection_id: u64,
}

/// Work performed on the lock owner's transaction.
pub type Work<'a, T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>;

impl Store {
    /// Tries once without waiting for another lock holder. The name is scoped
    /// by the configured database. Requires a direct or session-pinned backend.
    pub async fn try_session_lock(&self, name: &str) -> Result<Option<SessionLock>, Error> {
        self.try_session_lock_for(name, 0).await
    }

    /// Tries the same session lock, waiting at most `seconds` at the server
    /// once connected. Zero is nonblocking; the upper bound is 30 seconds.
    pub async fn try_session_lock_for(
        &self,
        name: &str,
        seconds: u32,
    ) -> Result<Option<SessionLock>, Error> {
        if name.is_empty() || name.len() > 128 || name.chars().any(char::is_control) || seconds > 30
        {
            return Err(Error::Invalid);
        }
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        let (key, connection_id): (Option<String>, u64) = sqlx::query_as(
            "SELECT SHA2(CONCAT('raddle.session:', LENGTH(DATABASE()), ':', DATABASE(), ':', ?), 256),
                    CONNECTION_ID()"
        )
        .bind(name)
        .fetch_one(&mut *connection)
        .await?;
        let key = key.ok_or(Error::Invalid)?;
        let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, ?)")
            .bind(&key)
            .bind(seconds)
            .fetch_one(&mut *connection)
            .await?;
        match acquired {
            Some(1) => Ok(Some(SessionLock {
                connection,
                key,
                connection_id,
            })),
            Some(0) => Ok(None),
            _ => Err(Error::Lost),
        }
    }
}

impl SessionLock {
    /// Server connection ID for correlating lock health in operator diagnostics.
    pub fn connection_id(&self) -> u64 {
        self.connection_id
    }

    /// Confirms ownership on the original session. Treat either a lost lock
    /// or a connection error as a reason to stop using this guard.
    pub async fn check(&mut self) -> Result<(), Error> {
        check(&mut self.connection, &self.key, self.connection_id).await
    }

    /// Runs transactional DML on the session that holds the lock. A severed
    /// session cannot commit work through a replacement connection. The
    /// callback must not issue transaction/session control or implicit-commit
    /// statements. External side effects need an independent fence.
    pub async fn transaction<T, E>(
        &mut self,
        work: impl for<'a> FnOnce(&'a mut MySqlConnection) -> Work<'a, T, E> + Send,
    ) -> Result<T, E>
    where
        E: From<Error>,
    {
        // InnoDB can roll back the whole transaction during a deadlock.
        // Subsequent DML must not auto-commit if application code catches it.
        sqlx::query("SET SESSION autocommit=0")
            .execute(&mut *self.connection)
            .await
            .map_err(Error::from)?;
        let mut tx = self.connection.begin().await.map_err(Error::from)?;
        check(&mut tx, &self.key, self.connection_id).await?;
        sqlx::query("SAVEPOINT raddle_lock_work")
            .execute(&mut *tx)
            .await
            .map_err(Error::from)?;
        let result = work(&mut tx).await?;
        sqlx::query("RELEASE SAVEPOINT raddle_lock_work")
            .execute(&mut *tx)
            .await
            .map_err(Error::from)?;
        check(&mut tx, &self.key, self.connection_id).await?;
        tx.commit().await.map_err(Error::from)?;
        Ok(result)
    }

    /// Releases this session's lock; no operation can release a successor's.
    pub async fn release(mut self) -> Result<(), Error> {
        self.check().await?;
        let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
            .bind(&self.key)
            .fetch_one(&mut *self.connection)
            .await?;
        if released == Some(1) {
            Ok(())
        } else {
            Err(Error::Lost)
        }
    }
}

async fn check(connection: &mut MySqlConnection, key: &str, id: u64) -> Result<(), Error> {
    let owned: Option<i8> =
        sqlx::query_scalar("SELECT IS_USED_LOCK(?) = ? AND CONNECTION_ID() = ?")
            .bind(key)
            .bind(id)
            .bind(id)
            .fetch_one(connection)
            .await?;
    if owned == Some(1) {
        Ok(())
    } else {
        Err(Error::Lost)
    }
}
