//! Dedicated `GET_LOCK` ownership on a task-owned MariaDB Unix socket.
#![allow(clippy::unwrap_used)]

use raddle_mysql::Store;
use raddle_mysql::session_lock::Error;
use sqlx::MySqlPool;

#[path = "outbox/database.rs"]
mod database_fixture;
use database_fixture::database;

#[tokio::test]
#[ignore = "requires a disposable MariaDB Unix socket and fixture administration"]
async fn lost_session_rolls_back_and_cannot_act_for_the_successor() {
    let pool = database().await;
    let peer_pool = MySqlPool::connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let peer = Store::new(peer_pool.clone());
    let other = Store::new(database().await);
    sqlx::query("CREATE TABLE effects (value INT NOT NULL) ENGINE=InnoDB")
        .execute(&pool)
        .await
        .unwrap();
    let mut old = store.try_session_lock("leader").await.unwrap().unwrap();
    let old_pid = old.connection_id();
    let mut neighbor = other.try_session_lock("leader").await.unwrap().unwrap();
    neighbor.check().await.unwrap();
    assert!(peer.try_session_lock("leader").await.unwrap().is_none());

    let kill = peer_pool;
    let lost = old
        .transaction::<(), Error>(move |tx| {
            Box::pin(async move {
                sqlx::query("INSERT INTO effects VALUES (1)")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query(&format!("KILL CONNECTION {old_pid}"))
                    .execute(&kill)
                    .await?;
                Ok(())
            })
        })
        .await;
    assert!(lost.is_err());
    assert!(old.check().await.is_err());
    // KILL may return while the victim is still rolling back. Wait only
    // through a server-side read of the victim's write lock; no sleeps needed.
    let mut observer = pool.begin().await.unwrap();
    let values: Vec<i32> = sqlx::query_scalar("SELECT value FROM effects FOR UPDATE")
        .fetch_all(&mut *observer)
        .await
        .unwrap();
    observer.rollback().await.unwrap();
    assert!(values.is_empty());
    let mut next = peer
        .try_session_lock_for("leader", 5)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(old_pid, next.connection_id());
    assert!(old.release().await.is_err());
    let rolled_back = next
        .transaction::<(), Error>(|tx| {
            Box::pin(async move {
                sqlx::query("INSERT INTO effects VALUES (3)")
                    .execute(&mut *tx)
                    .await?;
                // Simulate the server dropping the whole transaction under
                // the callback, as InnoDB does after a deadlock.
                sqlx::query("ROLLBACK").execute(&mut *tx).await?;
                sqlx::query("INSERT INTO effects VALUES (4)")
                    .execute(tx)
                    .await?;
                Ok(())
            })
        })
        .await;
    assert!(rolled_back.is_err());
    next.transaction::<(), Error>(|tx| {
        Box::pin(async move {
            sqlx::query("INSERT INTO effects VALUES (2)")
                .execute(tx)
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT value FROM effects")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [2]
    );
    assert!(store.try_session_lock("leader").await.unwrap().is_none());
    next.release().await.unwrap();
    assert!(store.try_session_lock("leader").await.unwrap().is_some());
    neighbor.release().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn dropping_guard_releases_lock_without_recycling_its_session() {
    let store = Store::new(database().await);
    let guard = store.try_session_lock("leader").await.unwrap().unwrap();
    let id = guard.connection_id();
    drop(guard);
    let mut successor = store
        .try_session_lock_for("leader", 5)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(id, successor.connection_id());
    successor.check().await.unwrap();
    successor.release().await.unwrap();
}
