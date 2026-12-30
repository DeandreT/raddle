//! Run only on an owned disposable socket.
#![allow(clippy::unwrap_used)]

#[path = "outbox/database.rs"]
mod fixture;

use std::{borrow::Cow, time::Duration};

use raddle_mysql::Store;
use raddle_mysql::responses::{ClaimStart, ClaimedWork, Error, ResponseRetention, ResponseStart};
use sqlx::{MySqlPool, migrate::Migrator, mysql::MySqlPoolOptions};

const CLAIMS: i64 = 202612120100;

#[tokio::test]
#[ignore = "requires a disposable local MariaDB fixture"]
async fn read_committed_first_enrollment_excludes_a_concurrent_atomic_winner() {
    let pool = fixture::database().await;
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query("CREATE TABLE effects (value_written INT) ENGINE=InnoDB")
        .execute(&pool)
        .await
        .unwrap();
    let connections = MySqlPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        });
    let separate = connections
        .clone()
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let atomic = connections
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    // Two connection-scoped locks form a rendezvous, not a timing assertion.
    // The single separate session signals from inside BEFORE INSERT, after
    // its first absent-key read but before InnoDB receives the new row.
    let mut gate = pool.acquire().await.unwrap();
    let enter = "SELECT GET_LOCK(CONCAT(DATABASE(),'.enter'),10)";
    let resume = "SELECT GET_LOCK(CONCAT(DATABASE(),'.resume'),10)";
    assert_eq!(
        sqlx::query_scalar::<_, i64>(resume)
            .fetch_one(&mut *gate)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(enter)
            .fetch_one(&separate)
            .await
            .unwrap(),
        1
    );
    sqlx::query(
        "CREATE TRIGGER pause_claim BEFORE INSERT ON raddle_mysql_response_claims
        FOR EACH ROW BEGIN
          IF COALESCE(RELEASE_LOCK(CONCAT(DATABASE(),'.enter')),0) <> 1 OR
             COALESCE(GET_LOCK(CONCAT(DATABASE(),'.resume'),20),0) <> 1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='claim gate failed';
          END IF;
          DO RELEASE_LOCK(CONCAT(DATABASE(),'.resume'));
        END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let claimant = Store::new(separate.clone());
    let task = tokio::spawn(async move { start(&claimant, "fresh").await });
    assert_eq!(
        sqlx::query_scalar::<_, i64>(enter)
            .fetch_one(&mut *gate)
            .await
            .unwrap(),
        1
    );
    let store = Store::new(atomic.clone());
    let ResponseStart::Pending(mut work) = store
        .begin_response("north", "orders", "fresh", [3; 32])
        .await
        .unwrap()
    else {
        panic!("expected the fresh atomic key")
    };
    sqlx::query("INSERT INTO effects VALUES (42)")
        .execute(work.connection())
        .await
        .unwrap();
    work.commit(b"answer").await.unwrap();
    for suffix in [".resume", ".enter"] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT RELEASE_LOCK(CONCAT(DATABASE(),?))")
                .bind(suffix)
                .fetch_one(&mut *gate)
                .await
                .unwrap(),
            1
        );
    }
    drop(gate);
    assert!(matches!(task.await.unwrap(), Err(Error::ModeConflict)));
    assert!(
        matches!(store.begin_response("north","orders","fresh",[3;32]).await.unwrap(),
        ResponseStart::Replayed(bytes) if bytes == b"answer")
    );
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT value_written FROM effects")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [42]
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM raddle_mysql_response_claims")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    separate.close().await;
    atomic.close().await;
    pool.close().await;
}

async fn start(store: &Store, key: &str) -> Result<ClaimStart, Error> {
    store
        .claim_response(
            "north",
            "orders",
            key,
            [3; 32],
            ResponseRetention::new(Duration::from_secs(300))?,
        )
        .await
}

async fn pending(store: &Store, key: &str) -> ClaimedWork {
    let ClaimStart::Pending(work) = start(store, key).await.unwrap() else {
        panic!("not claimed")
    };
    work
}

async fn expire(pool: &MySqlPool, key: &str) {
    assert_eq!(
        sqlx::query(
            "UPDATE raddle_mysql_response_claims
        SET expires_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND
        WHERE tenant='north' AND operation='orders' AND request_key=?"
        )
        .bind(key.as_bytes())
        .execute(pool)
        .await
        .unwrap()
        .rows_affected(),
        1
    );
}

#[tokio::test]
#[ignore = "requires a disposable local MariaDB fixture"]
async fn populated_predecessor_preserves_atomic_answers_and_executable_nulls() {
    let pool = fixture::database().await;
    let predecessor = Migrator {
        migrations: Cow::Owned(
            Store::migration_catalog()
                .iter()
                .filter(|m| m.version < CLAIMS)
                .cloned()
                .collect(),
        ),
        ..Migrator::DEFAULT
    };
    predecessor.run(&pool).await.unwrap();
    let journal = "SELECT version,checksum,execution_time FROM _sqlx_migrations WHERE version<202612120100 ORDER BY version";
    let before: Vec<(i64, Vec<u8>, i64)> = sqlx::query_as(journal).fetch_all(&pool).await.unwrap();
    for (key, answer) in [("answer", Some(b"original".as_slice())), ("null", None)] {
        sqlx::query(
            "INSERT INTO raddle_mysql_stored_responses
            (tenant,operation,request_key,fingerprint,response) VALUES ('north','orders',?,?,?)",
        )
        .bind(key.as_bytes())
        .bind([3u8; 32].as_slice())
        .bind(answer)
        .execute(&pool)
        .await
        .unwrap();
    }
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    let after: Vec<(i64, Vec<u8>, i64)> = sqlx::query_as(journal).fetch_all(&pool).await.unwrap();
    assert_eq!(before, after);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM _sqlx_migrations WHERE success AND version=202612120100"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    for key in ["answer", "null"] {
        assert!(matches!(start(&store, key).await, Err(Error::ModeConflict)));
    }
    assert!(
        matches!(store.begin_response("north","orders","answer",[3;32]).await.unwrap(),
        ResponseStart::Replayed(bytes) if bytes == b"original")
    );
    let ResponseStart::Pending(work) = store
        .begin_response("north", "orders", "null", [3; 32])
        .await
        .unwrap()
    else {
        panic!("legacy NULL must be executable")
    };
    work.commit(b"filled").await.unwrap();
    assert!(
        matches!(store.begin_response("north","orders","null",[3;32]).await.unwrap(),
        ResponseStart::Replayed(bytes) if bytes == b"filled")
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM raddle_mysql_response_claims")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    pending(&store, "new")
        .await
        .commit()
        .await
        .unwrap()
        .record(b"new")
        .await
        .unwrap();
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a disposable local MariaDB fixture"]
async fn abandoned_expired_and_replaced_attempts_cannot_commit_release_or_record() {
    let pool = fixture::database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE orders (quantity INT) ENGINE=InnoDB")
        .execute(&pool)
        .await
        .unwrap();
    drop(pending(&store, "lost").await);
    assert!(matches!(
        start(&store, "lost").await,
        Err(Error::Unanswered)
    ));
    expire(&pool, "lost").await;
    let mut expired = pending(&store, "lost").await;
    sqlx::query("INSERT INTO orders VALUES (1)")
        .execute(expired.connection())
        .await
        .unwrap();
    expire(&pool, "lost").await;
    assert!(matches!(expired.commit().await, Err(Error::Conflict)));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM orders")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );

    let stale = pending(&store, "lost").await;
    expire(&pool, "lost").await;
    let replacement = pending(&store, "lost").await;
    assert!(matches!(stale.refuse().await, Err(Error::Conflict)));
    assert!(matches!(
        start(&store, "lost").await,
        Err(Error::Unanswered)
    ));
    let late = replacement.commit().await.unwrap();
    expire(&pool, "lost").await;
    let winner = pending(&store, "lost").await.commit().await.unwrap();
    assert!(matches!(late.record(b"late").await, Err(Error::Conflict)));
    winner.record(b"winner").await.unwrap();
    assert!(
        matches!(start(&store,"lost").await.unwrap(), ClaimStart::Replayed(bytes) if bytes == b"winner")
    );
    pool.close().await;
}
