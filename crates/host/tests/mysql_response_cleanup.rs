//! Hosted cleanup over two owned databases on one disposable socket.
#![cfg(feature = "mysql-response-cleanup")]
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use raddle_host::{Host, MySqlResponseCleanup, RestartPolicy, ServiceState};
use raddle_mysql::{
    Store,
    responses::{ClaimStart, ResponseRetention, ResponseStart},
};
use sqlx::{
    MySqlPool,
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};
use uuid::Uuid;

async fn seed(pool: &MySqlPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let retention = ResponseRetention::new(Duration::from_secs(300)).unwrap();
    for (tenant, key) in [
        ("north", "answered"),
        ("south", "abandoned"),
        ("north", "fresh"),
    ] {
        let ClaimStart::Pending(work) = store
            .claim_response(tenant, "orders", key, [1; 32], retention)
            .await
            .unwrap()
        else {
            panic!("expected a new claim")
        };
        if key != "abandoned" {
            work.commit()
                .await
                .unwrap()
                .record(key.as_bytes())
                .await
                .unwrap();
        }
    }
    let ResponseStart::Pending(atomic) = store
        .begin_response("north", "orders", "legacy", [2; 32])
        .await
        .unwrap()
    else {
        panic!("expected a new atomic key")
    };
    atomic.commit(b"indefinite").await.unwrap();
    assert_eq!(
        sqlx::query(
            "UPDATE raddle_mysql_response_claims
        SET expires_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE request_key<>'fresh'"
        )
        .execute(pool)
        .await
        .unwrap()
        .rows_affected(),
        2
    );
}

async fn keys(pool: &MySqlPool) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT CONVERT(request_key USING utf8mb4)
        FROM raddle_mysql_response_claims ORDER BY request_key",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn only_enrolled_store_prunes_one_page_per_wake_and_joins() {
    let options = MySqlConnectOptions::new()
        .socket(std::env::var("RADDLE_MARIADB_SOCKET").unwrap())
        .username(&std::env::var("USER").unwrap());
    let admin = MySqlPool::connect_with(options.clone()).await.unwrap();
    let (version, socket_only): (String, i32) =
        sqlx::query_as("SELECT VERSION(), @@skip_networking")
            .fetch_one(&admin)
            .await
            .unwrap();
    assert!(version.starts_with("13.1.2-MariaDB"));
    assert_eq!(socket_only, 1);
    let primary = format!("cleanup_{}", Uuid::new_v4().simple());
    let neighbor = format!("other_{}", Uuid::new_v4().simple());
    for name in [&primary, &neighbor] {
        sqlx::query(&format!("CREATE DATABASE `{name}`"))
            .execute(&admin)
            .await
            .unwrap();
    }
    let pool = MySqlPool::connect_with(options.clone().database(&primary))
        .await
        .unwrap();
    let control = MySqlPool::connect_with(options.clone().database(&neighbor))
        .await
        .unwrap();
    seed(&pool).await;
    seed(&control).await;

    // Observe committed batches independently. Hold the one maintenance
    // connection on return to the pool until the observer has seen each page.
    let (pages, mut observed) = mpsc::unbounded_channel();
    let resume = Arc::new(Notify::new());
    let next = resume.clone();
    let maintenance = MySqlPoolOptions::new()
        .max_connections(1)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET SESSION autocommit=0")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .after_release(move |_, _| {
            let next = next.clone();
            let sent = pages.send(());
            Box::pin(async move {
                if sent.is_ok() {
                    next.notified().await;
                }
                Ok(true)
            })
        })
        .connect_lazy_with(options.database(&primary));
    let store = Store::new(maintenance.clone());
    let cadence = Duration::from_millis(100);
    for limit in [0, 1001] {
        assert!(MySqlResponseCleanup::new(store.clone(), cadence, limit).is_err());
        assert!(store.prune_response_claims(limit).await.is_err());
    }
    let cleanup = MySqlResponseCleanup::new(store, cadence, 1).unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    host.service("prune-replies", RestartPolicy::NEVER, move |ctx| {
        cleanup.clone().run(ctx)
    })
    .unwrap();
    let handle = host.handle();
    assert!(!handle.snapshot().running);
    assert_eq!(keys(&pool).await, ["abandoned", "answered", "fresh"]);
    let running = tokio::spawn(host.run());
    let wait = Duration::from_secs(10);
    for page in 1..=3 {
        assert_eq!(timeout(wait, observed.recv()).await.unwrap(), Some(()));
        if page == 1 {
            assert_eq!(keys(&pool).await, ["abandoned", "fresh"]);
        } else {
            assert_eq!(keys(&pool).await, ["fresh"]);
            assert!(handle.snapshot().ready);
        }
        if page == 3 {
            handle.shutdown();
        }
        resume.notify_one();
    }
    timeout(wait, running).await.unwrap().unwrap().unwrap();
    drop(observed);
    assert_eq!(handle.snapshot().services[0].state, ServiceState::Stopped);
    assert!(!handle.snapshot().running);
    assert_eq!(keys(&control).await, ["abandoned", "answered", "fresh"]);
    let store = Store::new(pool.clone());
    assert!(
        matches!(store.begin_response("north","orders","legacy",[2;32]).await.unwrap(),
        ResponseStart::Replayed(bytes) if bytes == b"indefinite")
    );
    assert!(
        matches!(store.claim_response("north","orders","fresh",[1;32],
        ResponseRetention::new(Duration::from_secs(300)).unwrap()).await.unwrap(),
        ClaimStart::Replayed(bytes) if bytes == b"fresh")
    );
    maintenance.close().await;
    pool.close().await;
    control.close().await;
    for name in [&primary, &neighbor] {
        sqlx::query(&format!("DROP DATABASE `{name}`"))
            .execute(&admin)
            .await
            .unwrap();
    }
    admin.close().await;
}
