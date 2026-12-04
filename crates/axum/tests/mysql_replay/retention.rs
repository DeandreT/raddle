use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use axum::http::StatusCode;
use raddle_axum::native::{MySqlReplayMode, ResponseRetention};
use raddle_mysql::Store;
use sqlx::{
    MySqlConnection, MySqlPool,
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
};
use tokio::time::timeout;

use super::{Gate, Server, counts, database, drop_database, loopback_client, order, reply};

const EPOCH: i64 = 1_800_000_000;

async fn clocked_pool(options: MySqlConnectOptions, now: &Arc<AtomicI64>) -> MySqlPool {
    let opened = now.clone();
    let reused = now.clone();
    MySqlPoolOptions::new()
        .after_connect(move |connection, _| {
            let seconds = opened.load(Ordering::SeqCst);
            Box::pin(async move { set_clock(connection, seconds).await })
        })
        .before_acquire(move |connection, _| {
            let seconds = reused.load(Ordering::SeqCst);
            Box::pin(async move {
                set_clock(connection, seconds).await?;
                Ok(true)
            })
        })
        .connect_with(options)
        .await
        .unwrap()
}

async fn set_clock(connection: &mut MySqlConnection, seconds: i64) -> Result<(), sqlx::Error> {
    sqlx::query("SET SESSION timestamp = ?")
        .bind(seconds)
        .execute(connection)
        .await?;
    Ok(())
}

async fn advance(pool: &MySqlPool, now: &AtomicI64, seconds: i64) {
    now.store(EPOCH + seconds, Ordering::SeqCst);
    let observed: i64 =
        sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP(UTC_TIMESTAMP()) AS SIGNED)")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(observed, EPOCH + seconds, "fixture controls the DB clock");
}

#[tokio::test]
#[ignore = "requires a dedicated MariaDB 13.1.2 Unix socket"]
async fn mysql_http_retention_prunes_bounded_expired_claims_and_fences_old_owners() {
    let (admin, options, database) = database().await;
    let now = Arc::new(AtomicI64::new(EPOCH));
    let pool = clocked_pool(options, &now).await;
    advance(&pool, &now, 0).await;
    let store = Store::new(pool.clone());
    let policy = ResponseRetention::new(Duration::from_secs(5)).unwrap();
    let mode = MySqlReplayMode::SeparateClaimWithRetention(policy);
    let old_gate = Arc::new(Gate::default());
    let new_gate = Arc::new(Gate::default());
    let old_server = Server::start(store.clone(), old_gate.clone(), mode).await;
    let new_server = Server::start(store.clone(), new_gate.clone(), mode).await;
    let no_expiry = Server::start(
        store.clone(),
        Arc::new(Gate::default()),
        MySqlReplayMode::SeparateClaim,
    )
    .await;
    let client = loopback_client();
    let submit = |server, key, body| order(&client, server, "/orders", "first", key, body);
    let regular = r#"{"quantity":3}"#;
    let held = r#"{"quantity":7}"#;
    let answered = reply(
        submit(&old_server, "answered", regular)
            .send()
            .await
            .unwrap(),
    )
    .await;
    let legacy = reply(submit(&no_expiry, "legacy", regular).send().await.unwrap()).await;
    let other_tenant = reply(
        order(
            &client,
            &old_server,
            "/orders",
            "other-tenant",
            "answered",
            regular,
        )
        .send()
        .await
        .unwrap(),
    )
    .await;
    let stale_record = tokio::spawn(submit(&old_server, "record", held).send());
    timeout(Duration::from_secs(3), old_gate.entered.notified())
        .await
        .unwrap();
    assert_eq!(counts(&pool).await, (3, 4));

    advance(&pool, &now, 4).await;
    let fresh = reply(submit(&new_server, "fresh", regular).send().await.unwrap()).await;
    assert_eq!(store.prune_http_responses("north", 1).await.unwrap(), 0);
    assert_eq!(
        reply(
            submit(&new_server, "answered", regular)
                .send()
                .await
                .unwrap()
        )
        .await,
        answered
    );
    assert_eq!(
        submit(&new_server, "record", held)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(counts(&pool).await, (4, 5));

    advance(&pool, &now, 5).await;
    // Crossing the deadline alone neither steals a claim nor discards its answer.
    assert_eq!(
        reply(
            submit(&new_server, "answered", regular)
                .send()
                .await
                .unwrap()
        )
        .await,
        answered
    );
    assert_eq!(
        submit(&new_server, "record", held)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(store.prune_http_responses("north", 1).await.unwrap(), 1);
    assert_eq!(counts(&pool).await, (4, 4));
    assert_eq!(store.prune_http_responses("north", 1).await.unwrap(), 1);
    assert_eq!(store.prune_http_responses("north", 1).await.unwrap(), 0);
    assert_eq!(counts(&pool).await, (4, 3));
    assert_eq!(
        reply(submit(&new_server, "fresh", regular).send().await.unwrap()).await,
        fresh
    );
    assert_eq!(
        reply(submit(&new_server, "legacy", regular).send().await.unwrap()).await,
        legacy
    );
    assert_eq!(
        reply(
            order(
                &client,
                &new_server,
                "/orders",
                "other-tenant",
                "answered",
                regular
            )
            .send()
            .await
            .unwrap()
        )
        .await,
        other_tenant
    );
    let next_answer = reply(
        submit(&new_server, "answered", r#"{"quantity":4}"#)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(next_answer.status, StatusCode::CREATED);
    assert_ne!(next_answer.body, answered.body);

    let next_record = tokio::spawn(submit(&new_server, "record", held).send());
    timeout(Duration::from_secs(3), new_gate.entered.notified())
        .await
        .unwrap();
    old_gate.release.notify_one();
    let obsolete = reply(stale_record.await.unwrap().unwrap()).await;
    assert_eq!(obsolete.status, StatusCode::CREATED);
    assert_eq!(
        submit(&new_server, "record", held)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    new_gate.release.notify_one();
    let current = reply(next_record.await.unwrap().unwrap()).await;
    assert_eq!(current.status, StatusCode::CREATED);
    assert_ne!(current.location, obsolete.location);
    assert_eq!(
        reply(submit(&new_server, "record", held).send().await.unwrap()).await,
        current
    );
    assert_eq!(counts(&pool).await, (7, 5));
    println!(
        "pre-expiry and pre-prune: 201 replay and 409; two passes of one retired answered and unanswered rows; fresh, no-deadline and other-tenant rows survived"
    );
    println!(
        "old handler committed after re-enrollment; its reply could not record over the new owner"
    );

    let stale_release = tokio::spawn(
        submit(&old_server, "release", held)
            .header("x-fixture-refuse", "yes")
            .send(),
    );
    timeout(Duration::from_secs(3), old_gate.entered.notified())
        .await
        .unwrap();
    advance(&pool, &now, 9).await;
    assert_eq!(store.prune_http_responses("north", 10).await.unwrap(), 1); // Fresh control has now expired.
    assert_eq!(
        submit(&new_server, "release", held)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    advance(&pool, &now, 10).await;
    assert_eq!(store.prune_http_responses("north", 10).await.unwrap(), 3);
    let next_release = tokio::spawn(submit(&new_server, "release", held).send());
    timeout(Duration::from_secs(3), new_gate.entered.notified())
        .await
        .unwrap();
    old_gate.release.notify_one();
    assert_eq!(
        stale_release.await.unwrap().unwrap().status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(
        submit(&new_server, "release", held)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    new_gate.release.notify_one();
    let current = reply(next_release.await.unwrap().unwrap()).await;
    assert_eq!(current.status, StatusCode::CREATED);
    assert_eq!(
        reply(submit(&new_server, "release", held).send().await.unwrap()).await,
        current
    );
    assert_eq!(counts(&pool).await, (8, 3));
    println!("old refusal rolled back but could not release the later owner's unanswered claim");

    old_server.close().await;
    new_server.close().await;
    no_expiry.close().await;
    pool.close().await;
    drop_database(admin, &database).await;
}
