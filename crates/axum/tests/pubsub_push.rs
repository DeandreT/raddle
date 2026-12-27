//! Provider-shaped pushes over loopback with task-owned PostgreSQL custody.
#![cfg(feature = "pubsub-push")]
#![allow(clippy::unwrap_used)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::get;
use base64::{Engine, engine::general_purpose::STANDARD};
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::pubsub::{MAX_PUSH_BYTES, PUSH_PATH, PubsubPush};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_postgres::Store;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(20);
const A: &str = "projects/tenant-a-project/subscriptions/orders";
const B: &str = "projects/tenant-b-project/subscriptions/orders";
const BATCH: &str = "projects/tenant-b-project/subscriptions/batch-orders";
const WRONG_SUBJECT: &str = "projects/tenant-a-project/subscriptions/private-orders";

#[derive(Serialize, Deserialize)]
struct Order {
    number: u32,
}

impl WireMessage for Order {
    const NAME: &'static str = "fixture.pubsub-order";
    const VERSION: u32 = 1;
}

fn wrapped(resource: &str, id: &str, number: u32) -> Value {
    let timestamp = "2026-11-29T12:34:56.123456Z";
    json!({
        "subscription":resource,
        "deliveryAttempt":1,
        "message":{
            "messageId":id, "message_id":id,
            "publishTime":timestamp, "publish_time":timestamp,
            "data": STANDARD.encode(json!({"number":number}).to_string()),
            "attributes":{"tenant":"forged", "queue":"wrong", "value":"8"},
            "orderingKey":"orders group"
        }
    })
}

#[tokio::test]
#[ignore = "requires RADDLE_PUBSUB_TEST_SOCKET for a disposable local PostgreSQL cluster"]
async fn push_scope_and_disposition_follow_actual_commit_on_independent_hosts() {
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect_with(
            PgConnectOptions::new()
                .socket(std::env::var("RADDLE_PUBSUB_TEST_SOCKET").unwrap())
                .username(&std::env::var("USER").unwrap())
                .database("postgres"),
        )
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION fixture_pubsub_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.tenant = 'tenant-a' THEN
                 PERFORM pg_advisory_xact_lock(865, 76);
                 RAISE EXCEPTION 'internal commit diagnostic';
             END IF;
             RETURN NEW;
         END;
         $$;
         CREATE CONSTRAINT TRIGGER fixture_pubsub_commit AFTER INSERT ON raddle_jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_pubsub_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();

    // These unpredictable, server-side opaque credentials are provisioned
    // by the fixture; submitted body/header identity is never consulted.
    let token_a = Uuid::new_v4().to_string();
    let token_b = Uuid::new_v4().to_string();
    let tokens = (format!("Bearer {token_a}"), format!("Bearer {token_b}"));
    let mapped = Arc::new(AtomicUsize::new(0));
    let batch_attempts = Arc::new(Mutex::new(Vec::new()));
    let router = || {
        let tokens = tokens.clone();
        let mut push = PubsubPush::new(store.clone(), move |headers: &HeaderMap| {
            assert_eq!(headers.len(), 1);
            let token = headers
                .get("authorization")
                .and_then(|value| value.to_str().ok());
            match token {
                Some(token) if token == tokens.0 => {
                    Principal::try_new("tenant-a", "publisher-a", [Permission::Invoke])
                }
                Some(token) if token == tokens.1 => {
                    Principal::try_new("tenant-b", "publisher-b", [Permission::Invoke])
                }
                _ => Err(ApiError::unauthorized()),
            }
        });
        push.subscribe_with(A, "tenant-a", "publisher-a", "orders", {
            let mapped = Arc::clone(&mapped);
            move |message| {
                mapped.fetch_add(1, Ordering::Relaxed);
                assert_eq!(message.attributes()["tenant"], "forged");
                serde_json::from_slice::<Order>(message.data()).map_err(|_| ApiError::invalid())
            }
        })
        .unwrap();
        push.subscribe::<Order>(B, "tenant-b", "publisher-b", "orders")
            .unwrap();
        push.subscribe_batch_with(BATCH, "tenant-b", "publisher-b", "batch-orders", {
            let attempts = Arc::clone(&batch_attempts);
            move |message| {
                attempts.lock().unwrap().push(message.delivery_attempt());
                serde_json::from_slice::<Vec<Order>>(message.data())
                    .map_err(|_| ApiError::invalid())
            }
        })
        .unwrap();
        push.subscribe::<Order>(WRONG_SUBJECT, "tenant-a", "different-identity", "orders")
            .unwrap();
        assert!(
            push.subscribe::<Order>(A, "tenant-b", "publisher-b", "orders")
                .is_err()
        );
        Router::new()
            .route("/healthy", get(|| async { "ok" }))
            .merge(push.build().unwrap())
    };
    let mut servers = Vec::new();
    let mut addresses = Vec::new();
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addresses.push(format!("http://{}", listener.local_addr().unwrap()));
        let (stop, stopped) = oneshot::channel();
        let app = router();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });
        servers.push((stop, server));
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    let post = |host: usize, token: &str| {
        client
            .post(format!("{}{PUSH_PATH}", addresses[host]))
            .bearer_auth(token)
            .header("tenant-id", "tenant-a")
            .header("x-goog-authenticated-user-email", "publisher-a")
    };
    let base = wrapped(A, "457019", 7);
    let count =
        || sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs").fetch_one(&pool);
    assert_eq!(
        post(0, "publisher-a")
            .json(&base)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    for (token, body) in [
        (&token_b, base.clone()),
        (&token_a, wrapped(WRONG_SUBJECT, "457019", 7)),
        (
            &token_a,
            wrapped("projects/another-project/subscriptions/orders", "457019", 7),
        ),
    ] {
        assert_eq!(
            post(0, token).json(&body).send().await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        post(0, &token_a)
            .body("not json")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    let mut invalid = base.clone();
    invalid["message"]["message_id"] = json!("different");
    assert_eq!(
        post(0, &token_a)
            .json(&invalid)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    invalid = base.clone();
    invalid["message"]["data"] = json!("%%%");
    assert_eq!(
        post(0, &token_a)
            .json(&invalid)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        post(0, &token_a)
            .header("content-type", "application/json")
            .body(vec![b' '; MAX_PUSH_BYTES + 1])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert_eq!(count().await.unwrap(), 0);
    assert_eq!(mapped.load(Ordering::Relaxed), 0);

    let mut gate = pool.acquire().await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(865, 76)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let first = tokio::spawn(post(0, &token_a).json(&base).send());
    tokio::time::timeout(WAIT, async {
        loop {
            let committing: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM pg_locks AS locks JOIN pg_stat_activity AS activity
                 USING (pid) WHERE locks.locktype = 'advisory' AND locks.classid = 865
                 AND locks.objid = 76 AND NOT locks.granted AND activity.query = 'COMMIT')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if committing {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!first.is_finished());
    assert_eq!(count().await.unwrap(), 0);
    let mut redelivery = base.clone();
    redelivery["deliveryAttempt"] = json!(2);
    assert_eq!(
        post(1, &token_a)
            .json(&redelivery)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(mapped.load(Ordering::Relaxed), 1);
    assert_eq!(
        post(1, &token_b)
            .json(&wrapped(B, "457019", 9))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(count().await.unwrap(), 1);
    sqlx::query("SELECT pg_advisory_unlock(865, 76)")
        .execute(&mut *gate)
        .await
        .unwrap();
    drop(gate);
    let failure = first.await.unwrap().unwrap();
    assert_eq!(failure.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!failure.text().await.unwrap().contains("diagnostic"));
    assert_eq!(count().await.unwrap(), 1);
    sqlx::query("DROP TRIGGER fixture_pubsub_commit ON raddle_jobs")
        .execute(&pool)
        .await
        .unwrap();

    let mut wrong_data = wrapped(A, "457019", 7);
    wrong_data["message"]["data"] = json!(STANDARD.encode(b"not a typed order"));
    assert_eq!(
        post(0, &token_a)
            .json(&wrong_data)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        post(0, &token_a)
            .json(&redelivery)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let mut same_again = redelivery.clone();
    same_again["deliveryAttempt"] = json!("15");
    same_again["message"]
        .as_object_mut()
        .unwrap()
        .remove("messageId");
    same_again["message"]
        .as_object_mut()
        .unwrap()
        .remove("publishTime");
    assert_eq!(
        post(1, &token_a)
            .json(&same_again)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(mapped.load(Ordering::Relaxed), 3);
    assert_eq!(
        post(1, &token_a)
            .json(&wrapped(A, "457019", 99))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let jobs: Vec<(String, String, String, Uuid, Vec<u8>)> = sqlx::query_as(
        "SELECT tenant,destination,source,message_id,envelope FROM raddle_jobs ORDER BY tenant",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(jobs.len(), 2);
    assert_ne!(jobs[0].2, jobs[1].2);
    assert_ne!(jobs[0].3, jobs[1].3);
    for (row, tenant, number) in [(&jobs[0], "tenant-a", 7), (&jobs[1], "tenant-b", 9)] {
        assert_eq!((&*row.0, &*row.1), (tenant, "orders"));
        let envelope = Envelope::from_slice(&row.4, Default::default()).unwrap();
        assert_eq!(envelope.id(), row.3);
        assert_eq!(envelope.decode::<Order>().unwrap().number, number);
    }
    let mut batch = wrapped(BATCH, "native-batch-1", 0);
    batch["message"]["data"] = json!(STANDARD.encode(br#"[{"number":17},{"number":18}]"#));
    store.set_capacity("tenant-b", 2).await.unwrap();
    assert_eq!(
        post(0, &token_b)
            .json(&batch)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let batch_jobs = || {
        sqlx::query_as::<_, (Uuid, Vec<u8>, String)>(
        "SELECT message_id,envelope,partition_key FROM raddle_jobs WHERE destination='batch-orders' ORDER BY sequence",
    ).fetch_all(&pool)
    };
    assert!(batch_jobs().await.unwrap().is_empty(), "no partial custody");
    store.set_capacity("tenant-b", 3).await.unwrap();
    batch["deliveryAttempt"] = json!("7");
    assert_eq!(
        post(1, &token_b)
            .json(&batch)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let committed = batch_jobs().await.unwrap();
    assert_eq!(committed.len(), 2);
    assert_ne!(committed[0].0, committed[1].0);
    assert_eq!(committed[0].2, committed[1].2);
    for (row, number) in committed.iter().zip([17, 18]) {
        let envelope = Envelope::from_slice(&row.1, Default::default()).unwrap();
        assert_eq!(envelope.id(), row.0);
        assert_eq!(envelope.decode::<Order>().unwrap().number, number);
    }
    batch["deliveryAttempt"] = json!(15);
    assert_eq!(
        post(0, &token_b)
            .json(&batch)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(batch_jobs().await.unwrap(), committed);
    assert_eq!(*batch_attempts.lock().unwrap(), [Some(1), Some(7)]);
    batch["message"]["data"] = json!(STANDARD.encode(br#"[{"number":17},{"number":19}]"#));
    assert_eq!(
        post(0, &token_b)
            .json(&batch)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    println!(
        "one push batch: partial staging rolled back on quota, attempt 7 committed ordered jobs, attempt 15 reused HTTP receipt, changed content conflicted"
    );
    assert_eq!(
        client
            .get(format!("{}/healthy", addresses[0]))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "ok"
    );
    for (stop, server) in servers {
        stop.send(()).unwrap();
        tokio::time::timeout(WAIT, server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    pool.close().await;
}
