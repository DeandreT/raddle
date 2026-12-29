//! Real mounted broker requests and independent committed readbacks.
#![allow(clippy::unwrap_used)]

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, Request},
};
use raddle::wire::WireMessage;
use raddle_axum::{
    ApiError, Permission, Principal,
    push::{Delivery, Disposition, PUSH_PATH, PushItem, PushReceiver},
};
use raddle_postgres::Store;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Notify, oneshot},
};
use tower::ServiceExt;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Order(String);
impl WireMessage for Order {
    const NAME: &'static str = "orders.push";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Revision(String);
impl WireMessage for Revision {
    const NAME: &'static str = Order::NAME;
    const VERSION: u32 = 2;
}

#[derive(Deserialize)]
struct Original {
    id: Uuid,
    attempt: u32,
    contract: String,
    version: u32,
    payload: String,
}

fn map(body: &[u8]) -> Result<Vec<PushItem>, ApiError> {
    if body == b"mapper-error" {
        return Err(ApiError::invalid());
    }
    Ok(serde_json::from_slice::<Vec<Original>>(body)
        .unwrap_or_default()
        .into_iter()
        .map(|o| PushItem {
            id: o.id,
            attempt: o.attempt,
            contract: o.contract,
            version: o.version,
            payload: o.payload.into_bytes(),
        })
        .collect())
}

fn original(id: Uuid, attempt: u32, value: &str) -> Value {
    json!({"id":id,"attempt":attempt,"contract":Order::NAME,"version":1,"payload":json!(value).to_string(),"tenant":"forged","destination":"other","reply":"forged"})
}

#[tokio::test]
async fn mounted_push_authorizes_and_checks_the_whole_batch_before_claiming() {
    let pool = PgPool::connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
    pool.close().await;
    let mut receiver = PushReceiver::new("orders", Store::new(pool), Duration::from_secs(60), map)
        .unwrap()
        .require_authorization(|headers: &HeaderMap| {
            assert!(headers.get("tenant").is_none());
            Principal::try_new("a", "broker", [Permission::Invoke])
        });
    receiver
        .register::<Order>(|_, _| Box::pin(async { Ok(Disposition::Handled.into()) }))
        .unwrap();
    let app = receiver.build().unwrap();
    let id = Uuid::new_v4();
    let batch = json!([original(id, 1, "first"), original(id, 2, "changed")]);
    // Any attempt to claim the first member would hit the closed pool and return 500.
    for (authorized, expected) in [(false, 401), (true, 422)] {
        let mut request = Request::post(PUSH_PATH).header("tenant", "forged");
        if authorized {
            request = request.header("authorization", "Bearer a");
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::from(batch.to_string())).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
    }
}

#[tokio::test]
async fn mounted_push_distinguishes_oversize_and_interrupted_bodies_before_mapping() {
    let pool = PgPool::connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
    pool.close().await;
    let mapped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let marker = mapped.clone();
    let mut receiver = PushReceiver::new(
        "orders",
        Store::new(pool),
        Duration::from_secs(60),
        move |bytes| {
            marker.store(true, std::sync::atomic::Ordering::SeqCst);
            map(bytes)
        },
    )
    .unwrap()
    .require_authorization(|_: &HeaderMap| Principal::try_new("a", "broker", [Permission::Invoke]));
    receiver
        .register::<Order>(|_, _| Box::pin(async { Ok(Disposition::Handled.into()) }))
        .unwrap();
    let app = receiver.build().unwrap();
    let prefix = json!([original(Uuid::new_v4(), 1, "last")]).to_string();
    let interrupted = Body::from_stream(futures_util::stream::iter([
        Ok(Bytes::from(prefix)),
        Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
    ]));
    for (body, expected) in [
        (interrupted, 500),
        (Body::from(vec![0u8; 1024 * 1024 + 1]), 413),
    ] {
        let request = Request::post(PUSH_PATH)
            .header("authorization", "Bearer a")
            .body(body)
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            expected
        );
        assert!(!mapped.load(std::sync::atomic::Ordering::SeqCst));
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn mounted_push_orders_claims_inline_outgoing_and_whole_request_redelivery(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE work(tenant text, original uuid, attempt int, PRIMARY KEY(tenant,original))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let make =
        || PushReceiver::new("orders", store.clone(), Duration::from_secs(600), map).unwrap();
    let mut unconfigured = make();
    unconfigured
        .register::<Order>(|_, _| Box::pin(async { Ok(Disposition::Handled.into()) }))
        .unwrap();
    assert!(unconfigured.build().is_err());
    let mut ingress = make().require_authorization(|h: &HeaderMap| {
        assert!(h.get("tenant").is_none());
        match h["authorization"].to_str().unwrap() {
            "Bearer a" => Principal::try_new("a", "broker", [Permission::Invoke]),
            "Bearer b" => Principal::try_new("b", "broker", [Permission::Invoke]),
            "Bearer reader" => Principal::try_new("a", "broker", [Permission::Inspect]),
            _ => Err(ApiError::unauthorized()),
        }
    });
    let calls = Arc::new(Mutex::new(Vec::new()));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let sent = Arc::new(Mutex::new(Vec::new()));
    let (log, started, gate, notifications) = (
        calls.clone(),
        entered.clone(),
        release.clone(),
        sent.clone(),
    );
    ingress
        .register::<Order>(move |delivery, scope| {
            let Delivery {
                principal,
                id,
                attempt,
                message: Order(action),
            } = delivery;
            assert_eq!(principal.subject(), "broker");
            let tenant = principal.tenant().to_owned();
            log.lock().unwrap().push((tenant.clone(), id, attempt));
            let (started, gate, notifications) =
                (started.clone(), gate.clone(), notifications.clone());
            Box::pin(async move {
                sqlx::query("INSERT INTO work VALUES($1,$2,$3)")
                    .bind(&tenant)
                    .bind(id)
                    .bind(attempt as i32)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                if action == "gate" && tenant == "a" {
                    // Model a handler outliving the original claim deadline without sleeping.
                    let changed = sqlx::query(
                        "UPDATE raddle_http_responses SET expires_at=clock_timestamp() - interval '1 second'
                         WHERE key=$1 AND status IS NULL",
                    )
                    .bind(id.to_string())
                    .execute(scope.connection())
                    .await
                    .unwrap();
                    assert_eq!(changed.rows_affected(), 1);
                }
                Ok(match action.as_str() {
                    "error" => return Err(ApiError::invalid()),
                    "retry" => Disposition::Retry.into(),
                    "settled" => {
                        Disposition::HandledError.with_outgoing(async { Err(ApiError::invalid()) })
                    }
                    "discard" => Disposition::Discarded.into(),
                    "dlq" => Disposition::DeadLettered.with_outgoing(async move {
                        notifications.lock().unwrap().push(id);
                        Err(ApiError::invalid())
                    }),
                    _ => Disposition::Handled.with_outgoing(async move {
                        if action == "gate" && tenant == "a" {
                            started.notify_one();
                            gate.notified().await;
                        }
                        if action == "fail" && attempt == 1 {
                            return Err(ApiError::invalid());
                        }
                        notifications.lock().unwrap().push(id);
                        Ok(())
                    }),
                })
            })
        })
        .unwrap();
    let revisions = Arc::new(Mutex::new(Vec::new()));
    let recorded = revisions.clone();
    ingress
        .register::<Revision>(move |d, _| {
            recorded
                .lock()
                .unwrap()
                .push((d.id, d.message.0, d.attempt));
            Box::pin(async { Ok(Disposition::Handled.into()) })
        })
        .unwrap();
    let mut anonymous = make()
        .allow_anonymous(Principal::try_new("fixed", "proxy", [Permission::Invoke]).unwrap())
        .unwrap();
    anonymous
        .register::<Order>(|d, _| {
            Box::pin(async move {
                assert_eq!(
                    (d.principal.tenant(), d.principal.subject()),
                    ("fixed", "proxy")
                );
                Ok(Disposition::Handled.into())
            })
        })
        .unwrap();
    let app = ingress
        .build()
        .unwrap()
        .nest("/proxy", anonymous.build().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let root = format!("http://{}", listener.local_addr().unwrap());
    let (stop, done) = oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = done.await;
            })
            .await
            .unwrap()
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(9))
        .build()
        .unwrap();
    let post = |token: &str, body: Value| {
        client
            .post(format!("{root}{PUSH_PATH}"))
            .bearer_auth(token)
            .header("tenant", "forged")
            .json(&body)
    };
    let (a, b, c) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let batch = |attempt| {
        json!([
            original(a, attempt, "gate"),
            original(b, attempt, "fail"),
            original(c, attempt, "last")
        ])
    };
    assert_eq!(
        post("unknown", batch(1)).send().await.unwrap().status(),
        401
    );
    assert_eq!(post("reader", batch(1)).send().await.unwrap().status(), 403);
    for (body, status) in [("[]", 400), ("bad", 400), ("mapper-error", 500)] {
        assert_eq!(
            post("a", Value::Null)
                .body(body)
                .send()
                .await
                .unwrap()
                .status(),
            status
        );
    }
    for (field, value) in [
        ("contract", json!("not.allowed")),
        ("version", json!(3)),
        ("id", json!(Uuid::nil())),
        ("payload", json!("42")),
        ("attempt", json!(0)),
    ] {
        let mut invalid = batch(1);
        invalid[2][field] = value;
        assert_eq!(post("a", invalid).send().await.unwrap().status(), 400);
    }
    let mut conflict = batch(1);
    conflict[2]["id"] = json!(a);
    assert_eq!(post("a", conflict).send().await.unwrap().status(), 422);
    let too_many = vec![original(a, 1, "gate"); 129];
    assert_eq!(
        post("a", json!(too_many)).send().await.unwrap().status(),
        400
    );
    assert!(calls.lock().unwrap().is_empty());
    let count = || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM work")
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let answers = || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_http_responses WHERE status=200")
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let request = tokio::spawn(post("a", batch(1)).send());
    tokio::time::timeout(Duration::from_secs(4), entered.notified())
        .await
        .unwrap();
    assert_eq!(post("a", batch(2)).send().await.unwrap().status(), 500);
    assert_eq!((count().await, answers().await), (0, 0));
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert!(!request.is_finished());
    assert_eq!(
        post("b", json!([original(a, 1, "gate")]))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let earliest_expiry: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT clock_timestamp() + interval '600 seconds'")
            .fetch_one(&pool)
            .await
            .unwrap();
    release.notify_one();
    assert_eq!(request.await.unwrap().unwrap().status(), 500);
    assert_eq!((count().await, answers().await), (2, 2));
    let expiry: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT r.expires_at FROM raddle_http_responses r
         JOIN work w ON r.key=w.original::text AND r.xmin=w.xmin
         WHERE w.tenant='a' AND w.original=$1 AND r.status=200",
    )
    .bind(a)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(expiry >= earliest_expiry);
    assert_eq!(
        store
            .prune_http_responses(chrono::Utc::now(), 1)
            .await
            .unwrap(),
        0
    );
    assert_eq!(post("a", batch(2)).send().await.unwrap().status(), 200);
    assert_eq!(post("a", batch(3)).send().await.unwrap().status(), 200);
    assert_eq!(
        post("a", json!([original(a, 4, "changed")]))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(
        *calls.lock().unwrap(),
        vec![
            ("a".into(), a, 1),
            ("b".into(), a, 1),
            ("a".into(), b, 1),
            ("a".into(), b, 2),
            ("a".into(), c, 2)
        ]
    );
    assert_eq!(*sent.lock().unwrap(), vec![a, a, b, c]);
    assert_eq!((count().await, answers().await), (4, 4));
    // Table writes and receipts have the same committed transaction for each
    // original, but not a single shared transaction for the whole request.
    let transactions: (i64, i64) = sqlx::query_as(
        "SELECT count(*), count(DISTINCT w.xmin::text) FROM work w
         JOIN raddle_http_responses r ON r.key=w.original::text AND r.xmin=w.xmin WHERE r.status=200",
    )
    .fetch_one(&pool).await.unwrap();
    assert_eq!(transactions, (4, 4));
    let (d, e, f) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    for attempt in [1, 2] {
        let terminal = json!([original(d, attempt, "discard"), original(e, attempt, "dlq")]);
        assert_eq!(post("a", terminal).send().await.unwrap().status(), 200);
        assert_eq!(
            post("a", json!([original(f, attempt, "retry")]))
                .send()
                .await
                .unwrap()
                .status(),
            500
        );
    }
    assert_eq!(
        &calls.lock().unwrap()[5..],
        &[
            ("a".into(), d, 1),
            ("a".into(), e, 1),
            ("a".into(), f, 1),
            ("a".into(), f, 2)
        ]
    );
    assert_eq!(&sent.lock().unwrap()[4..], &[e]);
    assert_eq!((count().await, answers().await), (6, 6));
    let failed = Uuid::new_v4();
    assert_eq!(
        post("a", json!([original(failed, 1, "error")]))
            .send()
            .await
            .unwrap()
            .status(),
        500
    );
    assert_eq!((count().await, answers().await), (6, 6));
    let (handled, revision) = (Uuid::new_v4(), Uuid::new_v4());
    let version_two = |id, attempt| {
        let mut item = original(id, attempt, "last");
        item["version"] = json!(2);
        item
    };
    assert_eq!(
        post("a", json!([version_two(c, 3)]))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    for attempt in [1, 3] {
        let mixed = json!([
            original(handled, attempt, "settled"),
            version_two(revision, attempt),
            version_two(revision, attempt + 1)
        ]);
        assert_eq!(post("a", mixed).send().await.unwrap().status(), 200);
    }
    assert_eq!(
        *revisions.lock().unwrap(),
        vec![(revision, "last".to_owned(), 1)]
    );
    assert_eq!((count().await, answers().await), (7, 8));
    // Expiry alone is not permission to dispatch again.
    sqlx::query("UPDATE raddle_http_responses SET expires_at=now() WHERE key=$1")
        .bind(revision.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let redelivery = || post("a", json!([version_two(revision, 5)]));
    assert_eq!(redelivery().send().await.unwrap().status(), 200);
    assert_eq!(revisions.lock().unwrap().len(), 1);
    assert_eq!(
        store
            .prune_http_responses(chrono::Utc::now(), 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(redelivery().send().await.unwrap().status(), 200);
    assert_eq!(revisions.lock().unwrap().last().unwrap().2, 5);
    assert_eq!(
        client
            .post(format!("{root}/proxy{PUSH_PATH}"))
            .json(&json!([original(a, 1, "gate")]))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    stop.send(()).unwrap();
    task.await.unwrap();
}
