//! Native HTTP batch transport with actual PostgreSQL receipts over loopback.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use axum::Router;
use axum::http::{HeaderMap, StatusCode, header};
use axum::routing::get;
use futures_util::stream;
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::transport::{
    BATCH_CONTENT_TYPE, BatchIngress, BatchQueue, BatchReceipt, BatchReceipts, MAX_BATCH_BYTES,
    encode_batch,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_postgres::Store;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

const WAIT: Duration = Duration::from_secs(10);

#[cfg(feature = "transport-client")]
#[tokio::test]
async fn malformed_or_wrong_id_receipts_never_confirm_custody() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Json;
    use axum::routing::post;
    use raddle_axum::transport::{BatchEndpoint, IdentifiedBatchReceipts, TransportClient};

    let suspect = command(90);
    let wrong = command(91).id();
    let calls = Arc::new(AtomicUsize::new(0));
    let capture = Arc::clone(&calls);
    let app = Router::new().route(
        "/_raddle/batch/orders",
        post(move || {
            let capture = Arc::clone(&capture);
            async move {
                capture.fetch_add(1, Ordering::SeqCst);
                Json(IdentifiedBatchReceipts {
                    members: vec![BatchReceipt::Accepted],
                    message_ids: vec![Some(wrong)],
                })
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    let sender = TransportClient::new(
        [(
            "orders".to_owned(),
            BatchEndpoint::new(&format!("http://{address}"), "orders", "orders", "tenant-a")
                .unwrap(),
        )],
        WAIT,
    )
    .unwrap();
    let report = sender.send_batch("orders", [&suspect]).await.unwrap();
    assert_eq!(report.members()[0].receipt(), BatchReceipt::Retry);
    assert_eq!(report.retryable().next().unwrap().id(), suspect.id());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    stop.send(()).unwrap();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[derive(Deserialize, Serialize)]
struct Command {
    value: u32,
}
impl WireMessage for Command {
    const NAME: &'static str = "example.batch-command";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Other;
impl WireMessage for Other {
    const NAME: &'static str = "example.unknown-command";
    const VERSION: u32 = 1;
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    assert!(headers.get("tenant-id").is_none());
    match headers
        .get(header::AUTHORIZATION)
        .and_then(|token| token.to_str().ok())
    {
        Some("Bearer orders") => {
            Principal::try_new("tenant-a", "ingress-orders", [Permission::Invoke])
        }
        Some("Bearer root") => Principal::try_new("tenant-b", "ingress-root", [Permission::Invoke]),
        Some("Bearer denied") => Principal::try_new("tenant-a", "denied", []),
        _ => Err(ApiError::unauthorized()),
    }
}

fn command(value: u32) -> Envelope {
    Envelope::encode(&Command { value })
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap()
}

fn member(body: &mut Vec<u8>, bytes: &[u8]) {
    body.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    body.extend_from_slice(bytes);
}

async fn pool() -> PgPool {
    PgPoolOptions::new()
        .max_connections(6)
        .connect_with(
            PgConnectOptions::new()
                .socket(std::env::var("RADDLE_HTTP_TEST_PG_SOCKET").unwrap())
                .username(&std::env::var("USER").unwrap())
                .database("postgres"),
        )
        .await
        .unwrap()
}

async fn jobs(pool: &PgPool) -> Vec<(String, String, String, i32)> {
    sqlx::query_as(
        "SELECT tenant, source, destination, (convert_from(envelope, 'UTF8')::jsonb->'payload'->>'value')::int
         FROM raddle_jobs ORDER BY tenant, destination, 4",
    )
    .fetch_all(pool).await.unwrap()
}

#[tokio::test]
#[ignore = "requires RADDLE_HTTP_TEST_PG_SOCKET for a disposable local PostgreSQL cluster"]
async fn authenticated_ordered_receipts_require_commit_and_allow_failed_only_retry() {
    let pool = pool().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    // A deferred trigger fails at COMMIT, after stage_received can return a job ID.
    sqlx::raw_sql(
        "CREATE FUNCTION fixture_refuse_commit() RETURNS TRIGGER LANGUAGE plpgsql AS $$
           BEGIN
             IF (convert_from(NEW.envelope, 'UTF8')::jsonb->'payload'->>'value')::int = 2 THEN
               RAISE EXCEPTION 'private fixture commit diagnostic';
             END IF;
             RETURN NEW;
           END;
         $$;
         CREATE CONSTRAINT TRIGGER fixture_commit_fails AFTER INSERT ON raddle_jobs
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_refuse_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut ingress = BatchIngress::new(authenticate)
        .with_limits(2, WAIT)
        .unwrap();
    let mut orders = BatchQueue::new(store.clone(), |identity| {
        identity.subject() == "ingress-orders"
    });
    orders.allow::<Command>().unwrap();
    let mut root = BatchQueue::new(store, |identity| identity.subject() == "ingress-root");
    root.allow::<Command>().unwrap();
    ingress
        .queue("orders", orders)
        .unwrap()
        .queue("root", root)
        .unwrap();
    let app = Router::new()
        .route("/existing", get(|| async { "healthy" }))
        .merge(ingress.build().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    let client = reqwest::Client::builder().timeout(WAIT).build().unwrap();
    let batch = |queue: &str, token: &str| {
        client
            .post(format!("http://{address}/_raddle/batch/{queue}"))
            .bearer_auth(token)
            .header(header::CONTENT_TYPE, BATCH_CONTENT_TYPE)
            .header("tenant-id", "untrusted-identity")
    };

    let first = command(1);
    let retry = command(2);
    let last = command(3);
    let mut body = Vec::new();
    member(&mut body, &first.to_vec().unwrap());
    member(&mut body, b"bad json in a valid frame");
    member(&mut body, &retry.to_vec().unwrap());
    member(
        &mut body,
        &Envelope::encode(&Other).unwrap().to_vec().unwrap(),
    );
    member(&mut body, &last.to_vec().unwrap());
    for (queue, token, status) in [
        ("orders", "no", StatusCode::UNAUTHORIZED),
        ("orders", "denied", StatusCode::FORBIDDEN),
        ("root", "orders", StatusCode::FORBIDDEN),
        ("missing", "orders", StatusCode::NOT_FOUND),
    ] {
        let reply = batch(queue, token).body(body.clone()).send().await.unwrap();
        assert_eq!(reply.status(), status);
    }
    let duplicate = batch("orders", "orders")
        .header(header::AUTHORIZATION, "Bearer root")
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate.status(), StatusCode::UNAUTHORIZED);
    assert!(jobs(&pool).await.is_empty());
    let unsupported = batch("orders", "orders")
        .header(header::CONTENT_ENCODING, "gzip")
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(unsupported.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let mut invalid_frame = body.clone();
    invalid_frame.extend_from_slice(&[0, 0]);
    let reply = batch("orders", "orders")
        .body(invalid_frame)
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::BAD_REQUEST);
    assert!(jobs(&pool).await.is_empty());
    let big = reqwest::Body::wrap_stream(stream::iter(
        (0..17).map(|_| Ok::<_, std::io::Error>(vec![0; MAX_BATCH_BYTES / 16])),
    ));
    let reply = batch("orders", "orders").body(big).send().await.unwrap();
    assert_eq!(reply.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert!(jobs(&pool).await.is_empty());

    let mut more_than_allowed = Vec::new();
    for _ in 0..=raddle_axum::transport::MAX_BATCH_MEMBERS {
        member(&mut more_than_allowed, b"");
    }
    let reply = batch("orders", "orders")
        .body(more_than_allowed)
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::BAD_REQUEST);
    assert!(jobs(&pool).await.is_empty());

    let reply = batch("orders", "orders").body(body).send().await.unwrap();
    assert_eq!(reply.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(reply.headers()[header::CACHE_CONTROL], "no-store");
    let text = reply.text().await.unwrap();
    assert!(!text.contains("private") && !text.contains("bad json"));
    assert_eq!(
        serde_json::from_str::<BatchReceipts>(&text)
            .unwrap()
            .members,
        [
            BatchReceipt::Accepted,
            BatchReceipt::Rejected,
            BatchReceipt::Retry,
            BatchReceipt::Rejected,
            BatchReceipt::Accepted,
        ]
    );
    let found = jobs(&pool).await;
    assert_eq!(found.iter().map(|row| row.3).collect::<Vec<_>>(), [1, 3]);
    assert!(
        found
            .iter()
            .all(|row| row.0 == "tenant-a" && row.1 == "ingress-orders" && row.2 == "orders")
    );
    let accepted_order: Vec<i32> = sqlx::query_scalar(
        "SELECT (convert_from(envelope, 'UTF8')::jsonb->'payload'->>'value')::int
         FROM raddle_jobs WHERE destination = 'orders' ORDER BY sequence",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(accepted_order, [1, 3]);

    #[cfg(feature = "transport-client")]
    let publisher_and_report = {
        use raddle_axum::transport::{BatchEndpoint, TransportClient};

        let sender = TransportClient::new(
            [(
                "orders".to_owned(),
                BatchEndpoint::new(&format!("http://{address}"), "orders", "orders", "tenant-a")
                    .unwrap(),
            )],
            WAIT,
        )
        .unwrap();
        let report = sender
            .send_batch("orders", [&first, &retry, &last])
            .await
            .unwrap();
        assert_eq!(
            report
                .members()
                .iter()
                .map(|item| (item.id(), item.receipt()))
                .collect::<Vec<_>>(),
            [
                (first.id(), BatchReceipt::Accepted),
                (retry.id(), BatchReceipt::Retry),
                (last.id(), BatchReceipt::Accepted)
            ]
        );
        assert_eq!(
            report.retryable().map(Envelope::id).collect::<Vec<_>>(),
            [retry.id()]
        );
        assert!(sender.send_batch("orders", [&first, &first]).await.is_err());
        (sender, report)
    };

    sqlx::query("DROP TRIGGER fixture_commit_fails ON raddle_jobs")
        .execute(&pool)
        .await
        .unwrap();
    // Retrying only the unconfirmed original member leaves confirmed siblings alone.
    #[cfg(not(feature = "transport-client"))]
    {
        let reply = batch("orders", "orders")
            .body(encode_batch(std::slice::from_ref(&retry)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        assert_eq!(
            reply.json::<BatchReceipts>().await.unwrap().members,
            [BatchReceipt::Accepted]
        );
    }
    #[cfg(feature = "transport-client")]
    {
        use raddle::transport::Transport;

        let (sender, report) = publisher_and_report;
        let corrected = sender
            .send_batch("orders", report.retryable())
            .await
            .unwrap();
        assert_eq!(corrected.members()[0].id(), retry.id());
        assert_eq!(corrected.members()[0].receipt(), BatchReceipt::Accepted);
        assert_eq!(corrected.retryable().count(), 0);
        sender
            .publish_scoped("orders", Some("tenant-a"), &retry)
            .await
            .unwrap();
    }
    let changed = retry
        .rebody(&Command { value: 20 }, Default::default())
        .unwrap();
    let reply = batch("orders", "orders")
        .body(encode_batch(&[first.clone(), changed]).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        reply.json::<BatchReceipts>().await.unwrap().members,
        [BatchReceipt::Accepted, BatchReceipt::Rejected]
    );
    assert_eq!(
        jobs(&pool)
            .await
            .iter()
            .map(|row| row.3)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    let reply = batch("root", "root")
        .body(encode_batch(&[first]).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let found = jobs(&pool).await;
    assert_eq!(found.len(), 4);
    assert_eq!(
        found.last().unwrap(),
        &("tenant-b".into(), "ingress-root".into(), "root".into(), 1)
    );
    assert_eq!(
        client
            .get(format!("http://{address}/existing"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "healthy"
    );

    stop.send(()).unwrap();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
}
