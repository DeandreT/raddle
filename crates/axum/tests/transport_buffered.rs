//! Ordinary bus publication through host-owned, real HTTP envelope batches.
#![cfg(all(feature = "transport-client", feature = "transport-messaging"))]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, Version, header};
use axum::middleware::{self, Next};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::TransportError;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_axum::transport::{
    BATCH_CONTENT_TYPE, BatchEndpoint, BatchIngress, BatchQueue, BufferedBatchSettings,
    TransportClient,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_host::Host;
use raddle_messaging::{BusBuilder, BusError, MessageContext, TrustedOrigin};
use raddle_postgres::{RetryPolicy, Store, Worker};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(60);
const QUEUE: &str = "orders";
const ALIAS: &str = "peer-orders";
const TENANT: &str = "fixture-tenant";
const SUBJECT: &str = "fixture-publisher";

#[derive(Serialize, Deserialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.buffered-http-order";
    const VERSION: u32 = 1;
}

fn context(envelope: &Envelope, tenant: &str) -> MessageContext {
    let origin = TrustedOrigin::authenticated(tenant, "sending-app", None).unwrap();
    MessageContext::new(origin, envelope.clone(), Utc::now())
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    if headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        != Some("Bearer fixture")
    {
        return Err(ApiError::unauthorized());
    }
    Principal::try_new(TENANT, SUBJECT, [Permission::Invoke])
}

#[sqlx::test(migrations = false)]
#[ignore = "requires DATABASE_URL for a disposable local PostgreSQL cluster"]
async fn host_groups_bus_dispatches_and_confirms_each_original_before_handling(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE handled_orders (message_id uuid PRIMARY KEY, tenant text, amount integer)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>(QUEUE, Codecs::default(), |Order(amount), scope| {
            Box::pin(async move {
                let envelope = scope.envelope().unwrap().unwrap();
                sqlx::query("INSERT INTO handled_orders VALUES ($1, $2, $3)")
                    .bind(envelope.id())
                    .bind(scope.tenant().unwrap().to_owned())
                    .bind(amount)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();

    let mut queue = BatchQueue::new(store, |principal| {
        principal.tenant() == TENANT && principal.subject() == SUBJECT
    });
    queue.allow::<Order>().unwrap();
    let mut ingress = BatchIngress::new(authenticate)
        .with_limits(2, WAIT)
        .unwrap();
    ingress.queue(QUEUE, queue).unwrap();
    let (observed, mut posts) = mpsc::channel(5);
    let router =
        ingress
            .build()
            .unwrap()
            .layer(middleware::from_fn(move |request: Request, next: Next| {
                let observed = observed.clone();
                async move {
                    assert_eq!(request.method(), axum::http::Method::POST);
                    assert_eq!(request.uri().path(), "/_raddle/batch/orders");
                    assert_eq!(request.version(), Version::HTTP_11);
                    assert_eq!(request.headers()[header::CONTENT_TYPE], BATCH_CONTENT_TYPE);
                    let response = next.run(request).await;
                    observed.try_send(response.status()).unwrap();
                    response
                }
            }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (stop_http, stopped) = oneshot::channel();
    let http_task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    let client = TransportClient::new(
        [(
            ALIAS.into(),
            BatchEndpoint::new(&origin, QUEUE, "fixture", TENANT).unwrap(),
        )],
        WAIT,
    )
    .unwrap();
    let (buffered, runner) = client
        .buffered(
            ALIAS,
            BufferedBatchSettings {
                capacity: 4,
                max_members: 2,
                linger: Duration::from_millis(10),
            },
        )
        .unwrap();
    let mut host = Host::new(WAIT).unwrap();
    runner.attach(&mut host, "http-outgoing").unwrap();
    let stop_host = host.handle();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote(ALIAS, buffered).unwrap();
    builder.route::<Order>(ALIAS).unwrap();
    let bus = builder.build();

    let order = |value| {
        Envelope::encode(&Order(value))
            .unwrap()
            .with_header("tenant".into(), "untrusted".into())
            .unwrap()
            .with_header("queue".into(), "unconfigured".into())
            .unwrap()
    };
    let first = order(11);
    let second = order(22);
    let sibling = order(33);
    let retry = order(44);
    // Simulate an inbox failure at commit after the receiver staged a valid
    // envelope. The trigger applies only to this exact fixture identity.
    sqlx::raw_sql(&format!(
        "CREATE FUNCTION fixture_fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'fixture commit unavailable'; END; $$;
         CREATE CONSTRAINT TRIGGER fixture_inbox_unavailable AFTER INSERT ON raddle_jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
         WHEN (NEW.message_id = '{}') EXECUTE FUNCTION fixture_fail_commit();",
        retry.id()
    ))
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        bus.dispatch(context(&first, "wrong-tenant"), true).await,
        Err(BusError::Transport(TransportError::Rejected))
    ));

    // Admit four independent bus sends before the host can read the queue.
    // None is confirmed merely because it is in the sender's local buffer.
    let first_send = bus.dispatch(context(&first, TENANT), true);
    let second_send = bus.dispatch(context(&second, TENANT), true);
    let retry_send = bus.dispatch(context(&retry, TENANT), true);
    let sibling_send = bus.dispatch(context(&sibling, TENANT), true);
    tokio::pin!(first_send, second_send, retry_send, sibling_send);
    assert!(futures_util::poll!(&mut first_send).is_pending());
    assert!(futures_util::poll!(&mut second_send).is_pending());
    assert!(futures_util::poll!(&mut retry_send).is_pending());
    assert!(futures_util::poll!(&mut sibling_send).is_pending());
    assert!(matches!(
        bus.send(
            &Order(55),
            TrustedOrigin::authenticated(TENANT, "sending-app", None).unwrap()
        )
        .await,
        Err(BusError::Transport(TransportError::Transient))
    ));
    assert!(posts.try_recv().is_err());
    let host_task = tokio::spawn(host.run());
    let (first_result, second_result, retry_result, sibling_result) =
        tokio::join!(first_send, second_send, retry_send, sibling_send);
    assert!(first_result.is_ok() && second_result.is_ok() && sibling_result.is_ok());
    assert!(matches!(
        retry_result,
        Err(BusError::Transport(TransportError::Transient))
    ));
    assert_eq!(posts.try_recv().unwrap(), StatusCode::OK);
    assert_eq!(posts.try_recv().unwrap(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(posts.try_recv().is_err(), "one POST per two members");
    println!("two HTTP/1.1 batches: 200 for two originals, 503 for one unconfirmed original");

    // No handler has run when the sender observes those custody receipts.
    let custody: Vec<(Uuid, String, String, String)> = sqlx::query_as(
        "SELECT message_id, tenant, source, destination FROM raddle_jobs ORDER BY sequence",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        custody,
        [&first, &second, &sibling].map(|item| (
            item.id(),
            TENANT.into(),
            SUBJECT.into(),
            QUEUE.into()
        ))
    );
    let handled = || {
        sqlx::query_as::<_, (Uuid, String, i32)>(
            "SELECT message_id, tenant, amount FROM handled_orders ORDER BY amount",
        )
        .fetch_all(&pool)
    };
    assert!(handled().await.unwrap().is_empty());
    println!("three committed custody records for the verified tenant; no handler effects yet");
    sqlx::query("DROP TRIGGER fixture_inbox_unavailable ON raddle_jobs")
        .execute(&pool)
        .await
        .unwrap();
    bus.dispatch(context(&retry, TENANT), true).await.unwrap();
    assert_eq!(posts.try_recv().unwrap(), StatusCode::OK);
    assert!(
        posts.try_recv().is_err(),
        "partial batch flushes after linger"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, worker.run_once(4))
            .await
            .unwrap()
            .unwrap(),
        4
    );
    assert_eq!(
        handled().await.unwrap(),
        [
            (first.id(), TENANT.into(), 11),
            (second.id(), TENANT.into(), 22),
            (sibling.id(), TENANT.into(), 33),
            (retry.id(), TENANT.into(), 44),
        ]
    );
    println!("one original retried after recovery; four typed handler effects with original IDs");
    stop_host.shutdown();
    stop_http.send(()).unwrap();
    tokio::time::timeout(WAIT, host_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, http_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
}
