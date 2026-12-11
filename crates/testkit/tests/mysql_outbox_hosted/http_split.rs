use std::{collections::BTreeMap, time::Duration};

use axum::{
    body::{Body, to_bytes},
    extract::Request,
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::Response,
};
use chrono::{NaiveDateTime, TimeDelta};
use raddle::wire::Codecs;
use raddle_axum::{
    ApiError, Permission, Principal,
    transport::{
        BatchEndpoint, BatchIngress, BatchQueue, BatchReceipt, IdentifiedBatchReceipts,
        TransportClient,
    },
};
use raddle_mysql::{
    durable::{NativeDeliveryState, Outcome as NativeOutcome},
    outbox::{self, Outcome},
};
use raddle_postgres::{
    HandlerFailure as PgFailure, RetryPolicy, Store as PgStore, Worker as PgWorker,
};
use raddle_testkit::checkpoint;
use sqlx::{PgPool, mysql::MySqlPoolOptions};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    time::{sleep, timeout},
};

use super::{
    Envelope, MySqlPool, Order, Store, Uuid, WAIT, create_effects, database, quantity, worker,
};

const TENANT: &str = "http-split-tenant";
const DESTINATION: &str = "orders";
const CALLER: &str = "http-split-caller";
const TOKEN: &str = "fixture-mariadb-http";
type Staged = BTreeMap<Uuid, (String, Vec<u8>, NaiveDateTime)>;
type PgJob = (Uuid, String, String, String, String, Vec<u8>);

async fn staged(pool: &MySqlPool) -> Staged {
    let rows: Vec<(Uuid, String, Vec<u8>, NaiveDateTime)> = sqlx::query_as(
        "SELECT envelope_id, CAST(delivery AS CHAR), envelope, ready_at
         FROM raddle_mysql_outbox WHERE tenant=? AND destination=?",
    )
    .bind(TENANT.as_bytes())
    .bind(DESTINATION.as_bytes())
    .fetch_all(pool)
    .await
    .unwrap();
    rows.into_iter()
        .map(|(id, delivery, envelope, at)| (id, (delivery, envelope, at)))
        .collect()
}

async fn pg_jobs(pool: &PgPool) -> Vec<PgJob> {
    sqlx::query_as(
        "SELECT message_id, source, tenant, destination, status, envelope
         FROM raddle_jobs ORDER BY sequence",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    if headers
        .get(header::AUTHORIZATION)
        .and_then(|header| header.to_str().ok())
        != Some("Bearer fixture-mariadb-http")
    {
        return Err(ApiError::unauthorized());
    }
    Principal::try_new(TENANT, CALLER, [Permission::Invoke])
}

#[tokio::test]
#[ignore = "requires task-owned MariaDB 13.1.2 and PostgreSQL 18.7 Unix sockets"]
async fn scheduled_native_and_confirmed_http_outbox_keep_separate_custody() {
    let observer = database().await;
    let sender = MySqlPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET SESSION time_zone = '+05:30'")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(observer.connect_options().as_ref().clone())
        .await
        .unwrap();
    let offset: i64 = sqlx::query_scalar("SELECT TIMESTAMPDIFF(MINUTE, UTC_TIMESTAMP(), NOW())")
        .fetch_one(&sender)
        .await
        .unwrap();
    assert_eq!(offset, 330);
    let store = Store::new(sender.clone());
    store.migrate().await.unwrap();
    create_effects(&observer).await;
    let queue = store.native_queue(TENANT, DESTINATION).unwrap();
    queue.provision().await.unwrap();

    let pg_url = std::env::var("DATABASE_URL").unwrap();
    let pg = PgPool::connect(&pg_url).await.unwrap();
    let pg_delivery = PgPool::connect(&pg_url).await.unwrap();
    let expected_database: bool = sqlx::query_scalar(
        "SELECT inet_server_addr() IS NULL AND current_setting('server_version_num') = '180007'",
    )
    .fetch_one(&pg)
    .await
    .unwrap();
    assert!(expected_database);
    let pg_store = PgStore::new(pg_delivery.clone());
    pg_store.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE http_split_effects (original UUID PRIMARY KEY, amount BIGINT NOT NULL)",
    )
    .execute(&pg)
    .await
    .unwrap();
    let pg_effects = || {
        sqlx::query_as::<_, (Uuid, i64)>("SELECT original, amount FROM http_split_effects")
            .fetch_all(&pg)
    };

    let mut inbox = BatchQueue::new(pg_store.clone(), |principal| {
        principal.tenant() == TENANT && principal.subject() == CALLER
    });
    inbox.allow::<Order>().unwrap();
    let mut ingress = BatchIngress::new(authenticate);
    ingress.queue(DESTINATION, inbox).unwrap();
    let (built_response, mut response_waiting) = checkpoint();
    let router =
        ingress
            .build()
            .unwrap()
            .layer(middleware::from_fn(move |request: Request, next: Next| {
                let built_response = built_response.clone();
                async move {
                    let (parts, body) = next.run(request).await.into_parts();
                    let bytes = to_bytes(body, 4096).await.unwrap();
                    let receipt =
                        serde_json::from_slice::<IdentifiedBatchReceipts>(&bytes).unwrap();
                    built_response.reach((parts.status, receipt)).await.unwrap();
                    Response::from_parts(parts, Body::from(bytes))
                }
            }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let http = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    let transport = TransportClient::new(
        [(
            DESTINATION.to_owned(),
            BatchEndpoint::new(&format!("http://{address}"), DESTINATION, TOKEN, TENANT).unwrap(),
        )],
        WAIT,
    )
    .unwrap();
    let publisher =
        outbox::Worker::try_new(store.clone(), transport, WAIT, Duration::from_secs(1)).unwrap();

    let now = sqlx::query_scalar::<_, NaiveDateTime>("SELECT UTC_TIMESTAMP(6)")
        .fetch_one(&observer)
        .await
        .unwrap()
        .and_utc();
    let due = now + TimeDelta::seconds(10);
    let later = now + TimeDelta::hours(1);
    let native = Envelope::with_identity(Uuid::new_v4(), now, &Order(11)).unwrap();
    let remote = Envelope::encode(&Order(22))
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap();
    let neighbor = Envelope::encode(&Order(33)).unwrap();
    let (native_id, remote_id, neighbor_id) = (native.id(), remote.id(), neighbor.id());
    let (native_bytes, remote_bytes, neighbor_bytes) = (
        native.to_vec().unwrap(),
        remote.to_vec().unwrap(),
        neighbor.to_vec().unwrap(),
    );
    let (scheduled, over_http) = (native.clone(), remote.clone());
    store
        .outbox_transaction::<_, outbox::Error, _>(TENANT, |mut scope| {
            Box::pin(async move {
                scope
                    .stage_native_at(DESTINATION, &scheduled, due - TimeDelta::nanoseconds(1))
                    .await?;
                scope.stage_native_at(DESTINATION, &neighbor, later).await?;
                scope.stage(DESTINATION, &over_http).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let before = staged(&observer).await;
    assert_eq!(before.len(), 3);
    assert_eq!(
        before[&native_id],
        ("native".into(), native_bytes, due.naive_utc())
    );
    assert_eq!(
        before[&neighbor_id],
        ("native".into(), neighbor_bytes, later.naive_utc())
    );
    assert_eq!(before[&remote_id].0, "remote");
    assert_eq!(before[&remote_id].1, remote_bytes);
    assert_eq!(queue.handoff_once().await.unwrap(), None);
    assert_eq!(queue.delivery_state(native_id).await.unwrap(), None);
    assert!(pg_jobs(&pg).await.is_empty());

    let publish = publisher.run_once_for(TENANT, DESTINATION);
    tokio::pin!(publish);
    let observation = tokio::select! {
        observed = timeout(WAIT, response_waiting.recv()) => observed.unwrap().unwrap(),
        result = &mut publish => panic!("publisher settled before HTTP acknowledgement: {result:?}"),
    };
    assert_eq!(observation.value().0, StatusCode::OK);
    assert_eq!(observation.value().1.members, [BatchReceipt::Accepted]);
    assert_eq!(observation.value().1.message_ids, [Some(remote_id)]);
    // Keep polling the sender as the independent SQL sessions read custody.
    tokio::select! {
        biased;
        result = &mut publish => panic!("publisher settled while HTTP acknowledgement was held: {result:?}"),
        () = async {
            assert_eq!(
                pg_jobs(&pg).await,
                [(
                    remote_id,
                    CALLER.into(),
                    TENANT.into(),
                    DESTINATION.into(),
                    "ready".into(),
                    remote_bytes.clone()
                )]
            );
            assert!(pg_effects().await.unwrap().is_empty());
            assert_eq!(staged(&observer).await, before);
            assert_eq!(quantity(&observer, TENANT, DESTINATION, native_id).await, None);
        } => {}
    }
    println!(
        "receiver committed {remote_id}; HTTP 200 held, three sender rows retained, no typed effect"
    );
    observation.release().unwrap();
    assert_eq!((&mut publish).await.unwrap(), Outcome::Accepted(remote_id));
    let mut remaining = before;
    remaining.remove(&remote_id);
    assert_eq!(staged(&observer).await, remaining);
    assert!(pg_effects().await.unwrap().is_empty());

    let remaining_micros = sqlx::query_scalar::<_, i64>(
        "SELECT GREATEST(TIMESTAMPDIFF(MICROSECOND, UTC_TIMESTAMP(6), ?), 0)",
    )
    .bind(due.naive_utc())
    .fetch_one(&observer)
    .await
    .unwrap();
    sleep(Duration::from_micros(
        u64::try_from(remaining_micros).unwrap(),
    ))
    .await;
    let released = sqlx::query_scalar::<_, NaiveDateTime>("SELECT UTC_TIMESTAMP(6)")
        .fetch_one(&observer)
        .await
        .unwrap();
    assert!(released >= due.naive_utc() && released < later.naive_utc());
    assert_eq!(queue.handoff_once().await.unwrap(), Some(native_id));
    assert_eq!(queue.admit_once().await.unwrap(), Some(native_id));
    let native_worker = worker(&queue, TENANT, DESTINATION, native, false);
    assert!(
        matches!(native_worker.run_once().await.unwrap(), NativeOutcome::Completed(id) if id == native_id)
    );
    assert_eq!(
        queue.delivery_state(native_id).await.unwrap(),
        Some(NativeDeliveryState::Completed)
    );
    assert_eq!(
        quantity(&observer, TENANT, DESTINATION, native_id).await,
        Some(11)
    );
    assert_eq!(
        quantity(&observer, TENANT, DESTINATION, neighbor_id).await,
        None
    );
    assert_eq!(queue.handoff_once().await.unwrap(), None);
    remaining.remove(&native_id);
    assert_eq!(staged(&observer).await, remaining);

    let mut pg_worker = PgWorker::new(pg_store, RetryPolicy::default());
    pg_worker
        .handle::<Order, _>(DESTINATION, Codecs::default(), move |order, scope| {
            let expected = remote_bytes.clone();
            Box::pin(async move {
                let envelope = scope.envelope().unwrap().unwrap();
                assert_eq!(envelope.id(), remote_id);
                assert_eq!(envelope.to_vec().unwrap(), expected);
                assert_eq!(scope.tenant(), Some(TENANT));
                sqlx::query("INSERT INTO http_split_effects VALUES ($1, $2)")
                    .bind(remote_id)
                    .bind(i64::from(order.0))
                    .execute(scope.connection())
                    .await
                    .map_err(|_| PgFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(pg_worker.run_once(1).await.unwrap(), 1);
    assert_eq!(pg_worker.run_once(1).await.unwrap(), 0);
    assert_eq!(pg_effects().await.unwrap(), [(remote_id, 22)]);
    assert_eq!(pg_jobs(&pg).await[0].4, "completed");
    println!(
        "confirmed sender row {remote_id} removed before its worker; native original {native_id} due {due}, handed off after database UTC {released}; deferred neighbor {neighbor_id} intact"
    );
    stop.send(()).unwrap();
    timeout(WAIT, http).await.unwrap().unwrap().unwrap();
    drop(TcpListener::bind(address).await.unwrap());
    sender.close().await;
    observer.close().await;
    pg_delivery.close().await;
    pg.close().await;
}
