use chrono::Utc;
use raddle::wire::Codecs;
use raddle_postgres::{Delivery, DeliveryKind, RetryPolicy, Store, Worker};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use super::*;

const DESTINATION: &str = "redis-durable-fallback";

#[tokio::test]
#[ignore = "requires owned Redis Streams and PostgreSQL fixtures"]
async fn hosted_native_retry_preserves_original_until_inbox_fallback_commits() {
    let socket = std::env::var("RADDLE_REDIS_TEST_PG_SOCKET").unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .username(&std::env::var("USER").unwrap())
                .database("postgres"),
        )
        .await
        .unwrap();
    let (publisher, listener, observer) = fixture().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE redis_effect (message uuid PRIMARY KEY, tenant text, value smallint)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle(DESTINATION, Codecs::default(), |order: Order, scope| {
            Box::pin(async move {
                let message = scope.envelope().unwrap().unwrap().id();
                let tenant = scope.tenant().unwrap().to_owned();
                sqlx::query("INSERT INTO redis_effect VALUES ($1, $2, $3)")
                    .bind(message)
                    .bind(tenant)
                    .bind(i16::from(order.0))
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();

    let (events, mut reports) = mpsc::channel(4);
    let allow_ack = Arc::new(Semaphore::new(0));
    let settlement = Arc::clone(&allow_ack);
    let mut host = Host::new(WAIT).unwrap();
    listener
        .native_ack(settings())
        .unwrap()
        .attach(&mut host, "orders-retry-inbox", move |message| {
            let store = store.clone();
            let events = events.clone();
            let settlement = Arc::clone(&settlement);
            async move {
                assert_eq!(message.source, binding());
                let id = message.envelope.id();
                let report = (message.attempt, message.entry_id.clone(), id);
                if message.attempt == 1 {
                    events.try_send(report).unwrap();
                    return NativeDisposition::Retry;
                }
                assert!(matches!(message.attempt, 2 | 3));
                let mut scope = store.begin().await.unwrap();
                let job = Delivery::new(DeliveryKind::Local, DESTINATION, Utc::now());
                assert_eq!(
                    scope
                        .stage_idempotent(
                            &message.source.endpoint,
                            &message.source.tenant,
                            &message.entry_id,
                            &message.envelope,
                            &[job],
                        )
                        .await
                        .unwrap(),
                    id
                );
                if message.attempt == 2 {
                    scope.rollback().await.unwrap();
                    events.try_send(report).unwrap();
                    return NativeDisposition::Retry;
                }
                scope.commit(Utc::now()).await.unwrap();
                events.try_send(report).unwrap();
                settlement.acquire().await.unwrap().forget();
                NativeDisposition::Complete
            }
        })
        .unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let envelope = Envelope::encode(&Order(5))
        .unwrap()
        .with_header("tenant-id".into(), "untrusted".into())
        .unwrap();
    let original_id = envelope.id();
    let entry = publisher.send(STREAM, &envelope).await.unwrap().id;
    for attempt in [1, 2, 3] {
        let report = timeout(WAIT, reports.recv()).await.unwrap().unwrap();
        assert_eq!(report, (attempt, entry.clone(), original_id));
        wait_pending(&observer, std::slice::from_ref(&entry)).await;
        if attempt < 3 {
            assert_eq!(worker.run_once(1).await.unwrap(), 0);
        }
    }
    let receipt: Uuid = sqlx::query_scalar(
        "SELECT message_id FROM raddle_idempotency WHERE tenant = $1 AND source = $2 AND key = $3",
    )
    .bind(TENANT)
    .bind(STREAM)
    .bind(&entry)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(receipt, original_id);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM redis_effect")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    allow_ack.add_permits(1);
    wait_pending(&observer, &[]).await;
    stop.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();

    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(worker.run_once(1).await.unwrap(), 0);
    let effects = sqlx::query_as::<_, (Uuid, String, i16)>("SELECT * FROM redis_effect")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [(original_id, TENANT.into(), 5)]);
    drop(worker);
    pool.close().await;
    println!(
        "native Retry and rolled-back fallback preserved one Redis original; PostgreSQL commit preceded XACK and the registered worker committed one effect"
    );
}
