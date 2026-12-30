//! Broker DLX → caller-owned storage → a normal PostgreSQL worker.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use lapin::options::QueueDeclareOptions;
use lapin::types::{AMQPValue, FieldTable, LongString, ShortString};
use raddle::transport::Transport;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind, HandlerFailure, RetryPolicy, Store, Worker};
use raddle_rabbitmq::{Connection, HeldMessage, RecoveryOutcome, Requeue, Route};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const TENANT: &str = "configured-tenant";

#[derive(Deserialize, Serialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.rabbitmq-recovery";
    const VERSION: u32 = 1;
}

async fn persist(
    store: &Store,
    queue: &str,
    delivery: &HeldMessage,
) -> Result<(), Box<dyn std::error::Error>> {
    let (bytes, properties) = delivery.native()?;
    let envelope = delivery.decode()?;
    let headers = properties
        .headers()
        .as_ref()
        .ok_or("missing native DLX metadata")?;
    if !headers.inner().contains_key(&ShortString::from("x-death")) {
        return Err("missing broker x-death header".into());
    }
    let mut scope = store.begin().await?;
    let stored = sqlx::query(
        "INSERT INTO fixture_archive (tenant,source,message_id,body) VALUES ($1,$2,$3,$4)
         ON CONFLICT (tenant,source,message_id) DO UPDATE SET body=EXCLUDED.body
         WHERE fixture_archive.body=EXCLUDED.body",
    )
    .bind(TENANT)
    .bind(queue)
    .bind(envelope.id())
    .bind(bytes)
    .execute(scope.connection())
    .await?;
    if stored.rows_affected() != 1 {
        return Err("archive identity conflicts".into());
    }
    scope.commit(chrono::Utc::now()).await?;
    Ok(())
}

async fn replay(store: &Store, tenant: &str, queue: &str, id: Uuid) -> bool {
    let mut scope = store.begin().await.unwrap();
    let body: Option<Vec<u8>> = sqlx::query_scalar(
        "UPDATE fixture_archive SET replayed=true
         WHERE tenant=$1 AND source=$2 AND message_id=$3 AND NOT replayed RETURNING body",
    )
    .bind(tenant)
    .bind(queue)
    .bind(id)
    .fetch_optional(scope.connection())
    .await
    .unwrap();
    let Some(body) = body else {
        return false;
    };
    let envelope = Envelope::from_slice(&body, Default::default()).unwrap();
    let work = Delivery::new(DeliveryKind::Local, "replay", chrono::Utc::now());
    scope
        .stage_idempotent(
            "rabbitmq-recovery",
            tenant,
            &id.to_string(),
            &envelope,
            &[work],
        )
        .await
        .unwrap();
    scope.commit(chrono::Utc::now()).await.unwrap();
    true
}

#[tokio::test]
#[ignore = "requires disposable RabbitMQ and PostgreSQL fixtures"]
async fn recovery_reopens_after_uncertain_sink_and_replays_only_selected_custody() {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let socket = std::env::var("RADDLE_RABBITMQ_TEST_PG_SOCKET").unwrap();
    let pool = PgPoolOptions::new()
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .username(&std::env::var("USER").unwrap())
                .database("postgres"),
        )
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE fixture_archive (
            tenant text, source text, message_id uuid, body bytea NOT NULL,
            replayed boolean NOT NULL DEFAULT false,
            PRIMARY KEY (tenant,source,message_id)
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("CREATE TABLE recovery_effects (tenant text, order_number int)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>("replay", Codecs::default(), |Order(value), scope| {
            Box::pin(async move {
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                sqlx::query("INSERT INTO recovery_effects VALUES ($1,$2)")
                    .bind(tenant)
                    .bind(value)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();

    let connection = Connection::connect(&uri).await.unwrap();
    let admin = lapin::Connection::connect(&uri, lapin::ConnectionProperties::default())
        .await
        .unwrap();
    let operator = admin.create_channel().await.unwrap();
    let suffix = Uuid::new_v4();
    let source = format!("source-{suffix}");
    let dead = format!("dead-{suffix}");
    let durable = QueueDeclareOptions {
        durable: true,
        ..Default::default()
    };
    operator
        .queue_declare(dead.clone().into(), durable, FieldTable::default())
        .await
        .unwrap();
    let mut arguments = FieldTable::default();
    arguments.insert(
        "x-dead-letter-exchange".into(),
        AMQPValue::LongString(LongString::from("")),
    );
    arguments.insert(
        "x-dead-letter-routing-key".into(),
        AMQPValue::LongString(LongString::from(dead.clone())),
    );
    operator
        .queue_declare(source.clone().into(), durable, arguments)
        .await
        .unwrap();
    let original = Envelope::encode(&Order(17))
        .unwrap()
        .with_header("tenant-id".into(), "foreign".into())
        .unwrap();
    let publisher = connection
        .publisher([Route {
            alias: "work".into(),
            exchange: String::new(),
            routing_key: source.clone(),
        }])
        .await
        .unwrap();
    let mut incoming = connection.receiver(&source, 1).await.unwrap();
    publisher.publish("work", &original).await.unwrap();
    let mut failed = incoming.receive(WAIT).await.unwrap().unwrap();
    failed.reject(Requeue::No).await.unwrap();
    incoming.close().await.unwrap();
    publisher.close().await.unwrap();

    let mut recovery = connection.dead_letter_recovery(&dead, WAIT).await.unwrap();
    assert_eq!(
        recovery
            .recover_one(WAIT, async |received| {
                assert_eq!(received.decode().unwrap().id(), original.id());
                Err::<(), _>("fixture rollback")
            })
            .await
            .unwrap(),
        Some(RecoveryOutcome::SinkError("fixture rollback"))
    );
    assert_eq!(
        recovery
            .recover_one(WAIT, async |received| {
                persist(&store, &dead, received).await.unwrap();
                Err::<(), _>("fixture lost commit response")
            })
            .await
            .unwrap(),
        Some(RecoveryOutcome::SinkError("fixture lost commit response"))
    );
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM fixture_archive")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, 1);
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
    recovery.close().await.unwrap();
    connection.close().await.unwrap();

    let restarted = Connection::connect(&uri).await.unwrap();
    let mut recovery = restarted.dead_letter_recovery(&dead, WAIT).await.unwrap();
    assert!(matches!(
        recovery
            .recover_one(WAIT, async |received| persist(&store, &dead, received)
                .await)
            .await
            .unwrap(),
        Some(RecoveryOutcome::AcknowledgementSent)
    ));
    assert_eq!(
        recovery
            .recover_one(Duration::from_millis(300), async |_| -> Result<(), ()> {
                panic!("acknowledged dead letter was redelivered")
            })
            .await
            .unwrap(),
        None
    );
    let recorded: Vec<(String, Uuid, Vec<u8>)> =
        sqlx::query_as("SELECT tenant,message_id,body FROM fixture_archive")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        recorded,
        [(TENANT.into(), original.id(), original.to_vec().unwrap())]
    );
    assert!(!replay(&store, "foreign", &dead, original.id()).await);
    assert!(!replay(&store, TENANT, &dead, Uuid::new_v4()).await);
    assert!(replay(&store, TENANT, &dead, original.id()).await);
    assert!(!replay(&store, TENANT, &dead, original.id()).await);
    assert_eq!(worker.run_once(8).await.unwrap(), 1);
    let effects: Vec<(String, i32)> =
        sqlx::query_as("SELECT tenant,order_number FROM recovery_effects")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [(TENANT.into(), 17)]);
    recovery.close().await.unwrap();
    restarted.close().await.unwrap();
    admin.close(200, "finished".into()).await.unwrap();
    pool.close().await;
    println!(
        "native DLX x-death; sink failure and lost commit response kept source; reopened recovery recognized one archive row; only scoped replay executed"
    );
}
