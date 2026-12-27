#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use lapin::options::QueueDeclareOptions;
use lapin::types::{AMQPValue, FieldTable, LongString};
use raddle::transport::Transport;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{DeadLetterQuery, HandlerFailure, JobStatus, RetryPolicy, Store, Worker};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use tokio::sync::{Semaphore, mpsc};
use tokio::time::timeout;
use uuid::Uuid;

use crate::{Connection, HeldMessage, PostgresRecoveryBinding, RecoveryOutcome, Requeue, Route};

const WAIT: Duration = Duration::from_secs(10);
const SOURCE: &str = "configured-rabbit-failures";
const TENANT: &str = "configured-recovery-tenant";
const DESTINATION: &str = "recovered-orders";

#[derive(Deserialize, Serialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.rabbitmq-postgres-recovery";
    const VERSION: u32 = 1;
}

struct Checkpoint {
    observed: mpsc::Sender<(bool, Vec<u8>)>,
    resume: Arc<Semaphore>,
}

tokio::task_local! {
    static COMMITTED_BEFORE_ACK: Checkpoint;
}

pub(super) async fn pause_after_commit(message: &HeldMessage) {
    let checkpoint =
        COMMITTED_BEFORE_ACK.try_with(|gate| (gate.observed.clone(), gate.resume.clone()));
    if let Ok((observed, resume)) = checkpoint {
        observed
            .send((
                message.delivery.redelivered,
                message.native().unwrap().0.to_vec(),
            ))
            .await
            .unwrap();
        resume.acquire().await.unwrap().forget();
    }
}

fn binding() -> PostgresRecoveryBinding {
    PostgresRecoveryBinding {
        source: SOURCE.into(),
        tenant: TENANT.into(),
        destination: DESTINATION.into(),
    }
}

#[tokio::test]
#[ignore = "requires a disposable RabbitMQ broker and PostgreSQL store"]
async fn ordinary_store_recovery_reopens_after_commit_before_dlq_ack() {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let pool = PgPoolOptions::new()
        .connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE recovery_effects (tenant text, order_number int)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>(DESTINATION, Codecs::default(), |Order(number), scope| {
            Box::pin(async move {
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                sqlx::query("INSERT INTO recovery_effects VALUES ($1,$2)")
                    .bind(tenant)
                    .bind(number)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();

    let admin = lapin::Connection::connect(&uri, lapin::ConnectionProperties::default())
        .await
        .unwrap();
    let operator = admin.create_channel().await.unwrap();
    let original_queue = format!("orders-{}", Uuid::new_v4());
    let dead_queue = format!("{original_queue}-errors");
    let durable = QueueDeclareOptions {
        durable: true,
        ..Default::default()
    };
    operator
        .queue_declare(dead_queue.clone().into(), durable, FieldTable::default())
        .await
        .unwrap();
    let mut policy = FieldTable::default();
    policy.insert(
        "x-dead-letter-exchange".into(),
        AMQPValue::LongString(LongString::from("")),
    );
    policy.insert(
        "x-dead-letter-routing-key".into(),
        AMQPValue::LongString(LongString::from(dead_queue.clone())),
    );
    operator
        .queue_declare(original_queue.clone().into(), durable, policy)
        .await
        .unwrap();

    let original = Envelope::encode(&Order(17))
        .unwrap()
        .correlated(Uuid::new_v4(), Uuid::new_v4())
        .unwrap()
        .with_header("tenant-id".into(), "untrusted".into())
        .unwrap();
    let original_bytes = original.to_vec().unwrap();
    let connection = Connection::connect(&uri).await.unwrap();
    let publisher = connection
        .publisher([Route {
            alias: "work".into(),
            exchange: String::new(),
            routing_key: original_queue.clone(),
        }])
        .await
        .unwrap();
    let mut source = connection.receiver(&original_queue, 1).await.unwrap();
    publisher.publish("work", &original).await.unwrap();
    let mut failed = source.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(failed.native().unwrap().0, original_bytes);
    failed.reject(Requeue::No).await.unwrap();
    source.close().await.unwrap();
    publisher.close().await.unwrap();
    connection.close().await.unwrap();

    let first = Connection::connect(&uri).await.unwrap();
    let mut bridge = first
        .postgres_dead_letter_recovery(&dead_queue, WAIT, store.clone(), binding())
        .await
        .unwrap();
    let (observed, mut committed) = mpsc::channel(1);
    let resume = Arc::new(Semaphore::new(0));
    let first_attempt = tokio::spawn(COMMITTED_BEFORE_ACK.scope(
        Checkpoint {
            observed,
            resume: resume.clone(),
        },
        async move { bridge.recover_one(WAIT).await.unwrap() },
    ));
    let (redelivered, bytes) = timeout(WAIT, committed.recv()).await.unwrap().unwrap();
    assert!(!redelivered);
    assert_eq!(bytes, original_bytes);
    let filter = DeadLetterQuery {
        limit: 2,
        after: 0,
        destination: Some(DESTINATION.into()),
        contract: Some(Order::NAME.into()),
        error_code: Some("native-dead-letter".into()),
    };
    let scan = store.search_dead_letters(TENANT, &filter).await.unwrap();
    assert_eq!(scan.items.len(), 1);
    assert!(scan.unavailable.is_empty());
    let dead = &scan.items[0];
    assert_eq!(dead.envelope.to_vec().unwrap(), original_bytes);
    let diagnostics = store
        .recovered_dead_letter_diagnostics(TENANT, dead.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(diagnostics["x-death-queue"], original_queue);
    assert_eq!(diagnostics["x-death-reason"], "rejected");
    assert_eq!(diagnostics["x-death-count"], "1");
    assert_eq!(worker.run_once(4).await.unwrap(), 0);
    println!("durable_commit_observed=true dlq_ack_submitted=false native_rejected_count=1");

    // This connection belongs only to the first recovery bridge.
    first.close().await.unwrap();
    resume.add_permits(1);
    assert!(matches!(
        timeout(WAIT, first_attempt).await.unwrap().unwrap(),
        Some(RecoveryOutcome::SettlementUnconfirmed)
    ));

    let second = Connection::connect(&uri).await.unwrap();
    let mut bridge = second
        .postgres_dead_letter_recovery(&dead_queue, WAIT, store.clone(), binding())
        .await
        .unwrap();
    let (observed, mut committed) = mpsc::channel(1);
    let resume = Arc::new(Semaphore::new(1));
    let outcome = COMMITTED_BEFORE_ACK
        .scope(Checkpoint { observed, resume }, bridge.recover_one(WAIT))
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        Some(RecoveryOutcome::AcknowledgementSent)
    ));
    let (redelivered, bytes) = committed.recv().await.unwrap();
    assert!(redelivered);
    assert_eq!(bytes, original_bytes);
    bridge.close().await.unwrap();
    second.close().await.unwrap();
    let mut check_queue = Connection::connect(&uri)
        .await
        .unwrap()
        .receiver(&dead_queue, 1)
        .await
        .unwrap();
    assert!(
        check_queue
            .receive(Duration::from_millis(300))
            .await
            .unwrap()
            .is_none()
    );
    check_queue.close().await.unwrap();
    let after = store.search_dead_letters(TENANT, &filter).await.unwrap();
    assert_eq!(after.items.len(), 1);
    assert_eq!(after.items[0].id, dead.id);
    assert!(
        store
            .search_dead_letters("untrusted", &filter)
            .await
            .unwrap()
            .items
            .is_empty()
    );

    assert!(
        !store
            .replay_dead_letter_bounded("untrusted", dead.id, "operator", "recovered", Utc::now())
            .await
            .unwrap()
    );
    assert!(
        store
            .replay_dead_letter_bounded(TENANT, dead.id, "operator", "recovered", Utc::now())
            .await
            .unwrap()
    );
    assert!(
        !store
            .replay_dead_letter_bounded(TENANT, dead.id, "operator", "recovered", Utc::now())
            .await
            .unwrap()
    );
    assert_eq!(worker.run_once(4).await.unwrap(), 1);
    let repeated = store
        .recover_dead_letter(SOURCE, TENANT, DESTINATION, &original, &diagnostics)
        .await
        .unwrap();
    assert_eq!(repeated, dead.id);
    let changed = original
        .with_header("extra".into(), "different".into())
        .unwrap();
    assert!(matches!(
        store
            .recover_dead_letter(SOURCE, TENANT, DESTINATION, &changed, &diagnostics)
            .await,
        Err(raddle_postgres::Error::IdentityConflict)
    ));
    let job = store.inspect(TENANT, dead.id).await.unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(worker.run_once(4).await.unwrap(), 0);
    let effects: Vec<(String, i32)> =
        sqlx::query_as("SELECT tenant,order_number FROM recovery_effects")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [(TENANT.into(), 17)]);
    println!(
        "dlq_redelivered=true original_bytes_stable=true dlq_ack_submitted=true queue_empty_on_reopen=true durable_records=1 committed_effects=1"
    );
    admin.close(200, "finished".into()).await.unwrap();
    pool.close().await;
}
