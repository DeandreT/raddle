//! Native RabbitMQ Host recovery with trusted PostgreSQL replay.
#![cfg(feature = "rabbitmq-postgres-recovery")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use lapin::options::QueueDeclareOptions;
use lapin::types::{AMQPValue, FieldTable, LongString};
use raddle::transport::Transport;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, HostError, RuntimeMode, ServiceState};
use raddle_messaging::attach_rabbit_dead_letter_recovery;
use raddle_postgres::{DeadLetterQuery, HandlerFailure, RetryPolicy, Store, Worker};
use raddle_rabbitmq::{Connection, PostgresRecoveryBinding, Requeue, Route};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::time::{sleep, timeout};

const DEFAULT: &str = "wolverine-dead-letter-queue";
const EXPLICIT: &str = "selected-errors";
const NEIGHBOR: &str = "configured-only-errors";
const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.rabbit.host-recovery";
    const VERSION: u32 = 1;
}

fn binding(queue: &str) -> PostgresRecoveryBinding {
    PostgresRecoveryBinding {
        source: queue.into(),
        tenant: queue.into(),
        destination: "local-orders".into(),
    }
}

async fn native_original(
    admin: &lapin::Channel,
    broker: &Connection,
    queue: &str,
    value: i32,
) -> Envelope {
    let source = format!("source-{queue}");
    let durable = QueueDeclareOptions {
        durable: true,
        ..Default::default()
    };
    admin
        .queue_declare(queue.into(), durable, FieldTable::default())
        .await
        .unwrap();
    let policy = [
        ("x-dead-letter-exchange", ""),
        ("x-dead-letter-routing-key", queue),
    ];
    let mut arguments = FieldTable::default();
    for (name, value) in policy {
        arguments.insert(name.into(), AMQPValue::LongString(LongString::from(value)));
    }
    admin
        .queue_declare(source.clone().into(), durable, arguments)
        .await
        .unwrap();
    let publisher = broker
        .publisher([Route {
            alias: "work".into(),
            exchange: String::new(),
            routing_key: source.clone(),
        }])
        .await
        .unwrap();
    let original = Envelope::encode(&Order(value))
        .unwrap()
        .with_header("tenant-id".into(), "foreign".into())
        .unwrap();
    publisher.publish("work", &original).await.unwrap();
    let mut consumer = broker.receiver(&source, 1).await.unwrap();
    consumer
        .receive(WAIT)
        .await
        .unwrap()
        .unwrap()
        .reject(Requeue::No)
        .await
        .unwrap();
    consumer.close().await.unwrap();
    publisher.close().await.unwrap();
    original
}

#[tokio::test]
#[ignore = "requires disposable RabbitMQ and PostgreSQL"]
async fn configured_host_recovers_default_and_named_dlqs() {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let broker = Connection::connect(&uri).await.unwrap();
    let admin_connection = lapin::Connection::connect(&uri, lapin::ConnectionProperties::default())
        .await
        .unwrap();
    let admin = admin_connection.create_channel().await.unwrap();
    let default = native_original(&admin, &broker, DEFAULT, 17).await;
    let named = native_original(&admin, &broker, EXPLICIT, 23).await;
    let neighbor = native_original(&admin, &broker, NEIGHBOR, 31).await;

    let mut restricted = Host::with_mode(RuntimeMode::Serverless, WAIT).unwrap();
    assert!(matches!(
        attach_rabbit_dead_letter_recovery(
            &mut restricted,
            "recovery",
            broker.clone(),
            store.clone(),
            binding(DEFAULT),
            None
        ),
        Err(HostError::ModeDisallows { .. })
    ));
    let mut suppressed = Host::new(WAIT).unwrap();
    attach_rabbit_dead_letter_recovery(
        &mut suppressed,
        "recovery",
        broker.clone(),
        store.clone(),
        binding("absent-queue"),
        Some("absent-queue"),
    )
    .unwrap();
    suppressed.suppress_external_startup();
    timeout(WAIT, suppressed.run()).await.unwrap().unwrap();

    let mut host = Host::with_mode(RuntimeMode::Solo, Duration::from_secs(20)).unwrap();
    attach_rabbit_dead_letter_recovery(
        &mut host,
        "default-recovery",
        broker.clone(),
        store.clone(),
        binding(DEFAULT),
        None,
    )
    .unwrap();
    attach_rabbit_dead_letter_recovery(
        &mut host,
        "named-recovery",
        broker.clone(),
        store.clone(),
        binding(EXPLICIT),
        Some(EXPLICIT),
    )
    .unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    let query = DeadLetterQuery {
        limit: 3,
        after: 0,
        destination: Some("local-orders".into()),
        contract: Some(Order::NAME.into()),
        error_code: Some("native-dead-letter".into()),
    };
    let jobs = timeout(WAIT, async {
        loop {
            let a = store
                .search_dead_letters(DEFAULT, &query)
                .await
                .unwrap()
                .items;
            let b = store
                .search_dead_letters(EXPLICIT, &query)
                .await
                .unwrap()
                .items;
            if !a.is_empty() && !b.is_empty() {
                break [a, b];
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(handle.snapshot().ready);
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    assert!(
        handle
            .snapshot()
            .services
            .iter()
            .all(|service| service.state == ServiceState::Stopped)
    );

    for (queue, original, records) in [(DEFAULT, default, &jobs[0]), (EXPLICIT, named, &jobs[1])] {
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].envelope.to_vec().unwrap(),
            original.to_vec().unwrap()
        );
        let diagnostics = store
            .recovered_dead_letter_diagnostics(queue, records[0].id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(diagnostics["x-death-reason"], "rejected");
        let mut observer = broker.receiver(queue, 1).await.unwrap();
        assert!(
            observer
                .receive(Duration::from_millis(250))
                .await
                .unwrap()
                .is_none()
        );
        observer.close().await.unwrap();
    }
    for tenant in [NEIGHBOR, "foreign"] {
        assert!(
            store
                .search_dead_letters(tenant, &query)
                .await
                .unwrap()
                .items
                .is_empty()
        );
    }
    let mut observer = broker.receiver(NEIGHBOR, 1).await.unwrap();
    let untouched = observer.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(
        untouched.decode().unwrap().to_vec().unwrap(),
        neighbor.to_vec().unwrap()
    );
    observer.close().await.unwrap();

    sqlx::query("CREATE TABLE hosted_recovery_effect (tenant text, number int)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>("local-orders", Codecs::default(), |Order(number), scope| {
            Box::pin(async move {
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                sqlx::query("INSERT INTO hosted_recovery_effect VALUES ($1,$2)")
                    .bind(tenant)
                    .bind(number)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    assert!(
        store
            .replay_dead_letter_bounded(DEFAULT, jobs[0][0].id, "operator", "repair", Utc::now())
            .await
            .unwrap()
    );
    assert_eq!(worker.run_once(4).await.unwrap(), 1);
    let effect: Vec<(String, i32)> =
        sqlx::query_as("SELECT tenant,number FROM hosted_recovery_effect")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effect, [(DEFAULT.into(), 17)]);
    println!(
        "external_suppression=true default_and_named_recovered=true configured_neighbor_untouched=true trusted_tenant_replay_effects=1 joined=true"
    );
    admin_connection
        .close(200, "finished".into())
        .await
        .unwrap();
    broker.close().await.unwrap();
    pool.close().await;
}
