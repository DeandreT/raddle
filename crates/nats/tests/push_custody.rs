//! Commit-before-ACK with a real JetStream durable push consumer and PostgreSQL.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_nats::{
    Bounds, ConnectOptions, Core, JetStream, Provision, PublishOptions, PushConfig, Route, Source,
    StreamConfig,
};
use raddle_postgres::{Delivery, DeliveryKind, HandlerFailure, RetryPolicy, Store, Worker};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

#[derive(Deserialize, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.nats-durable-order";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires owned NATS and PostgreSQL fixtures"]
async fn push_recovers_rollback_and_lost_ack_without_duplicate_execution() {
    let url = std::env::var("RADDLE_NATS_URL").unwrap();
    let socket = std::env::var("RADDLE_NATS_TEST_PG_SOCKET").unwrap();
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
    sqlx::query("CREATE TABLE push_effects (tenant text NOT NULL, order_id int NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>("orders", Codecs::default(), |Order(value), scope| {
            Box::pin(async move {
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                sqlx::query("INSERT INTO push_effects VALUES ($1,$2)")
                    .bind(tenant)
                    .bind(i32::try_from(value).map_err(|_| HandlerFailure::Reject)?)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();

    let stream = format!("t{}", uuid::Uuid::new_v4().simple());
    let subject = format!("{stream}.orders");
    let routes = || {
        vec![Route {
            alias: "orders".into(),
            subject: subject.clone(),
        }]
    };
    let publisher = Core::connect(&url, ConnectOptions::new(), routes(), Bounds::default())
        .await
        .unwrap();
    let jet = JetStream::new(publisher.clone(), None).unwrap();
    jet.provision_stream(
        StreamConfig {
            name: stream.clone(),
            subjects: vec![subject.clone()],
            ..StreamConfig::default()
        },
        Provision::Create,
    )
    .await
    .unwrap();
    let config = PushConfig {
        durable_name: Some("durable".into()),
        deliver_subject: format!("_INBOX.raddle{stream}"),
        filter_subject: subject.clone(),
        ack_wait: Duration::from_secs(1),
        max_ack_pending: 1,
        flow_control: true,
        idle_heartbeat: Duration::from_millis(250),
        ..PushConfig::default()
    };
    let binding = Source {
        client: "fixture".into(),
        tenant: "trusted".into(),
        endpoint: "push-orders".into(),
    };
    let original = Envelope::encode(&Order(19))
        .unwrap()
        .with_header("tenant-id".into(), "foreign".into())
        .unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "orders", chrono::Utc::now());

    let mut native_sequence = None;
    let mut previous_attempt = 0;
    for step in 0..3 {
        let core = Core::connect(&url, ConnectOptions::new(), routes(), Bounds::default())
            .await
            .unwrap();
        let local = JetStream::new(core.clone(), None).unwrap();
        let mode = if step == 0 {
            Provision::Create
        } else {
            Provision::Verify
        };
        let mut receiver = local
            .push_receiver(&stream, config.clone(), mode, binding.clone())
            .await
            .unwrap();
        if step == 0 {
            jet.send("orders", &original, PublishOptions::default())
                .await
                .unwrap();
        }
        let mut message = receiver
            .receive(1, Duration::from_secs(8))
            .await
            .unwrap()
            .pop()
            .unwrap();
        let position = message.position();
        assert_eq!(
            position.sequence,
            *native_sequence.get_or_insert(position.sequence)
        );
        assert!(position.attempt > previous_attempt);
        previous_attempt = position.attempt;
        let decoded = message.decode().unwrap();
        assert_eq!(decoded.id(), original.id());
        let trusted = message.source();
        let source = format!("nats.{}.{}", trusted.client, trusted.endpoint);
        let key = format!(
            "{}:{}:{}",
            position.stream, position.consumer, position.sequence
        );
        let mut scope = store.begin().await.unwrap();
        scope
            .stage_idempotent(
                &source,
                &trusted.tenant,
                &key,
                &decoded,
                std::slice::from_ref(&delivery),
            )
            .await
            .unwrap();
        match step {
            0 => {
                scope.mark_rollback_only();
                assert!(scope.commit(chrono::Utc::now()).await.is_err());
                assert_eq!(worker.run_once(8).await.unwrap(), 0);
            }
            1 => {
                scope.commit(chrono::Utc::now()).await.unwrap();
                assert_eq!(worker.run_once(8).await.unwrap(), 1);
                // Closing before ACK recreates the handoff ambiguity.
            }
            _ => {
                scope.commit(chrono::Utc::now()).await.unwrap();
                let effects: Vec<(String, i32)> =
                    sqlx::query_as("SELECT tenant,order_id FROM push_effects")
                        .fetch_all(&pool)
                        .await
                        .unwrap();
                assert_eq!(effects, [("trusted".into(), 19)]);
                message.complete().await.unwrap();
                assert_eq!(worker.run_once(8).await.unwrap(), 0);
                assert!(
                    receiver
                        .receive(1, Duration::from_millis(1250))
                        .await
                        .unwrap()
                        .is_empty()
                );
            }
        }
        drop(message);
        drop(receiver);
        drop(local);
        core.close().await.unwrap();
    }
    let jobs: Vec<(String, String)> = sqlx::query_as("SELECT tenant,status FROM raddle_jobs")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(jobs, [("trusted".into(), "completed".into())]);
    drop(jet);
    publisher.close().await.unwrap();
    pool.close().await;
    println!(
        "rollback retained JetStream custody, lost ACK redelivered the same stream sequence after durable execution, and the repeat produced no second job"
    );
}
