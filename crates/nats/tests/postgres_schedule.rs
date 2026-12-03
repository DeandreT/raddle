//! PostgreSQL scheduled-send fallback against disposable JetStream and PostgreSQL.
#![cfg(feature = "postgres")]
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use raddle_nats::{
    Bounds, ConnectOptions, Core, Error, JetStream, PostgresRoute, PostgresScheduleError,
    PostgresScheduler, Provision, Receipt, RetentionPolicy, Route, ScheduleOptions, ScheduleResult,
    ScheduledSend, Source, StreamConfig,
};
use raddle_postgres::{JobStatus, OutboxWorker, RetryPolicy, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

const ALIAS: &str = "scheduled-orders";
const SOURCE: &str = "orders-service";
const TENANT: &str = "orders-tenant";

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.scheduled-order";
    const VERSION: u32 = 1;
}

async fn publisher(url: &str, subject: &str) -> (Core, JetStream) {
    let core = Core::connect(
        url,
        ConnectOptions::new(),
        vec![Route {
            alias: ALIAS.into(),
            subject: subject.into(),
        }],
        Bounds::default(),
    )
    .await
    .unwrap();
    let jetstream = JetStream::new(core.clone(), None)
        .unwrap()
        .with_dedup_scope(Source {
            client: "local-nats".into(),
            tenant: TENANT.into(),
            endpoint: ALIAS.into(),
        })
        .unwrap();
    (core, jetstream)
}

// Captures the real PubAck at the ordinary Transport boundary of OutboxWorker.
struct ObserveConfirmation {
    route: PostgresRoute,
    receipts: Arc<Mutex<Vec<Receipt>>>,
}

impl Transport for ObserveConfirmation {
    async fn publish(&self, alias: &str, envelope: &Envelope) -> Result<(), TransportError> {
        assert_eq!(alias, ALIAS);
        let receipt = self
            .route
            .send(envelope)
            .await
            .map_err(|_| TransportError::Transient)?;
        self.receipts.lock().unwrap().push(receipt);
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires disposable NATS JetStream and PostgreSQL fixtures"]
async fn ineligible_schedule_survives_reopen_and_confirms_original_delivery_when_due() {
    let database_url = std::env::var("DATABASE_URL").unwrap();
    let nats_url = std::env::var("RADDLE_NATS_URL").unwrap();
    let stream = format!("FALLBACK_{}", Uuid::new_v4().simple());
    let subject = format!("orders.{}.scheduled-order", Uuid::new_v4().simple());
    let (producer_core, jetstream) = publisher(&nats_url, &subject).await;
    jetstream
        .provision_stream(
            StreamConfig {
                name: stream.clone(),
                subjects: vec![subject.clone()],
                retention: RetentionPolicy::Limits,
                allow_message_schedules: true,
                num_replicas: 1,
                ..StreamConfig::default()
            },
            Provision::Create,
        )
        .await
        .unwrap();
    let peer = async_nats::connect(&nats_url).await.unwrap();
    let context = async_nats::jetstream::new(peer.clone());
    let mut observed = context.get_stream(&stream).await.unwrap();
    assert_eq!(
        observed.cached_info().config.subjects.as_slice(),
        std::slice::from_ref(&subject)
    );
    assert!(observed.cached_info().config.allow_message_schedules);

    let producer_pool = PgPool::connect(&database_url).await.unwrap();
    let store = Store::new(producer_pool.clone());
    store.migrate().await.unwrap();
    let scheduler = PostgresScheduler::new(store.clone(), SOURCE, TENANT).unwrap();
    let envelope = Envelope::encode(&Order(123))
        .unwrap()
        .with_header("fixture".into(), "scheduled-fallback".into())
        .unwrap();
    let bytes = envelope.to_vec().unwrap();
    let due =
        DateTime::from_timestamp_micros((Utc::now() + TimeDelta::seconds(8)).timestamp_micros())
            .unwrap();

    let wrong_stream = format!("{stream}_OTHER");
    jetstream
        .provision_stream(
            StreamConfig {
                name: wrong_stream.clone(),
                subjects: vec![format!("{subject}.other")],
                ..StreamConfig::default()
            },
            Provision::Create,
        )
        .await
        .unwrap();
    let wrong = PostgresRoute::new(jetstream.clone(), ALIAS, &wrong_stream).unwrap();
    assert!(matches!(
        scheduler
            .schedule(&wrong, &envelope, due, ScheduleOptions::default())
            .await,
        Err(PostgresScheduleError::Nats(Error::Drift))
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND message_id=$2"
        )
        .bind(TENANT)
        .bind(envelope.id())
        .fetch_one(&producer_pool)
        .await
        .unwrap(),
        0
    );
    assert!(Transport::publish(&wrong, ALIAS, &envelope).await.is_err());
    assert_eq!(observed.info().await.unwrap().state.messages, 0);
    context.delete_stream(&wrong_stream).await.unwrap();
    drop(wrong);
    println!(
        "wrong expected stream: no PostgreSQL job and no JetStream entry in the actual capturing stream"
    );

    assert_eq!(
        jetstream
            .schedule(&stream, ALIAS, &envelope, due)
            .await
            .unwrap(),
        ScheduleResult::RequiresDurableScheduler
    );
    let route = PostgresRoute::new(jetstream.clone(), ALIAS, &stream).unwrap();
    let ScheduledSend::Postgres { job_id } = scheduler
        .schedule(&route, &envelope, due, ScheduleOptions::default())
        .await
        .unwrap()
    else {
        panic!("ineligible stream must return PostgreSQL custody");
    };
    let job = store.inspect(TENANT, job_id).await.unwrap().unwrap();
    assert_eq!(
        (job.status, job.attempts, job.message_id),
        (JobStatus::Ready, 0, envelope.id())
    );
    assert_eq!(observed.info().await.unwrap().state.messages, 0);
    println!(
        "live JetStream target-only capture (no native control subject); PostgreSQL accepted job={job_id} envelope={} due={due}",
        envelope.id()
    );

    drop(scheduler);
    drop(route);
    drop(store);
    producer_pool.close().await;
    drop(jetstream);
    producer_core.close().await.unwrap();

    let pool = PgPool::connect(&database_url).await.unwrap();
    let store = Store::new(pool.clone());
    let (worker_core, jetstream) = publisher(&nats_url, &subject).await;
    let receipts = Arc::new(Mutex::new(Vec::new()));
    let worker = OutboxWorker::new(
        store.clone(),
        ObserveConfirmation {
            route: PostgresRoute::new(jetstream, ALIAS, &stream).unwrap(),
            receipts: Arc::clone(&receipts),
        },
        RetryPolicy::default(),
    );
    let persisted: (String, String, DateTime<Utc>, Vec<u8>) = sqlx::query_as(
        "SELECT source,destination,available_at,envelope FROM raddle_jobs WHERE tenant=$1 AND id=$2",
    )
    .bind(TENANT)
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(persisted, (SOURCE.into(), ALIAS.into(), due, bytes.clone()));

    assert!(Utc::now() < due, "restart must finish before the due time");
    assert_eq!(worker.run_once_for(ALIAS, 8).await.unwrap(), 0);
    assert!(receipts.lock().unwrap().is_empty());
    assert_eq!(observed.info().await.unwrap().state.messages, 0);
    let job = store.inspect(TENANT, job_id).await.unwrap().unwrap();
    assert_eq!((job.status, job.attempts), (JobStatus::Ready, 0));
    assert!(Utc::now() < due);
    println!(
        "reopened pool and publisher; due time and bytes unchanged, zero early claims or JetStream entries"
    );

    let wait = (due - Utc::now()).to_std().unwrap_or_default();
    tokio::time::sleep(wait + Duration::from_millis(20)).await;
    assert_eq!(worker.run_once_for(ALIAS, 8).await.unwrap(), 1);
    let receipt = {
        let receipts = receipts.lock().unwrap();
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].stream, stream);
        assert!(!receipts[0].duplicate);
        receipts[0].clone()
    };
    let delivered = observed.get_raw_message(receipt.sequence).await.unwrap();
    assert_eq!(delivered.subject.as_str(), subject);
    assert_eq!(delivered.payload.as_ref(), bytes);
    assert!(delivered.headers.get("Nats-Schedule").is_none());
    let decoded = Envelope::from_slice(&delivered.payload, EnvelopeLimits::default()).unwrap();
    assert_eq!(decoded.id(), envelope.id());
    let job = store.inspect(TENANT, job_id).await.unwrap().unwrap();
    assert_eq!(
        (job.status, job.attempts, job.last_error),
        (JobStatus::Completed, 1, None)
    );
    assert_eq!(worker.run_once_for(ALIAS, 8).await.unwrap(), 0);
    assert_eq!(observed.info().await.unwrap().state.messages, 1);
    println!(
        "PubAck stream={} sequence={} duplicate={}; exact subject/bytes and completed job={job_id} on one attempt",
        receipt.stream, receipt.sequence, receipt.duplicate
    );

    drop(worker);
    worker_core.close().await.unwrap();
    pool.close().await;
    context.delete_stream(&stream).await.unwrap();
    peer.drain().await.unwrap();
}
