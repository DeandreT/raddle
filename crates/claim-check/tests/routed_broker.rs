//! Ordinary RabbitMQ custody, PostgreSQL worker/replay and independent claim stores.
#![cfg(feature = "postgres")]
#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use chrono::{DateTime, Utc};
use lapin::{ConnectionProperties, options::QueueDeclareOptions, types::FieldTable};
use raddle::{
    SubscriptionName,
    transport::Transport,
    wire::{Codecs, Envelope, EnvelopeLimits, WireMessage},
};
use raddle_claim_check::{
    Authority, Error, Filesystem, Payload, Put, Store, Tenant, Token,
    routing::{ClaimRoutes, EnvelopeRoute, RoutedCarrier},
};
use raddle_postgres::{
    DeadLetterQuery, Delivery, DeliveryKind, HandlerFailure, RetryPolicy, Worker,
};
use raddle_rabbitmq::{Connection, Route};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

const TARGET: &str = "claim-worker";
const TENANT: &str = "authorized";
const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Large(String);

impl WireMessage for Large {
    const NAME: &'static str = "fixture.claim.large";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Faults {
    lose_first_upload_reply: AtomicBool,
    fail_download: AtomicBool,
    lost_uploads: AtomicUsize,
    lost_downloads: AtomicUsize,
    downloads: AtomicUsize,
}

struct ObservedStore {
    storage: Filesystem,
    faults: Arc<Faults>,
}

impl Store for ObservedStore {
    async fn put(&self, tenant: &Tenant, input: Put<'_>) -> Result<Token, Error> {
        let token = self.storage.put(tenant, input).await?;
        if self
            .faults
            .lose_first_upload_reply
            .swap(false, Ordering::SeqCst)
        {
            self.faults.lost_uploads.fetch_add(1, Ordering::SeqCst);
            return Err(Error::Uncertain);
        }
        Ok(token)
    }

    async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
        self.faults.downloads.fetch_add(1, Ordering::SeqCst);
        if self.faults.fail_download.load(Ordering::SeqCst) {
            self.faults.lost_downloads.fetch_add(1, Ordering::SeqCst);
            return Err(Error::Uncertain);
        }
        self.storage.load(tenant, token).await
    }

    async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
        self.storage.delete(tenant, token).await
    }
}

fn name(key: &str) -> SubscriptionName {
    SubscriptionName::try_new(key).unwrap()
}

fn route(key: &str) -> EnvelopeRoute {
    EnvelopeRoute::new(
        name(key),
        1024,
        EnvelopeLimits::default(),
        Duration::from_secs(900),
    )
    .unwrap()
}

fn selected(carrier: &Envelope) -> String {
    Codecs::default()
        .decode::<RoutedCarrier>(carrier)
        .unwrap()
        .store_key()
        .into()
}

async fn effect_count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM fixture_effects")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn stage(store: &raddle_postgres::Store, carrier: &Envelope, commit: bool) -> Uuid {
    let now = Utc::now();
    let mut recipient = Delivery::new(DeliveryKind::Local, TARGET, now);
    recipient.max_attempts = 2;
    let mut scope = store.begin().await.unwrap();
    let jobs = scope
        .stage_received("rabbit-ingress", TENANT, carrier, &[recipient])
        .await
        .unwrap();
    if commit {
        scope.commit(now).await.unwrap();
    } else {
        scope.rollback().await.unwrap();
    }
    jobs[0]
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires the owned PostgreSQL and RabbitMQ fixture"]
async fn carrier_keeps_its_store_through_broker_ack_retry_dead_letter_and_replay(pool: PgPool) {
    let uri = std::env::var("RADDLE_ROUTED_CLAIMS_AMQP").unwrap();
    let connection = Connection::connect(&uri).await.unwrap();
    let admin = lapin::Connection::connect(&uri, ConnectionProperties::default())
        .await
        .unwrap();
    let channel = admin.create_channel().await.unwrap();
    let queue = name(&format!("route-{}", Uuid::new_v4().simple()));
    channel
        .queue_declare(
            queue.as_str().into(),
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
    let publisher = connection
        .publisher([Route {
            alias: "fixture".into(),
            exchange: String::new(),
            routing_key: queue.as_str().into(),
        }])
        .await
        .unwrap();

    let root = std::env::var("RADDLE_ROUTED_CLAIMS_SCRATCH").unwrap();
    let tenant = Tenant::new(TENANT).unwrap();
    let old_faults = Arc::new(Faults::default());
    old_faults
        .lose_first_upload_reply
        .store(true, Ordering::SeqCst);
    let new_faults = Arc::new(Faults::default());
    let old_storage = Filesystem::open(
        format!("{root}/initial"),
        Authority::new(Uuid::new_v4(), [41; 32], 200_000).unwrap(),
    )
    .unwrap();
    let next_storage = Filesystem::open(
        format!("{root}/replacement"),
        Authority::new(Uuid::new_v4(), [42; 32], 200_000).unwrap(),
    )
    .unwrap();
    let mut routes = ClaimRoutes::new(tenant);
    routes
        .register(
            name("initial"),
            ObservedStore {
                storage: old_storage,
                faults: old_faults.clone(),
            },
        )
        .unwrap();
    routes
        .register(
            name("replacement"),
            ObservedStore {
                storage: next_storage,
                faults: new_faults.clone(),
            },
        )
        .unwrap();
    let routes = Arc::new(routes);
    let payload = "payload".repeat(16_384);
    let original = Envelope::encode(&Large(payload.clone())).unwrap();
    assert!(original.to_vec().unwrap().len() > 100_000);
    assert!(matches!(
        routes.prepare(&route("initial"), &original).await,
        Err(Error::Uncertain)
    ));
    assert_eq!(old_faults.lost_uploads.load(Ordering::SeqCst), 1);
    let mut receiver = connection.receiver(queue.as_str(), 1).await.unwrap();
    assert!(
        receiver
            .receive(Duration::from_millis(100))
            .await
            .unwrap()
            .is_none()
    );
    let carrier = routes.prepare(&route("initial"), &original).await.unwrap();
    let again = routes.prepare(&route("initial"), &original).await.unwrap();
    assert_eq!(carrier.to_vec().unwrap(), again.to_vec().unwrap());
    assert_eq!(selected(&carrier), "initial");
    assert!(carrier.to_vec().unwrap().len() < 2_048);
    publisher.publish("fixture", &carrier).await.unwrap();
    let replacement = routes
        .prepare(
            &route("replacement"),
            &Envelope::encode(&Large(payload.clone())).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(selected(&replacement), "replacement");
    println!(
        "upload: underlying write completed before injected lost response; no broker admission until retry; new plans select replacement"
    );

    let store = raddle_postgres::Store::new(pool.clone());
    sqlx::query("CREATE TABLE fixture_effects (id uuid PRIMARY KEY, payload text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut held = receiver.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(
        held.decode().unwrap().to_vec().unwrap(),
        carrier.to_vec().unwrap()
    );
    stage(&store, &held.decode().unwrap(), false).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    receiver.close().await.unwrap();
    assert!(held.complete().await.is_err());
    let mut receiver = connection.receiver(queue.as_str(), 1).await.unwrap();
    let mut held = receiver.receive(WAIT).await.unwrap().unwrap();
    let admitted = held.decode().unwrap();
    assert_eq!(admitted.id(), original.id());
    let job = stage(&store, &admitted, true).await;
    let persisted: Vec<u8> = sqlx::query_scalar("SELECT envelope FROM raddle_jobs WHERE id=$1")
        .bind(job)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(persisted, carrier.to_vec().unwrap());
    held.complete().await.unwrap();
    receiver.close().await.unwrap();
    let mut observer = connection.receiver(queue.as_str(), 1).await.unwrap();
    assert!(
        observer
            .receive(Duration::from_millis(150))
            .await
            .unwrap()
            .is_none()
    );
    observer.close().await.unwrap();
    println!(
        "broker: rollback left broker custody; replacement receiver committed original token before ack, then independent consumer saw no outstanding delivery"
    );

    old_faults.fail_download.store(true, Ordering::SeqCst);
    let retry_delay = Duration::from_millis(300);
    let policy = RetryPolicy::try_new(retry_delay, retry_delay, WAIT).unwrap();
    let mut worker = Worker::new(store.clone(), policy);
    let worker_routes = routes.clone();
    worker
        .handle::<RoutedCarrier, _>(TARGET, Codecs::default(), move |body, scope| {
            let routes = worker_routes.clone();
            Box::pin(async move {
                assert_eq!(body.store_key(), "initial");
                let carrier = scope
                    .envelope()
                    .map_err(|_| HandlerFailure::Reject)?
                    .ok_or(HandlerFailure::Reject)?;
                let original = routes
                    .restore(&carrier, EnvelopeLimits::default())
                    .await
                    .map_err(|error| match error {
                        Error::Missing | Error::Uncertain => HandlerFailure::Retry,
                        _ => HandlerFailure::Reject,
                    })?;
                let large = Codecs::default()
                    .decode::<Large>(&original)
                    .map_err(|_| HandlerFailure::Reject)?;
                sqlx::query("INSERT INTO fixture_effects (id,payload) VALUES($1,$2)")
                    .bind(original.id())
                    .bind(large.0)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(effect_count(&pool).await, 0);
    let due: DateTime<Utc> =
        sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id=$1 AND status='ready'")
            .bind(job)
            .fetch_one(&pool)
            .await
            .unwrap();
    tokio::time::sleep((due - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(20))
        .await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(effect_count(&pool).await, 0);
    assert_eq!(old_faults.lost_downloads.load(Ordering::SeqCst), 2);
    assert_eq!(new_faults.downloads.load(Ordering::SeqCst), 0);
    let dead = store
        .search_dead_letters(
            TENANT,
            &DeadLetterQuery {
                limit: 2,
                after: 0,
                destination: Some(TARGET.into()),
                contract: Some(RoutedCarrier::NAME.into()),
                error_code: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(dead.items.len(), 1);
    assert_eq!(dead.items[0].id, job);
    assert_eq!(dead.items[0].envelope.to_vec().unwrap(), persisted);
    old_faults.fail_download.store(false, Ordering::SeqCst);
    let recovered = routes
        .restore(&dead.items[0].envelope, EnvelopeLimits::default())
        .await
        .unwrap();
    assert_eq!(recovered.to_vec().unwrap(), original.to_vec().unwrap());
    assert!(
        store
            .replay_dead_letter_bounded(TENANT, job, "fixture", "payload recovered", Utc::now())
            .await
            .unwrap()
    );
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(worker.run_once(1).await.unwrap(), 0);
    assert_eq!(effect_count(&pool).await, 1);
    let stored: (Uuid, String) = sqlx::query_as("SELECT id,payload FROM fixture_effects")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, (original.id(), payload));
    assert_eq!(new_faults.downloads.load(Ordering::SeqCst), 0);
    println!(
        "worker: two bounded download failures, unchanged token at dead letter, payload readable on repair, replay commits one transactional business effect"
    );
    publisher.close().await.unwrap();
    connection.close().await.unwrap();
    admin.close(200, "fixture complete".into()).await.unwrap();
}
