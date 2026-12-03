use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_kafka::{
    Admin, CommitStrategy, ConsumerSettings, Listener, ListenerError, Membership, Receiver,
    Settlement, Topic, TopicSpec,
};
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, DurableEndpoint, MessageContext, ReceivingEndpoint, TrustedOrigin,
};
use raddle_postgres::{RetryPolicy, Scope, Store};
use rdkafka::message::{Header, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

use super::{config, custody::committed, name, next, settings};

const TENANT: &str = "configured-tenant";
const SOURCE: &str = "kafka-orders";
const INBOX: &str = "foreign-orders";
const BROKER: &str = "supplier-broker";

#[derive(Deserialize, Serialize)]
struct Order {
    #[serde(rename = "orderNumber")]
    number: i32,
}

impl WireMessage for Order {
    const NAME: &'static str = "fixture.durable-foreign-order";
    const VERSION: u32 = 1;
}

struct RecordOrder;

impl ScopedHandler<Order> for RecordOrder {
    type Resources = ();
    type Reply = ();
    type Error = sqlx::Error;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        order: &'a Order,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Self::Error> {
        Box::pin(async move {
            sqlx::query("INSERT INTO order_effects VALUES ($1,$2,$3,$4)")
                .bind(context.envelope().id())
                .bind(context.origin().tenant())
                .bind(context.origin().source())
                .bind(order.number)
                .execute(scope.connection())
                .await?;
            Ok(HandlerOutput::reply(()))
        })
    }
}

fn inbox(store: Store) -> (ReceivingEndpoint, DurableEndpoint) {
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.durable(INBOX, store.clone()).unwrap();
    let bus = bus.build();
    let origin = TrustedOrigin::authenticated(TENANT, SOURCE, None).unwrap();
    let endpoint = bus.receiving_endpoint(INBOX, origin).unwrap();
    let mut worker = DurableEndpoint::new(store, INBOX, 1, RetryPolicy::default()).unwrap();
    worker
        .handle::<Order, _>(Arc::new(RecordOrder), Arc::new(LocalOnlyFlush))
        .unwrap();
    worker.message_bus(bus);
    (endpoint, worker)
}

async fn database() -> PgPool {
    let socket = PathBuf::from(std::env::var_os("RADDLE_KAFKA_DURABLE_PG_SOCKET").unwrap());
    assert!(socket.is_absolute() && socket.join(".s.PGSQL.5432").exists());
    PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .port(5432)
                .username("raddle")
                .database("foreign_fixture"),
        )
        .await
        .unwrap()
}

type Job = (Uuid, Uuid, String, String, Vec<u8>);

async fn jobs(pool: &PgPool) -> Vec<Job> {
    sqlx::query_as(
        "SELECT id,message_id,tenant,status,envelope FROM raddle_jobs WHERE destination=$1 ORDER BY id",
    )
    .bind(INBOX)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn effects(pool: &PgPool) -> Vec<(Uuid, String, String, i32)> {
    sqlx::query_as("SELECT message_id,tenant,source,number FROM order_effects ORDER BY message_id")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn append(producer: &FutureProducer, topic: &Topic, sent_at: i64) -> (i32, i64) {
    let headers = OwnedHeaders::new()
        .insert(Header {
            key: "tenant-id",
            value: Some("wire-tenant"),
        })
        .insert(Header {
            key: "destination",
            value: Some("wire-destination"),
        })
        .insert(Header {
            key: "supplier",
            value: Some("warehouse-a"),
        });
    let record = FutureRecord::to(topic.as_str())
        .key("order")
        .partition(0)
        .timestamp(sent_at)
        .headers(headers)
        .payload(r#"{"orderNumber":47}"#);
    let delivery = producer.send(record, Duration::from_secs(5)).await.unwrap();
    (delivery.partition, delivery.offset)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 and a disposable PostgreSQL socket"]
async fn durable_json_reuses_inbox_job_on_physical_redelivery() {
    let topic = name("durable-foreign");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let producer: FutureProducer = config().create().unwrap();
    let sent_at = Utc::now().timestamp_millis();
    assert_eq!(append(&producer, &topic, sent_at).await, (0, 0));
    let group = format!("raddle-foreign-durable-{}", Uuid::new_v4());
    let subscription = || {
        ConsumerSettings::try_new(
            &group,
            vec![topic.clone()],
            Membership::Classic,
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let mut first_receiver = Receiver::connect(settings(), subscription()).await.unwrap();
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE order_effects (message_id uuid PRIMARY KEY, tenant text NOT NULL, source text NOT NULL, number integer NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let (endpoint, first_worker) = inbox(store);
    let first_listener = Listener::new(topic.clone(), endpoint)
        .with_durable_raw_json::<Order>(&first_receiver, BROKER)
        .unwrap();
    let record = next(&mut first_receiver).await;
    assert_eq!(
        (record.message().partition(), record.message().offset()),
        (0, 0)
    );
    first_listener.dispatch(&record).await.unwrap();
    let initial = jobs(&pool).await;
    let [(job_id, first_id, tenant, status, bytes)] = initial.as_slice() else {
        panic!("expected one durable admission before handler execution");
    };
    assert_eq!((tenant.as_str(), status.as_str()), (TENANT, "ready"));
    assert_eq!(first_id.get_version_num(), 5);
    let envelope = Envelope::from_slice(bytes, Default::default()).unwrap();
    assert_eq!(envelope.id(), *first_id);
    assert_eq!(envelope.created_at().timestamp_millis(), sent_at);
    assert_eq!(envelope.decode::<Order>().unwrap().number, 47);
    assert_eq!(envelope.headers().len(), 1);
    assert_eq!(envelope.headers()["supplier"], "warehouse-a");
    assert!(effects(&pool).await.is_empty());
    assert_eq!(committed(&group, &topic, 0).await, None);
    // Withhold group completion even though PostgreSQL accepted custody.
    first_receiver.shutdown().await.unwrap();
    drop(first_worker);
    pool.close().await;

    let pool = database().await;
    let (endpoint, worker) = inbox(Store::new(pool.clone()));
    let mut receiver = Receiver::connect(settings(), subscription()).await.unwrap();
    let listener = Listener::new(topic.clone(), endpoint)
        .with_durable_raw_json::<Order>(&receiver, BROKER)
        .unwrap();
    let redelivered = next(&mut receiver).await;
    assert_eq!(redelivered.message().topic(), topic.as_str());
    assert_eq!(
        (
            redelivered.message().partition(),
            redelivered.message().offset()
        ),
        (0, 0)
    );
    assert!(matches!(
        first_listener.dispatch(&redelivered).await,
        Err(ListenerError::Receiver)
    ));
    listener.dispatch(&redelivered).await.unwrap();
    assert_eq!(jobs(&pool).await, initial);
    assert!(effects(&pool).await.is_empty());
    assert_eq!(
        receiver.complete(&redelivered).await.unwrap(),
        Settlement::Committed
    );
    let after_redelivery = committed(&group, &topic, 0).await;
    assert_eq!(after_redelivery, Some(1));

    // Identical bytes, key, headers and timestamp, appended at a new offset.
    assert_eq!(append(&producer, &topic, sent_at).await, (0, 1));
    let second = next(&mut receiver).await;
    assert_eq!(
        (second.message().partition(), second.message().offset()),
        (0, 1)
    );
    assert_eq!(record.message().payload(), second.message().payload());
    listener.dispatch(&second).await.unwrap();
    let both = jobs(&pool).await;
    assert_eq!(both.len(), 2);
    assert!(both.contains(&initial[0]));
    let (second_job, second_id, tenant, status, bytes) =
        both.iter().find(|job| job.0 != *job_id).unwrap();
    assert_ne!(second_id, first_id);
    assert_eq!((tenant.as_str(), status.as_str()), (TENANT, "ready"));
    let second_envelope = Envelope::from_slice(bytes, Default::default()).unwrap();
    assert_eq!(
        second_envelope.content_bytes().unwrap(),
        envelope.content_bytes().unwrap()
    );
    assert!(effects(&pool).await.is_empty());
    assert_eq!(
        receiver.complete(&second).await.unwrap(),
        Settlement::Committed
    );
    let after_second = committed(&group, &topic, 0).await;
    assert_eq!(after_second, Some(2));

    assert_eq!(worker.run_once().await.unwrap(), 1);
    assert_eq!(worker.run_once().await.unwrap(), 1);
    assert_eq!(worker.run_once().await.unwrap(), 0);
    let observed = effects(&pool).await;
    assert_eq!(observed.len(), 2);
    for id in [first_id, second_id] {
        assert!(observed.contains(&(*id, TENANT.to_owned(), SOURCE.to_owned(), 47)));
    }
    assert!(jobs(&pool).await.iter().all(|job| job.3 == "completed"));
    println!(
        "topic={topic} partition=0 broker_name={BROKER} group={group} tenant={TENANT} \
         first_offset=0 first_job={job_id} first_id={first_id} ready_before_worker=true \
         broker_commit_before_reopen=None redelivered_offset=0 same_job=true \
         identical_body_offset=1 second_job={second_job} second_id={second_id} \
         broker_commits_before_worker=({after_redelivery:?},{after_second:?}) \
         effects_before_worker=0 registered_handler_ids=[{first_id},{second_id}] typed_values=[47,47]",
        topic = topic.as_str(),
    );
    receiver.shutdown().await.unwrap();
    pool.close().await;
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
