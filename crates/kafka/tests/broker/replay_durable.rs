use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::Envelope;
use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, Limits, Membership, Publisher,
    Receiver, ReplayError, Settlement, TopicReplayRequest, TopicSpec, replay_topic,
};
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, DurableEndpoint, MessageContext, TrustedOrigin,
};
use raddle_postgres::{Error as StorageError, RetryPolicy, Scope, Store};
use rdkafka::message::Message;
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

use super::{Input, config, custody::committed, name, next, route, settings};

const TENANT: &str = "configured-tenant";
const SOURCE: &str = "configured-kafka-ingress";
const ENDPOINT: &str = "replay-inbox";

struct Handler;

impl ScopedHandler<Input> for Handler {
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
        input: &'a Input,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Self::Error> {
        Box::pin(async move {
            let kafka = context.kafka_coordinates().unwrap();
            assert_eq!(context.origin().tenant(), TENANT);
            assert_eq!(context.origin().source(), SOURCE);
            assert_eq!(context.header::<String>("topic").unwrap(), "forged-topic");
            assert_eq!(context.header::<i32>("partition").unwrap(), 99);
            assert_eq!(context.header::<i64>("offset").unwrap(), 999);
            sqlx::query("INSERT INTO replay_handled VALUES ($1,$2,$3,$4,$5,$6)")
                .bind(context.envelope().id())
                .bind(context.envelope().to_vec().unwrap())
                .bind(i32::try_from(input.0).unwrap())
                .bind(kafka.topic())
                .bind(kafka.partition())
                .bind(kafka.offset())
                .execute(scope.connection())
                .await?;
            Ok(HandlerOutput::reply(()))
        })
    }
}

async fn database() -> PgPool {
    let socket = PathBuf::from(std::env::var_os("RADDLE_KAFKA_REPLAY_PG_SOCKET").unwrap());
    assert!(socket.is_absolute() && socket.join(".s.PGSQL.5432").exists());
    PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .port(5432)
                .username("raddle")
                .database("replay_fixture"),
        )
        .await
        .unwrap()
}

fn worker(store: Store) -> DurableEndpoint {
    let mut worker = DurableEndpoint::new(store, ENDPOINT, 1, RetryPolicy::default()).unwrap();
    worker
        .handle::<Input, _>(Arc::new(Handler), Arc::new(LocalOnlyFlush))
        .unwrap();
    worker
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires owned Kafka 4 and a disposable PostgreSQL socket"]
async fn replay_commits_custody_before_reopened_handler_receives_kafka_coordinates() {
    let topic = name("durable-replay");
    let specs = [TopicSpec::managed(topic.clone(), 2, 1).unwrap()];
    let client = settings();
    let admin = Admin::connect(&client).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let mut producer = config();
    producer.set("partitioner", "consistent");
    let publisher = Publisher::connect(
        ClientSettings::try_new(producer, Limits::default()).unwrap(),
        route(&topic),
    )
    .await
    .unwrap();
    let original = Envelope::encode(&Input(41))
        .unwrap()
        .with_header("topic".into(), "forged-topic".into())
        .unwrap()
        .with_header("partition".into(), "99".into())
        .unwrap()
        .with_header("offset".into(), "999".into())
        .unwrap()
        .with_header("tenant".into(), "forged-tenant".into())
        .unwrap()
        .with_header("destination".into(), "forged-route".into())
        .unwrap();
    let before_window = Envelope::encode(&Input(40)).unwrap();
    let rejected = Envelope::encode(&Input(42)).unwrap();
    for (offset, envelope) in [
        (0, &before_window),
        (1, &original),
        (2, &rejected),
        (3, &original),
    ] {
        // The real producer's consistent partitioner maps this key to partition 1.
        let receipt = publisher
            .publish_keyed("input", envelope, Some(b"a"))
            .await
            .unwrap();
        assert_eq!((receipt.partition, receipt.offset), (1, offset));
    }

    let group = format!("raddle-durable-live-{}", Uuid::new_v4());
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
    let mut receiver = Receiver::connect(settings(), subscription()).await.unwrap();
    let first = next(&mut receiver).await;
    assert_eq!(
        (first.message().partition(), first.message().offset()),
        (1, 0)
    );
    assert_eq!(
        receiver.complete(&first).await.unwrap(),
        Settlement::Committed
    );
    let live_before = committed(&group, &topic, 1).await;
    assert_eq!(live_before, Some(1));

    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    store.set_capacity(TENANT, 1).await.unwrap();
    sqlx::query(
        "CREATE TABLE replay_handled (id uuid PRIMARY KEY, envelope bytea NOT NULL, \
         value integer NOT NULL, topic text NOT NULL, partition integer NOT NULL, record_offset bigint NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.durable(ENDPOINT, store.clone()).unwrap();
    let endpoint = bus
        .build()
        .receiving_endpoint(
            ENDPOINT,
            TrustedOrigin::authenticated(TENANT, SOURCE, None).unwrap(),
        )
        .unwrap();
    let registered = worker(store.clone());
    let request = |start| {
        TopicReplayRequest::new(topic.clone())
            .with_partitions(&[1])
            .unwrap()
            .with_offsets(Some(start), Some(start + 1))
            .unwrap()
            .with_group_id(&group)
            .unwrap()
    };
    let live = subscription();
    let accepted = replay_topic(&client, &live, &request(1), &endpoint)
        .await
        .unwrap();
    assert_eq!(accepted.records_replayed, 1);
    let partition = &accepted.partitions[0];
    assert_eq!(
        (partition.partition, partition.start, partition.end),
        (1, 1, 2)
    );
    assert!(matches!(
        replay_topic(&client, &live, &request(2), &endpoint).await,
        Err(ReplayError::Partition { partition: 1, source })
            if matches!(*source, ReplayError::Dispatch {
                offset: 2, source: BusError::Storage(StorageError::Capacity)
            })
    ));
    let duplicate = replay_topic(&client, &live, &request(3), &endpoint)
        .await
        .unwrap();
    assert_eq!(duplicate.records_replayed, 1);
    let pending = store.statistics(TENANT).await.unwrap();
    assert_eq!(
        (pending.ready, pending.active, pending.completed),
        (1, 0, 0)
    );
    assert_eq!(store.statistics("forged-tenant").await.unwrap().ready, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM replay_handled")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    drop(registered);
    drop(endpoint);
    drop(store);
    pool.close().await;
    drop(pool);

    let pool = database().await;
    let store = Store::new(pool.clone());
    assert_eq!(store.statistics(TENANT).await.unwrap().ready, 1);
    let registered = worker(store.clone());
    assert_eq!(registered.run_once().await.unwrap(), 1);
    assert_eq!(registered.run_once().await.unwrap(), 0);
    let handled: (Uuid, Vec<u8>, i32, String, i32, i64) = sqlx::query_as(
        "SELECT id,envelope,value,topic,partition,record_offset FROM replay_handled",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        handled,
        (
            original.id(),
            original.to_vec().unwrap(),
            41,
            topic.as_str().into(),
            1,
            1
        )
    );
    let complete = store.statistics(TENANT).await.unwrap();
    assert_eq!(
        (complete.ready, complete.active, complete.completed),
        (0, 0, 1)
    );
    let live_after = committed(&group, &topic, 1).await;
    assert_eq!(live_after, live_before);
    println!(
        "durable_before_worker=ready:{} completed:{} quota_refused=(1,2) duplicate=(1,3) \
         reopened_handler=({},1,1) original_id={} completed={} live_before={live_before:?} live_after={live_after:?}",
        pending.ready,
        pending.completed,
        topic.as_str(),
        original.id(),
        complete.completed,
    );
    drop(registered);
    pool.close().await;
    receiver.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
