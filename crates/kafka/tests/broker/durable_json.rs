use std::sync::Arc;
use std::time::Duration;

use raddle::wire::Envelope;
use raddle::{KafkaRecordCoordinates, RuntimeBuilder};
use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, DurableJsonListener, Error,
    ForeignScope, Limits, ListenerError, Membership, RawJson, Receiver, Settlement, TopicSpec,
};
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, DurableEndpoint, MessageContext, TrustedOrigin,
};
use raddle_postgres::{Error as StorageError, RetryPolicy, Scope, Store};
use raddle_serialization::{EndpointCodecs, Limits as CodecLimits, Registry};
use rdkafka::message::{Header, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use sqlx::PgPool;
use uuid::Uuid;

use super::{Input, config, custody::committed, name, next, settings};

const INBOX: &str = "json-orders";
const TENANT: &str = "north";
const CLUSTER: &str = "supplier";

struct Apply;

impl ScopedHandler<Input> for Apply {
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
            let coordinates = context.kafka_coordinates().unwrap();
            assert_eq!(context.origin().tenant(), TENANT);
            assert_eq!(context.origin().source(), "orders-ingress");
            assert_eq!(input.0, 47);
            sqlx::query("INSERT INTO applied VALUES ($1,$2,$3,$4)")
                .bind(context.envelope().id())
                .bind(coordinates.topic())
                .bind(coordinates.partition())
                .bind(coordinates.offset())
                .execute(scope.connection())
                .await?;
            Ok(HandlerOutput::reply(()))
        })
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires isolated Kafka 4 and disposable PostgreSQL via DATABASE_URL"]
async fn durable_json_rechecks_custody_before_settling_redelivery(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE applied (id uuid PRIMARY KEY, topic text, part integer, pos bigint)")
        .execute(&pool)
        .await
        .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable(INBOX, store.clone()).unwrap();
    let bus = builder.build();
    let mut worker = DurableEndpoint::new(store, INBOX, 1, RetryPolicy::default()).unwrap();
    worker
        .handle::<Input, _>(Arc::new(Apply), Arc::new(LocalOnlyFlush))
        .unwrap();
    let mut registry = Registry::default();
    registry.json::<Input>().unwrap();
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), CodecLimits::default()).unwrap());
    let topic = name("durable-json");
    let group = format!("reader-{}", Uuid::new_v4());
    let identity = ForeignScope::new(CLUSTER, TENANT, &group).unwrap();
    let bind = |receiver: &Receiver, headers: Vec<String>| {
        let origin = TrustedOrigin::authenticated(TENANT, "orders-ingress", None).unwrap();
        DurableJsonListener::new(
            receiver,
            CLUSTER,
            topic.clone(),
            bus.receiving_endpoint(INBOX, origin).unwrap(),
            RawJson::new::<Input>(codecs.clone(), headers).unwrap(),
        )
        .unwrap()
    };
    let subscribe = || {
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
    let admin = Admin::connect(&settings()).await.unwrap();
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    admin.declare(&specs).await.unwrap();
    let producer: FutureProducer = config().create().unwrap();
    let timestamp = chrono::Utc::now().timestamp_millis();
    for offset in 0..2 {
        let headers = OwnedHeaders::new()
            .insert(Header {
                key: "tenant-id",
                value: Some("forged"),
            })
            .insert(Header {
                key: "label",
                value: Some("allowed"),
            });
        let sent = producer
            .send(
                FutureRecord::to(topic.as_str())
                    .partition(0)
                    .key("same")
                    .payload("47")
                    .timestamp(timestamp)
                    .headers(headers),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        assert_eq!(sent.offset, offset);
    }
    let mut client = config();
    client.set("group.id", group.as_str());
    let mut first = Receiver::connect(
        ClientSettings::try_new(client, Limits::default()).unwrap(),
        subscribe(),
    )
    .await
    .unwrap();
    let old = bind(&first, vec!["label".into()]);
    let original = next(&mut first).await;
    assert_eq!(original.message().offset(), 0);
    let id = identity.id(&original);
    old.dispatch_current(&original).await.unwrap();
    let job = "SELECT id,envelope FROM raddle_jobs WHERE message_id=$1 AND status='ready'";
    let initial: (Uuid, Vec<u8>) = sqlx::query_as(job).bind(id).fetch_one(&pool).await.unwrap();
    let envelope = Envelope::from_slice(&initial.1, Default::default()).unwrap();
    assert_eq!(envelope.id(), id);
    assert_eq!(envelope.headers().len(), 1);
    assert_eq!(envelope.headers()["label"], "allowed");
    // A different body under the same retained identity and coordinates must
    // still conflict. The receiver alone owns the outstanding Kafka offset.
    let origin = TrustedOrigin::authenticated(TENANT, "orders-ingress", None).unwrap();
    let changed = envelope.rebody(&Input(48), Default::default()).unwrap();
    assert!(matches!(
        bus.receiving_endpoint(INBOX, origin)
            .unwrap()
            .dispatch_kafka(
                changed,
                KafkaRecordCoordinates::try_new(topic.as_str(), 0, 0).unwrap()
            )
            .await,
        Err(BusError::Storage(StorageError::IdentityConflict))
    ));
    assert_eq!(committed(&group, &topic, 0).await, None);
    first.shutdown().await.unwrap();

    // The new receiver owns the same physical offset. Neither the old listener
    // nor a changed projection may silently acknowledge its retained identity.
    let mut receiver = Receiver::connect(settings(), subscribe()).await.unwrap();
    let replay = next(&mut receiver).await;
    assert_eq!(replay.message().offset(), 0);
    assert!(matches!(
        old.dispatch_current(&replay).await,
        Err(ListenerError::Record(Error::Stale))
    ));
    assert!(matches!(
        bind(&receiver, vec![]).dispatch_current(&replay).await,
        Err(ListenerError::Dispatch(BusError::Storage(
            StorageError::IdentityConflict
        )))
    ));
    assert_eq!(committed(&group, &topic, 0).await, None);
    let listener = bind(&receiver, vec!["label".into()]);
    listener.dispatch_current(&replay).await.unwrap();
    let retained: (Uuid, Vec<u8>) = sqlx::query_as(job).bind(id).fetch_one(&pool).await.unwrap();
    assert_eq!(retained, initial);
    assert_eq!(
        receiver.complete(&replay).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(1));

    let second = next(&mut receiver).await;
    assert_eq!(second.message().offset(), 1);
    let second_id = identity.id(&second);
    assert_ne!(id, second_id);
    listener.dispatch_current(&second).await.unwrap();
    assert_eq!(
        receiver.complete(&second).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(2));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM applied")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(worker.run_once().await.unwrap(), 1);
    assert_eq!(worker.run_once().await.unwrap(), 1);
    // Replay through the existing standalone mapper after execution. The
    // retained job must still match, without adding another worker delivery.
    let mapped = RawJson::new::<Input>(codecs.clone(), ["label".into()])
        .unwrap()
        .decode(&replay, &identity, None, chrono::DateTime::UNIX_EPOCH)
        .unwrap()
        .unwrap();
    let origin = TrustedOrigin::authenticated(TENANT, "orders-ingress", None).unwrap();
    bus.receiving_endpoint(INBOX, origin)
        .unwrap()
        .dispatch_kafka(
            mapped,
            KafkaRecordCoordinates::try_new(topic.as_str(), 0, 0).unwrap(),
        )
        .await
        .unwrap();
    let completed: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM raddle_jobs WHERE message_id=$1 AND status='completed'")
            .bind(id)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(completed, [initial.0]);
    assert_eq!(worker.run_once().await.unwrap(), 0);
    let effects: Vec<(Uuid, String, i32, i64)> =
        sqlx::query_as("SELECT id,topic,part,pos FROM applied ORDER BY pos")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        effects,
        [
            (id, topic.as_str().to_owned(), 0, 0),
            (second_id, topic.as_str().to_owned(), 0, 1)
        ]
    );
    receiver.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires isolated Kafka 4 and disposable PostgreSQL via DATABASE_URL"]
async fn v7_headers_survive_reconnect_and_completed_inbox_redelivery(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE applied (id uuid PRIMARY KEY, topic text, part integer, pos bigint)")
        .execute(&pool)
        .await
        .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable(INBOX, store.clone()).unwrap();
    let bus = builder.build();
    let mut registry = Registry::default();
    registry.json::<Input>().unwrap();
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), CodecLimits::default()).unwrap());
    let topic = name("v7-json");
    let group = format!("reader-{}", Uuid::new_v4());
    let scope = ForeignScope::new(CLUSTER, TENANT, &group).unwrap();
    let bind = |receiver: &Receiver, headers| {
        let origin = TrustedOrigin::authenticated(TENANT, "orders-ingress", None).unwrap();
        DurableJsonListener::new(
            receiver,
            CLUSTER,
            topic.clone(),
            bus.receiving_endpoint(INBOX, origin).unwrap(),
            RawJson::new::<Input>(codecs.clone(), headers)
                .unwrap()
                .with_wolverine_v7_headers(),
        )
        .unwrap()
    };
    let subscribe = || {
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
    let admin = Admin::connect(&settings()).await.unwrap();
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    admin.declare(&specs).await.unwrap();
    let producer: FutureProducer = config().create().unwrap();
    let headers = [
        ("label", Some("first")),
        ("label", Some("second")),
        ("masked", None),
        ("masked", Some("late")),
        ("tenant-id", Some("other")),
        ("wolverine-kafka-record-key", Some("fake")),
    ]
    .into_iter()
    .fold(OwnedHeaders::new(), |headers, (key, value)| {
        headers.insert(Header { key, value })
    });
    producer
        .send(
            FutureRecord::to(topic.as_str())
                .partition(0)
                .key("real")
                .payload("47")
                .headers(headers),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    let selected = || vec![String::from("label"), String::from("masked")];
    let mut first = Receiver::connect(settings(), subscribe()).await.unwrap();
    let record = next(&mut first).await;
    let id = scope.id(&record);
    bind(&first, selected())
        .dispatch_current(&record)
        .await
        .unwrap();
    let query = "SELECT id,envelope FROM raddle_jobs WHERE message_id=$1";
    let initial: (Uuid, Vec<u8>) = sqlx::query_as(query)
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mapped = Envelope::from_slice(&initial.1, Default::default()).unwrap();
    assert_eq!(mapped.id(), id);
    assert_eq!(mapped.headers().len(), 2);
    assert_eq!(mapped.headers()["label"], "first");
    assert_eq!(mapped.headers()["wolverine-kafka-record-key"], "real");
    first.shutdown().await.unwrap();

    let mut worker = DurableEndpoint::new(store, INBOX, 1, RetryPolicy::default()).unwrap();
    worker
        .handle::<Input, _>(Arc::new(Apply), Arc::new(LocalOnlyFlush))
        .unwrap();
    assert_eq!(worker.run_once().await.unwrap(), 1);
    let mut second = Receiver::connect(settings(), subscribe()).await.unwrap();
    let replay = next(&mut second).await;
    assert_eq!(scope.id(&replay), id);
    assert!(matches!(
        bind(&second, Vec::new()).dispatch_current(&replay).await,
        Err(ListenerError::Dispatch(BusError::Storage(
            StorageError::IdentityConflict
        )))
    ));
    assert_eq!(committed(&group, &topic, 0).await, None);
    bind(&second, selected())
        .dispatch_current(&replay)
        .await
        .unwrap();
    let retained: (Uuid, Vec<u8>) = sqlx::query_as(query)
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(initial, retained);
    assert_eq!(worker.run_once().await.unwrap(), 0);
    assert_eq!(
        second.complete(&replay).await.unwrap(),
        Settlement::Committed
    );
    second.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
