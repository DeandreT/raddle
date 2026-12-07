use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::time::Duration;

use raddle::wire::{Codecs, Envelope, EnvelopeLimits};
use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, Error, Limits, Membership, Publisher,
    Received, Receiver, Record, Settlement, TopicSpec,
};
use raddle_postgres::{Delivery, DeliveryKind, HandlerFailure, RetryPolicy, Store, Worker};
use rdkafka::message::Message;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

use super::{Input, config, custody::committed, name, next, route, settings};

async fn admit(store: &Store, held: &Received) -> Uuid {
    let record = held.message();
    let envelope =
        Envelope::from_slice(record.payload().unwrap(), EnvelopeLimits::default()).unwrap();
    let key = format!("{}:{}", record.partition(), record.offset());
    let mut scope = store.begin().await.unwrap();
    let accepted = scope
        .stage_idempotent(
            record.topic(),
            "socket-tenant",
            &key,
            &envelope,
            &[Delivery::new(
                DeliveryKind::Local,
                "apply",
                envelope.created_at(),
            )],
        )
        .await
        .unwrap();
    scope.commit(chrono::Utc::now()).await.unwrap();
    accepted
}

async fn control_first_members_connection(command: [u8; 4]) {
    let controller = std::env::var("RADDLE_KAFKA_MEMBER_CUT").unwrap();
    tokio::task::spawn_blocking(move || {
        let mut socket = UnixStream::connect(controller).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        socket.write_all(&command).unwrap();
        let mut response = [0; 4];
        socket.read_exact(&mut response).unwrap();
        assert_eq!(response, command);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires own isolated Kafka member relay and PostgreSQL Unix socket"]
async fn postgres_admission_survives_first_members_socket_loss() {
    let postgres = std::env::var("RADDLE_KAFKA_CUSTODY_PG_SOCKET").unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(
            PgConnectOptions::new()
                .socket(postgres)
                .username(&std::env::var("USER").unwrap())
                .database("postgres"),
        )
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE socket_custody_effect (message_id uuid, tenant text, value bigint)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Input, _>("apply", Codecs::default(), |input, scope| {
            Box::pin(async move {
                let id = scope
                    .envelope()
                    .map_err(|_| HandlerFailure::Reject)?
                    .ok_or(HandlerFailure::Reject)?
                    .id();
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                sqlx::query("INSERT INTO socket_custody_effect VALUES ($1,$2,$3)")
                    .bind(id)
                    .bind(tenant)
                    .bind(i64::from(input.0))
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();

    let topic = name("socket-custody");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    let envelope = Envelope::encode(&Input(42)).unwrap();
    let bytes = envelope.to_vec().unwrap();
    publisher
        .publish_record("input", Record::value(None, &bytes, &[]))
        .await
        .unwrap();

    let group = format!("socket-custody-{}", Uuid::new_v4());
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
    let relay = std::env::var("RADDLE_KAFKA_MEMBER_RELAY").unwrap();
    assert!(relay.starts_with("127.0.0.1:"));
    let mut relay_config = config();
    assert_ne!(relay_config.get("bootstrap.servers"), Some(relay.as_str()));
    relay_config
        .set("bootstrap.servers", relay)
        .set("session.timeout.ms", "7500");
    let relay_settings = ClientSettings::try_new(
        relay_config,
        Limits {
            deadline: Duration::from_secs(20),
            ..Limits::default()
        },
    )
    .unwrap();
    let mut first = Receiver::connect(relay_settings, subscription())
        .await
        .unwrap();
    let held = next(&mut first).await;
    assert_eq!(held.message().offset(), 0);
    assert_eq!(admit(&store, &held).await, envelope.id());
    assert_eq!(committed(&group, &topic, 0).await, None);

    control_first_members_connection(*b"cut\n").await;
    let old_settlement = first.complete(&held).await;
    assert!(
        matches!(old_settlement, Err(Error::Uncertain | Error::Stale)),
        "{old_settlement:?}"
    );
    assert_eq!(committed(&group, &topic, 0).await, None);
    println!("isolated_member_settlement={old_settlement:?} broker_offset=None");

    let mut successor = Receiver::connect(settings(), subscription()).await.unwrap();
    let replayed = next(&mut successor).await;
    assert_eq!(replayed.message().offset(), held.message().offset());
    assert_eq!(replayed.message().payload(), Some(bytes.as_slice()));
    assert_eq!(admit(&store, &replayed).await, envelope.id());
    assert_eq!(committed(&group, &topic, 0).await, None);
    assert_eq!(
        successor.complete(&replayed).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(1));
    assert!(successor.complete(&held).await.is_err());
    // Reconnect the isolated old lane only after the replacement has settled.
    // Native close may outlast the adapter's request deadline on a dead socket.
    control_first_members_connection(*b"up!\n").await;
    assert!(first.complete(&held).await.is_err());
    let _ = tokio::time::timeout(Duration::from_secs(40), first.shutdown())
        .await
        .unwrap();
    assert_eq!(committed(&group, &topic, 0).await, Some(1));

    assert_eq!(worker.run_once(10).await.unwrap(), 1);
    assert_eq!(worker.run_once(10).await.unwrap(), 0);
    let effects = sqlx::query_as::<_, (Uuid, String, i64)>(
        "SELECT message_id,tenant,value FROM socket_custody_effect",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(effects, [(envelope.id(), "socket-tenant".into(), 42)]);
    successor.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
    pool.close().await;
    println!(
        "socket cut left the old commit unconfirmed; replacement recovered the exact offset, confirmed next position 1, and one registered effect used prior PostgreSQL admission"
    );
}
