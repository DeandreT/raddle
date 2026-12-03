//! Native AMQP redelivery across committed file-backed SQLite custody.

use std::{net::SocketAddr, process::Stdio, time::Duration};

use azservicebus::{
    ServiceBusClient, ServiceBusClientOptions, ServiceBusMessage, ServiceBusRetryOptions,
};
use chrono::Utc;
use fe2o3_amqp_types::{
    messaging::{ApplicationProperties, Data, Message, Properties},
    primitives::Timestamp,
};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_servicebus::{Connection, HeldMessage, Receiver, Source};
use raddle_sqlite::{Delivery, DeliveryKind, FailureDisposition, Store, Worker};
use serde::{Deserialize, Serialize};
use tokio::{io::AsyncBufReadExt, process::Command};
use uuid::Uuid;

// Public fixture credentials for the private loopback broker.
const CONNECTION: &str = "Endpoint=sb://ingress.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=raddle-public-fixture-key";
const QUEUE: &str = "orders";
const TENANT: &str = "warehouse";
const SUBSCRIPTION: &str = "book-orders";
const LOGICAL_HEADER: &str = "deduplication-id";
const LOGICAL_KEY: &str = "fixture-order";
const SENDER_TIME_MS: i64 = 1_000;
const WAIT: Duration = Duration::from_secs(5);

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Order {
    number: u32,
}

impl WireMessage for Order {
    const NAME: &'static str = "test.native-order";
    const VERSION: u32 = 1;
}

async fn send(address: SocketAddr, id: Uuid, body: &[u8]) -> TestResult {
    let options = ServiceBusClientOptions {
        custom_endpoint_address: Some(url::Url::parse(&format!("amqp://{address}"))?),
        retry_options: ServiceBusRetryOptions {
            max_retries: 0,
            try_timeout: WAIT,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut client =
        Box::pin(ServiceBusClient::unsecured().new_from_connection_string(CONNECTION, options))
            .await?;
    let mut sender = Box::pin(client.create_sender(QUEUE, Default::default())).await?;
    let message = Message::builder()
        .properties(
            Properties::builder()
                .message_id(id.to_string())
                .creation_time(Timestamp::from_milliseconds(SENDER_TIME_MS))
                .build(),
        )
        .application_properties(
            ApplicationProperties::builder()
                .insert(LOGICAL_HEADER, LOGICAL_KEY)
                .build(),
        )
        .body(Data::from(body))
        .build();
    Box::pin(sender.send_message(ServiceBusMessage::from_raw_amqp_message(message))).await?;
    Box::pin(sender.dispose()).await?;
    Box::pin(client.dispose()).await?;
    Ok(())
}

async fn receive(
    receiver: &mut Receiver,
    id: Uuid,
    count: u32,
    body: &[u8],
) -> TestResult<HeldMessage> {
    let held = receiver
        .receive(1, WAIT)
        .await?
        .pop()
        .ok_or("missing delivery")?;
    assert_eq!(
        held.native_message_id().as_deref(),
        Some(id.to_string().as_str())
    );
    assert_eq!(held.delivery_count(), Some(count));
    assert_eq!(held.data_body()?, body);
    assert!(!held.is_settled());
    Ok(held)
}

async fn commit_inbox(store: &Store, envelope: &Envelope) -> TestResult<Uuid> {
    let delivery = Delivery::new(DeliveryKind::Local, SUBSCRIPTION, envelope.created_at());
    let mut scope = store.begin().await?;
    let staged = scope
        .stage("servicebus.orders", TENANT, envelope, &[delivery])
        .await?;
    let [job] = staged.as_slice() else {
        return Err("expected one local inbox job".into());
    };
    scope.commit(Utc::now()).await?;
    Ok(*job)
}

async fn exercise(address: SocketAddr) -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("orders.sqlite");
    let store = Store::open(&path).await?;
    store.migrate().await?;
    let mut setup = store.begin().await?;
    sqlx::query("CREATE TABLE booked (number INTEGER NOT NULL, envelope_id TEXT NOT NULL)")
        .execute(setup.connection())
        .await?;
    setup.commit(Utc::now()).await?;

    let original_id = Uuid::new_v4();
    let body = br#"{"number":42}"#;
    let before_send = Utc::now().timestamp_millis();
    send(address, original_id, body).await?;
    let after_send = Utc::now().timestamp_millis();
    let connection = Connection::emulator(CONNECTION, address).await?;
    let mut receiver = connection
        .receiver(Source::Queue(QUEUE.into()), None, 0)
        .await?;
    let mut held = receive(&mut receiver, original_id, 1, body).await?;
    let original = held.decode_native_json::<Order>()?;
    assert_eq!(original.id(), original_id);
    assert_eq!(
        original.headers().get(LOGICAL_HEADER).map(String::as_str),
        Some(LOGICAL_KEY)
    );
    let created_at = original.created_at().timestamp_millis();
    assert_ne!(created_at, SENDER_TIME_MS);
    assert!((before_send..=after_send).contains(&created_at));
    let job = commit_inbox(&store, &original).await?;
    let state = store
        .inspect(TENANT, job)
        .await?
        .ok_or("missing committed job")?;
    assert_eq!((state.status.as_str(), state.attempts), ("ready", 0));
    receiver.abandon(&mut held).await?;
    assert!(held.is_settled());
    receiver.close().await?;
    connection.close().await?;
    store.close().await;

    let reopened = Store::open(&path).await?;
    let connection = Connection::emulator(CONNECTION, address).await?;
    let mut receiver = connection
        .receiver(Source::Queue(QUEUE.into()), None, 0)
        .await?;
    let mut redelivery = receive(&mut receiver, original_id, 2, body).await?;
    let repeated = redelivery.decode_native_json::<Order>()?;
    assert_eq!(repeated.to_vec()?, original.to_vec()?);
    assert_eq!(commit_inbox(&reopened, &repeated).await?, job);
    let state = reopened
        .inspect(TENANT, job)
        .await?
        .ok_or("missing original job")?;
    assert_eq!((state.status.as_str(), state.attempts), ("ready", 0));
    receiver.complete(&mut redelivery).await?;
    assert!(redelivery.is_settled());
    eprintln!(
        "confirmed abandon led to delivery count 2; identical native envelope reused ready job before broker completion"
    );

    let other_id = Uuid::new_v4();
    let other_body = br#"{"number":43}"#;
    send(address, other_id, other_body).await?;
    let mut other = receive(&mut receiver, other_id, 1, other_body).await?;
    let other_job = commit_inbox(&reopened, &other.decode_native_json::<Order>()?).await?;
    assert_ne!(other_job, job);
    receiver.complete(&mut other).await?;
    assert!(
        receiver
            .receive(1, Duration::from_millis(250))
            .await?
            .is_empty()
    );
    receiver.close().await?;
    connection.close().await?;

    // Both physical messages carry the same logical header. This ordinary
    // handler has no logical claim, so only inbox admission can suppress a repeat.
    let mut worker = Worker::try_new(reopened.clone(), Duration::from_secs(10))?;
    worker.handle::<Order, _>(SUBSCRIPTION, Codecs::default(), |order, scope| {
        Box::pin(async move {
            let envelope = scope
                .envelope()
                .map_err(|_| FailureDisposition::Reject)?
                .ok_or(FailureDisposition::Reject)?;
            sqlx::query("INSERT INTO booked VALUES (?,?)")
                .bind(i64::from(order.number))
                .bind(envelope.id().to_string())
                .execute(scope.connection())
                .await
                .map_err(|_| FailureDisposition::Retry)?;
            Ok(())
        })
    })?;
    for id in [job, other_job] {
        assert!(worker.run_once().await?);
        let state = reopened
            .inspect(TENANT, id)
            .await?
            .ok_or("missing completed job")?;
        assert_eq!((state.status.as_str(), state.attempts), ("completed", 1));
    }
    assert!(!worker.run_once().await?);
    let mut scope = reopened.begin().await?;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM raddle_jobs")
        .fetch_one(scope.connection())
        .await?;
    assert_eq!(count, 2);
    let effects: Vec<(i64, String)> =
        sqlx::query_as("SELECT number,envelope_id FROM booked ORDER BY number")
            .fetch_all(scope.connection())
            .await?;
    assert_eq!(
        effects,
        vec![(42, original_id.to_string()), (43, other_id.to_string())]
    );
    scope.rollback().await?;
    reopened.close().await;
    directory.close()?;
    eprintln!("ordinary SQLite handler committed one effect per physical job");
    Ok(())
}

#[tokio::test]
async fn native_redelivery_reuses_committed_sqlite_custody() -> TestResult {
    let mut broker = Command::new(env!("CARGO_BIN_EXE_switchyard_ingress_fixture"))
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut output =
        tokio::io::BufReader::new(broker.stdout.take().ok_or("missing broker stdout")?);
    let result = tokio::time::timeout(Duration::from_secs(75), async {
        let mut ready = String::new();
        output.read_line(&mut ready).await?;
        let address: SocketAddr = ready.trim().parse()?;
        eprintln!(
            "Switchyard MemoryStore pid={} address={address}",
            broker.id().ok_or("missing broker pid")?
        );
        exercise(address).await
    })
    .await;
    broker.kill().await?;
    assert!(broker.try_wait()?.is_some());
    eprintln!("Switchyard stopped and reaped");
    result?
}
