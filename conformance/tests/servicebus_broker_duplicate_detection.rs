//! Ordinary publishes into independently provisioned Switchyard queues and topics.

use std::{net::SocketAddr, process::Stdio, time::Duration};

use chrono::Utc;
use raddle::{
    transport::Transport,
    wire::{Envelope, WireMessage},
};
use raddle_servicebus::{Connection, HeldMessage, Receiver, Source};
use serde::{Deserialize, Serialize};
use tokio::{io::AsyncBufReadExt, process::Command};
use uuid::Uuid;

// Public fixture credentials for the private loopback broker.
const CONNECTION: &str = "Endpoint=sb://duplicates.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=raddle-public-fixture-key";
const ENABLED: &str = "with-detection";
const DISABLED: &str = "without-detection";
const TOPIC: &str = "events-with-detection";

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize, Serialize)]
struct Order {
    number: u32,
}

impl WireMessage for Order {
    const NAME: &'static str = "test.duplicate-order";
    const VERSION: u32 = 1;
}

async fn publish_triplet(connection: &Connection, routes: &[&str]) -> TestResult<[Envelope; 3]> {
    let publisher = connection
        .publisher(routes.iter().map(|&route| (route.into(), route.into())))
        .await?;
    let repeated_id = Uuid::new_v4();
    let now = Utc::now();
    let first = Envelope::with_identity(repeated_id, now, &Order { number: 1 })?
        .with_header("deduplication-id".into(), "same-application-key".into())?;
    let second = Envelope::with_identity(repeated_id, now, &Order { number: 2 })?.with_header(
        "deduplication-id".into(),
        "different-application-key".into(),
    )?;
    let distinct = Envelope::encode(&Order { number: 3 })?
        .with_header("deduplication-id".into(), "same-application-key".into())?;
    assert_ne!(repeated_id, distinct.id());
    for route in routes {
        for envelope in [&first, &second, &distinct] {
            publisher.publish(route, envelope).await?;
        }
    }
    publisher.close().await?;
    Ok([first, second, distinct])
}

async fn receive_expected(receiver: &mut Receiver, envelope: &Envelope) -> TestResult<HeldMessage> {
    let held = receiver
        .receive(1, Duration::from_secs(5))
        .await?
        .pop()
        .ok_or("expected another delivery")?;
    assert_eq!(
        held.native_message_id().as_deref(),
        Some(envelope.id().to_string().as_str())
    );
    assert_eq!(held.delivery_count(), Some(1));
    assert_eq!(held.data_body()?, envelope.to_vec()?);
    Ok(held)
}

async fn complete_expected(receiver: &mut Receiver, expected: &[&Envelope]) -> TestResult {
    for envelope in expected {
        let mut held = receive_expected(receiver, envelope).await?;
        receiver.complete(&mut held).await?;
        assert!(held.is_settled());
    }
    assert!(
        receiver
            .receive(1, Duration::from_millis(350))
            .await?
            .is_empty()
    );
    Ok(())
}

async fn exercise_queues(address: SocketAddr) -> TestResult {
    let connection = Connection::emulator(CONNECTION, address).await?;
    let [first, second, distinct] = publish_triplet(&connection, &[ENABLED, DISABLED]).await?;
    eprintln!("broker accepted all three individual publishes on each queue");

    let peer = Connection::emulator(CONNECTION, address).await?;
    for (queue, expected) in [
        (ENABLED, &[&first, &distinct][..]),
        (DISABLED, &[&first, &second, &distinct][..]),
    ] {
        let mut receiver = peer.receiver(Source::Queue(queue.into()), None, 0).await?;
        complete_expected(&mut receiver, expected).await?;
        eprintln!(
            "{queue}: completed {} expected deliveries and bounded receive found no remainder",
            expected.len()
        );
        receiver.close().await?;
    }
    peer.close().await?;
    connection.close().await?;
    Ok(())
}

fn subscription(name: &str) -> Source {
    Source::Subscription {
        topic: TOPIC.into(),
        subscription: name.into(),
    }
}

async fn exercise_topic(address: SocketAddr) -> TestResult {
    let publisher = Connection::emulator(CONNECTION, address).await?;
    let [first, _, distinct] = publish_triplet(&publisher, &[TOPIC]).await?;
    publisher.close().await?;
    eprintln!("topic accepted all three individual publishes before subscribers attached");

    let audit_peer = Connection::emulator(CONNECTION, address).await?;
    let reporting_peer = Connection::emulator(CONNECTION, address).await?;
    let mut audit = audit_peer.receiver(subscription("audit"), None, 0).await?;
    let mut reporting = reporting_peer
        .receiver(subscription("reporting"), None, 0)
        .await?;

    // The reporting peer can settle its copy while audit still holds its own.
    let mut audit_first = receive_expected(&mut audit, &first).await?;
    complete_expected(&mut reporting, &[&first, &distinct]).await?;
    assert!(!audit_first.is_settled());
    audit.complete(&mut audit_first).await?;
    assert!(audit_first.is_settled());
    complete_expected(&mut audit, &[&distinct]).await?;
    eprintln!(
        "audit and reporting each completed the first and distinct native IDs; neither received the repeated send"
    );

    reporting.close().await?;
    audit.close().await?;
    reporting_peer.close().await?;
    audit_peer.close().await?;
    Ok(())
}

async fn with_broker(exercise: impl AsyncFnOnce(SocketAddr) -> TestResult) -> TestResult {
    let mut broker = Command::new(env!("CARGO_BIN_EXE_switchyard_duplicate_detection_fixture"))
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut output =
        tokio::io::BufReader::new(broker.stdout.take().ok_or("missing broker stdout")?);
    let result = tokio::time::timeout(Duration::from_secs(75), async {
        let mut ready = String::new();
        output.read_line(&mut ready).await?;
        let address = ready.trim().parse()?;
        eprintln!(
            "Switchyard MemoryStore pid={} address={address}; detection window 60s",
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

#[tokio::test]
async fn duplicate_detection_suppresses_only_same_native_id_on_enabled_queue() -> TestResult {
    with_broker(exercise_queues).await
}

#[tokio::test]
async fn topic_duplicate_detection_precedes_fanout_to_each_subscription() -> TestResult {
    with_broker(exercise_topic).await
}
