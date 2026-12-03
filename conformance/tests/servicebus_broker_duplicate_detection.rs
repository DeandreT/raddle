//! Ordinary publishes into independently provisioned Switchyard queues.

use std::{net::SocketAddr, process::Stdio, time::Duration};

use chrono::Utc;
use raddle::{
    transport::Transport,
    wire::{Envelope, WireMessage},
};
use raddle_servicebus::{Connection, Source};
use serde::{Deserialize, Serialize};
use tokio::{io::AsyncBufReadExt, process::Command};
use uuid::Uuid;

// Public fixture credentials for the private loopback broker.
const CONNECTION: &str = "Endpoint=sb://duplicates.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=raddle-public-fixture-key";
const ENABLED: &str = "with-detection";
const DISABLED: &str = "without-detection";

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize, Serialize)]
struct Order {
    number: u32,
}

impl WireMessage for Order {
    const NAME: &'static str = "test.duplicate-order";
    const VERSION: u32 = 1;
}

async fn exercise(address: SocketAddr) -> TestResult {
    let connection = Connection::emulator(CONNECTION, address).await?;
    let publisher = connection
        .publisher([
            (ENABLED.into(), ENABLED.into()),
            (DISABLED.into(), DISABLED.into()),
        ])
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
    for route in [ENABLED, DISABLED] {
        for envelope in [&first, &second, &distinct] {
            publisher.publish(route, envelope).await?;
        }
    }
    publisher.close().await?;
    eprintln!("broker accepted all three individual publishes on each queue");

    let peer = Connection::emulator(CONNECTION, address).await?;
    for (queue, expected) in [
        (ENABLED, &[&first, &distinct][..]),
        (DISABLED, &[&first, &second, &distinct][..]),
    ] {
        let mut receiver = peer.receiver(Source::Queue(queue.into()), None, 0).await?;
        for envelope in expected {
            let mut held = receiver
                .receive(1, Duration::from_secs(5))
                .await?
                .pop()
                .ok_or_else(|| format!("expected another delivery on {queue}"))?;
            assert_eq!(
                held.native_message_id().as_deref(),
                Some(envelope.id().to_string().as_str())
            );
            assert_eq!(held.delivery_count(), Some(1));
            assert_eq!(held.data_body()?, envelope.to_vec()?);
            receiver.complete(&mut held).await?;
            assert!(held.is_settled());
        }
        assert!(
            receiver
                .receive(1, Duration::from_millis(350))
                .await?
                .is_empty()
        );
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

#[tokio::test]
async fn duplicate_detection_suppresses_only_same_native_id_on_enabled_queue() -> TestResult {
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
