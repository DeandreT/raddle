use std::net::SocketAddr;
use std::time::Duration;

use azservicebus::{ServiceBusClient, ServiceBusClientOptions, ServiceBusRetryOptions};
use chrono::Utc;
use raddle::transport::Transport;
use raddle::wire::Envelope;
use raddle_servicebus::topology::{Definition, Topology, TopologyError};
use raddle_servicebus::{Connection, Source};
use uuid::Uuid;

use super::{CONNECTION, Fixture, Order, TestResult, run_startup};

const HISTORY_SECONDS: u32 = 60;
const WAIT: Duration = Duration::from_secs(5);

fn definition(name: &str, history: Option<u32>) -> Definition {
    Definition::Queue {
        name: name.into(),
        duplicate_history_seconds: history,
    }
}

// Main's HeldMessage doesn't expose native metadata. Peek independently on the
// same AMQP data plane to verify the broker's MessageId and raw body without locks.
async fn check_native_ids(amqp: SocketAddr, queue: &str, expected: &[&Envelope]) -> TestResult {
    let options = ServiceBusClientOptions {
        custom_endpoint_address: Some(url::Url::parse(&format!("amqp://{amqp}"))?),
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
    let mut receiver =
        Box::pin(client.create_receiver_for_queue(queue, Default::default())).await?;
    let peeked = Box::pin(receiver.peek_messages(4, Some(0))).await?;
    assert_eq!(peeked.len(), expected.len(), "{queue}");
    for (message, envelope) in peeked.iter().zip(expected) {
        assert_eq!(
            message.message_id().as_deref(),
            Some(envelope.id().to_string().as_str())
        );
        assert_eq!(message.body()?, envelope.to_vec()?);
    }
    Box::pin(receiver.dispose()).await?;
    Box::pin(client.dispose()).await?;
    Ok(())
}

async fn receive_and_settle(
    connection: &Connection,
    queue: &str,
    expected: &[&Envelope],
) -> TestResult {
    let mut receiver = connection
        .receiver(Source::Queue(queue.into()), None, 0)
        .await?;
    for envelope in expected {
        let mut held = receiver
            .receive(1, WAIT)
            .await?
            .pop()
            .ok_or("missing queue delivery")?;
        assert_eq!(held.decode()?.to_vec()?, envelope.to_vec()?);
        receiver.complete(&mut held).await?;
        assert!(held.is_settled());
    }
    assert!(
        receiver
            .receive(1, Duration::from_millis(350))
            .await?
            .is_empty()
    );
    receiver.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an empty local Switchyard with Atom HTTPS and a separate AMQP SAS listener"]
async fn startup_created_queue_deduplicates_by_native_message_id() -> TestResult {
    let fixture = Fixture::from_environment()?;
    tokio::time::timeout(Duration::from_secs(45), async {
        let suffix = Uuid::new_v4().simple();
        let enabled = format!("detect-{suffix}");
        let control = format!("control-{suffix}");
        let topology = || Topology::new([
            definition(&enabled, Some(HISTORY_SECONDS)),
            definition(&control, None),
        ]);
        run_startup(&fixture, topology()?).await?;
        // The repeated startup GET verifies the stored enablement and history.
        run_startup(&fixture, topology()?).await?;
        for incorrect in [
            definition(&enabled, None),
            definition(&enabled, Some(120)),
            definition(&control, Some(HISTORY_SECONDS)),
        ] {
            let plan = Topology::new([incorrect])?;
            assert!(matches!(
                fixture.admin.ensure(&plan, &fixture.bearer).await,
                Err(TopologyError::DefinitionMismatch)
            ));
        }
        eprintln!("Atom readback: enabled queue has a 60-second history; control disabled; contradictory settings refused");

        let connection = Connection::emulator(CONNECTION, fixture.amqp).await?;
        let publisher = connection.publisher([
            ("enabled".into(), enabled.clone()),
            ("disabled".into(), control.clone()),
        ]).await?;
        let id = Uuid::new_v4();
        let now = Utc::now();
        let first = Envelope::with_identity(id, now, &Order)?
            .with_header("deduplication-id".into(), "key-a".into())?;
        let duplicate = Envelope::with_identity(id, now, &Order)?
            .with_header("deduplication-id".into(), "key-b".into())?;
        let distinct = Envelope::encode(&Order)?
            .with_header("deduplication-id".into(), "key-a".into())?;
        assert_ne!(id, distinct.id());
        for alias in ["enabled", "disabled"] {
            for envelope in [&first, &duplicate, &distinct] {
                publisher.publish(alias, envelope).await?;
            }
        }
        publisher.close().await?;
        eprintln!("ordinary Raddle publisher: all six sends accepted; repeated native ID={id}, distinct native ID={}", distinct.id());

        for (queue, expected) in [
            (enabled.as_str(), &[&first, &distinct][..]),
            (control.as_str(), &[&first, &duplicate, &distinct][..]),
        ] {
            check_native_ids(fixture.amqp, queue, expected).await?;
            receive_and_settle(&connection, queue, expected).await?;
            eprintln!("{queue}: peek verified native MessageIds and bytes; Raddle completed {} deliveries with no remainder", expected.len());
        }
        connection.close().await?;
        Ok(())
    }).await?
}
