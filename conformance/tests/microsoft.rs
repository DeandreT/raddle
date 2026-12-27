//! Opt-in conformance against Microsoft's official local Service Bus emulator.

mod common;
#[path = "support/microsoft.rs"]
mod fixture;

use std::time::{Duration, SystemTime};

use raddle::transport::Transport;
use raddle::wire::Envelope;
use raddle_servicebus::{Connection, DeadLetterDiagnostics, SessionRenewal, Source};

use common::{Order, TestResult};
use fixture::{connection_string, endpoint};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated official emulator and RADDLE_MICROSOFT_TEST_ENDPOINT"]
async fn official_emulator_satisfies_the_shared_adapter_contract() -> TestResult {
    eprintln!("official emulator: connecting");
    let endpoint = endpoint()?;
    let connection = Connection::emulator(&connection_string(endpoint)?, endpoint).await?;
    let result =
        tokio::time::timeout(Duration::from_secs(120), common::exercise(&connection)).await;
    let closed = connection.close().await;
    result??;
    closed?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated official emulator and RADDLE_MICROSOFT_TEST_ENDPOINT"]
async fn official_emulator_preserves_native_dead_letter_diagnostics() -> TestResult {
    let endpoint = endpoint()?;
    let connection = Connection::emulator(&connection_string(endpoint)?, endpoint).await?;
    let result = tokio::time::timeout(Duration::from_secs(60), async {
        let publisher = connection
            .publisher([("send".into(), "events".into())])
            .await?;
        let mut receiver = connection
            .receiver(
                Source::Subscription {
                    topic: "events".into(),
                    subscription: "audit".into(),
                },
                None,
                0,
            )
            .await?;
        let envelope = Envelope::encode(&Order { number: 101 })?;
        publisher.publish("send", &envelope).await?;
        let wait = Duration::from_secs(10);
        let mut batch = receiver.receive(1, wait).await?;
        let held = batch.first_mut().ok_or("missing delivery to dead-letter")?;
        assert_eq!(held.decode()?.id(), envelope.id());
        receiver
            .dead_letter_with_diagnostics(
                held,
                DeadLetterDiagnostics {
                    exception_type: "synthetic-rejection",
                    exception_message: "synthetic processing failure",
                    exception_stack: Some("test fixture"),
                    original_destination: "events/audit",
                },
            )
            .await?;
        assert!(held.is_settled());
        receiver.close().await?;

        let mut dead = connection
            .receiver(
                Source::SubscriptionDeadLetters {
                    topic: "events".into(),
                    subscription: "audit".into(),
                },
                None,
                0,
            )
            .await?;
        let mut batch = dead.receive(1, wait).await?;
        let held = batch.first_mut().ok_or("missing dead-lettered delivery")?;
        assert_eq!(held.decode()?.id(), envelope.id());
        let metadata = held.dead_letter_metadata();
        assert_eq!(metadata.reason, Some("synthetic-rejection"));
        assert_eq!(metadata.description, Some("synthetic processing failure"));
        assert_eq!(metadata.exception_type, metadata.reason);
        assert_eq!(metadata.exception_message, metadata.description);
        assert_eq!(metadata.exception_stack, Some("test fixture"));
        assert_eq!(metadata.original_destination, Some("events/audit"));
        chrono::DateTime::parse_from_rfc3339(metadata.failed_at.ok_or("missing failure time")?)?;
        dead.complete(held).await?;
        dead.close().await?;
        publisher.close().await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await;
    let closed = connection.close().await;
    result??;
    closed?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated official emulator and RADDLE_MICROSOFT_TEST_ENDPOINT"]
async fn official_emulator_schedules_and_cancels_native_deliveries() -> TestResult {
    let endpoint = endpoint()?;
    let connection_string = connection_string(endpoint)?;
    tokio::time::timeout(Duration::from_secs(60), async {
        let connection = Connection::emulator(&connection_string, endpoint).await?;
        let publisher = connection
            .publisher([
                ("queue".into(), "orders".into()),
                ("topic".into(), "events".into()),
            ])
            .await?;
        let queue_message = Envelope::encode(&Order { number: 92 })?;
        let topic_message = Envelope::encode(&Order { number: 93 })?;
        let cancelled_message = Envelope::encode(&Order { number: 94 })?;
        let enqueue_at = SystemTime::now() + Duration::from_secs(10);
        let cancelled = publisher
            .schedule_at("queue", &cancelled_message, enqueue_at)
            .await?;
        publisher.cancel_scheduled(&cancelled).await?;
        publisher
            .schedule_at("queue", &queue_message, enqueue_at)
            .await?;
        publisher
            .schedule_at("topic", &topic_message, enqueue_at)
            .await?;
        publisher.close().await?;
        connection.close().await?;

        let connection = Connection::emulator(&connection_string, endpoint).await?;
        let mut queue = connection
            .receiver(Source::Queue("orders".into()), None, 0)
            .await?;
        let mut subscription = connection
            .receiver(
                Source::Subscription {
                    topic: "events".into(),
                    subscription: "audit".into(),
                },
                None,
                0,
            )
            .await?;
        let early_wait = Duration::from_millis(150);
        assert!(SystemTime::now() + early_wait < enqueue_at);
        let (queue_early, topic_early) = tokio::join!(
            queue.receive(1, early_wait),
            subscription.receive(1, early_wait)
        );
        assert!(queue_early?.is_empty());
        assert!(topic_early?.is_empty());
        for (receiver, expected) in [
            (&mut queue, queue_message),
            (&mut subscription, topic_message),
        ] {
            let mut batch = receiver.receive(1, Duration::from_secs(20)).await?;
            let held = batch.first_mut().ok_or("missing scheduled delivery")?;
            assert!(SystemTime::now() >= enqueue_at);
            assert_eq!(held.decode()?.id(), expected.id());
            receiver.complete(held).await?;
        }
        assert!(queue.receive(1, Duration::from_secs(1)).await?.is_empty());
        queue.close().await?;
        subscription.close().await?;
        connection.close().await?;
        Ok(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the official emulator fixture with its five-second session-lease-probe queue"]
async fn official_emulator_renews_session_custody_for_an_inflight_delivery() -> TestResult {
    let endpoint = endpoint()?;
    let connection = Connection::emulator(&connection_string(endpoint)?, endpoint).await?;
    let result = tokio::time::timeout(Duration::from_secs(45), async {
        let queue = "session-lease-probe";
        let envelope = Envelope::encode(&Order { number: 102 })?
            .with_header("session-id".into(), "session-lease-test".into())?;
        let publisher = connection
            .publisher([("send".into(), queue.into())])
            .await?;
        publisher.publish("send", &envelope).await?;
        let mut receiver = connection
            .next_session_receiver(Source::Queue(queue.into()), 0)
            .await?;
        assert_eq!(receiver.session_id(), Some("session-lease-test"));
        let mut batch = receiver.receive(1, Duration::from_secs(10)).await?;
        let held = batch.first_mut().ok_or("missing session delivery")?;
        assert_eq!(held.decode()?.id(), envelope.id());
        receiver
            .with_session_renewal(
                SessionRenewal {
                    interval: Duration::from_millis(750),
                    maximum_duration: Duration::from_secs(15),
                },
                tokio::time::sleep(Duration::from_secs(7)),
            )
            .await?;
        receiver.complete(held).await?;
        assert!(held.is_settled());
        receiver.close().await?;
        publisher.close().await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await;
    let closed = connection.close().await;
    result??;
    closed?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated official emulator and RADDLE_MICROSOFT_TEST_ENDPOINT"]
async fn official_emulator_accepts_the_raw_client_links() -> TestResult {
    let endpoint = endpoint()?;
    let options = azservicebus::ServiceBusClientOptions {
        custom_endpoint_address: Some(url::Url::parse(&format!("amqp://{endpoint}"))?),
        retry_options: azservicebus::ServiceBusRetryOptions {
            max_retries: 0,
            try_timeout: Duration::from_secs(30),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut client = Box::pin(
        azservicebus::ServiceBusClient::unsecured()
            .new_from_connection_string(&connection_string(endpoint)?, options),
    )
    .await
    .map_err(|error| format!("raw client connection: {error:?}"))?;
    let result = match Box::pin(client.create_sender("orders", Default::default())).await {
        Ok(sender) => Box::pin(sender.dispose())
            .await
            .map_err(|error| format!("raw sender close: {error:?}")),
        Err(error) => Err(format!("raw sender open: {error:?}")),
    };
    let closed = Box::pin(client.dispose()).await;
    result?;
    closed?;
    Ok(())
}

#[test]
fn numeric_ipv4_and_ipv6_hosts_are_preserved_in_logical_addresses() -> TestResult {
    for (address, prefix) in [
        ("127.0.0.1:12345", "Endpoint=sb://127.0.0.1/;"),
        ("[::1]:12345", "Endpoint=sb://[::1]/;"),
    ] {
        assert!(connection_string(address.parse()?)?.starts_with(prefix));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the official emulator fixture with its five-second lease-probe queue"]
async fn expired_lock_is_refused_and_work_survives_reconnection() -> TestResult {
    let endpoint = endpoint()?;
    let connection_string = connection_string(endpoint)?;
    let connection = Connection::emulator(&connection_string, endpoint).await?;
    let envelope = Envelope::encode(&Order { number: 91 })?;
    let result: TestResult = async {
        let publisher = connection
            .publisher([("probe".into(), "lease-probe".into())])
            .await?;
        publisher.publish("probe", &envelope).await?;
        let mut receiver = connection
            .receiver(Source::Queue("lease-probe".into()), None, 0)
            .await?;
        let mut received = receiver.receive(1, Duration::from_secs(10)).await?;
        let held = received.first_mut().ok_or("missing original delivery")?;
        assert_eq!(held.decode()?.id(), envelope.id());
        // This tests the emulator's real five-second clock-based lease, not a mock clock.
        tokio::time::sleep(Duration::from_secs(7)).await;
        assert!(receiver.renew(held).await.is_err());
        assert!(
            receiver.complete(held).await.is_err(),
            "expired completion was accepted"
        );
        assert!(
            !held.is_settled(),
            "failed completion consumed local custody"
        );
        assert!(
            receiver.abandon(held).await.is_err(),
            "expired abandonment was accepted"
        );
        assert!(
            !held.is_settled(),
            "failed abandonment consumed local custody"
        );
        assert!(
            receiver.dead_letter(held, "expired-probe").await.is_err(),
            "expired dead-letter was accepted"
        );
        assert!(
            !held.is_settled(),
            "failed dead-letter consumed local custody"
        );
        receiver.close().await?;
        publisher.close().await?;
        Ok(())
    }
    .await;
    let closed = connection.close().await;
    result?;
    closed?;

    let replacement = Connection::emulator(&connection_string, endpoint).await?;
    let result: TestResult = async {
        let mut receiver = replacement
            .receiver(Source::Queue("lease-probe".into()), None, 0)
            .await?;
        let mut received = receiver.receive(1, Duration::from_secs(10)).await?;
        let held = received.first_mut().ok_or("missing recovered delivery")?;
        assert_eq!(held.decode()?.id(), envelope.id());
        receiver.complete(held).await?;
        assert!(held.is_settled());
        receiver.close().await?;
        Ok(())
    }
    .await;
    let closed = replacement.close().await;
    result?;
    closed?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated official emulator and RADDLE_MICROSOFT_TEST_ENDPOINT"]
async fn idle_receive_can_exceed_the_sdk_attempt_timeout_without_error() -> TestResult {
    let endpoint = endpoint()?;
    let connection = Connection::emulator(&connection_string(endpoint)?, endpoint).await?;
    // Other cases finish their lease-probe deliveries before this sequential test.
    let mut receiver = connection
        .receiver(Source::Queue("lease-probe".into()), None, 0)
        .await?;
    let result: TestResult = async {
        let started = tokio::time::Instant::now();
        let received = tokio::time::timeout(
            Duration::from_secs(65),
            receiver.receive(1, Duration::from_secs(60)),
        )
        .await??;
        assert!(received.is_empty(), "lease-probe was not isolated");
        assert!(
            started.elapsed() >= Duration::from_secs(59),
            "idle receive ended before its requested wait"
        );
        assert!(started.elapsed() < Duration::from_secs(65));
        Ok(())
    }
    .await;
    let receiver_closed = receiver.close().await;
    let connection_closed = connection.close().await;
    result?;
    receiver_closed?;
    connection_closed?;
    Ok(())
}
