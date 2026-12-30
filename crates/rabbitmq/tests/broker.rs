//! Runs only against an explicitly selected disposable local RabbitMQ instance.
#![allow(clippy::unwrap_used)]

use std::error::Error;
use std::time::Duration;

use lapin::options::{
    BasicGetOptions, BasicPublishOptions, QueueDeclareOptions, QueueDeleteOptions,
};
use lapin::types::{AMQPValue, ByteArray, FieldTable, LongString, ShortString};
use lapin::{BasicProperties, Connection as AmqpConnection, ConnectionProperties};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireError, WireMessage};
use raddle_rabbitmq::{Connection, DeadLetterFailure, Requeue, Route};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Probe(u32);
impl WireMessage for Probe {
    const NAME: &'static str = "test.rabbitmq";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires RADDLE_RABBITMQ_TEST_URI for an isolated loopback broker"]
async fn raw_mapping_and_confirmed_dlq_copy_keep_original_custody() -> Result<(), Box<dyn Error>> {
    check_native_failure_copy(false).await
}

#[tokio::test]
#[ignore = "requires RADDLE_RABBITMQ_TEST_URI for an isolated loopback broker"]
async fn confirmed_dlq_copy_uses_projected_queue_names() -> Result<(), Box<dyn Error>> {
    check_native_failure_copy(true).await
}

async fn check_native_failure_copy(prefixed: bool) -> Result<(), Box<dyn Error>> {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI")?;
    let connection = Connection::connect(&uri).await?;
    let unrelated = Connection::connect(&uri).await?;
    let admin = AmqpConnection::connect(&uri, ConnectionProperties::default()).await?;
    let inspect = admin.create_channel().await?;
    let prefix = format!("raddle-copy-{}", uuid::Uuid::new_v4());
    let source = format!("{prefix}-source");
    let dead = format!("{prefix}-dead");
    let outbound = format!("{prefix}-outbound");
    let missing = format!("{prefix}-absent");
    let (connection, unrelated, source_route, dead_route, output_route, missing_route) = if prefixed
    {
        (
            connection.with_identifier_prefix(&prefix)?,
            unrelated.with_identifier_prefix(&prefix)?,
            "source",
            "dead",
            "outbound",
            "absent",
        )
    } else {
        (
            connection,
            unrelated,
            source.as_str(),
            dead.as_str(),
            outbound.as_str(),
            missing.as_str(),
        )
    };
    for queue in [&source, &dead, &outbound] {
        inspect
            .queue_declare(
                queue.clone().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await?;
    }
    let route = |alias: &str, queue: &str| Route {
        alias: alias.into(),
        exchange: String::new(),
        routing_key: queue.into(),
    };
    let publisher = connection
        .publisher([
            route("output", output_route),
            route("self-copy", source_route),
            route("failure", dead_route),
            route("missing", missing_route),
        ])
        .await?;
    let foreign_publisher = unrelated.publisher([route("failure", dead_route)]).await?;
    let changed_publisher = connection
        .publisher([route("failure", output_route)])
        .await?;

    let mut headers = FieldTable::default();
    headers.insert(
        "device-bytes".into(),
        AMQPValue::ByteArray(ByteArray::from(vec![0, 255, 2])),
    );
    headers.insert(
        "tenant-id".into(),
        AMQPValue::LongString(LongString::from("untrusted-claim")),
    );
    let id = uuid::Uuid::new_v4();
    let time = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let props = BasicProperties::default()
        .with_content_type("application/json".into())
        .with_message_id(id.to_string().into())
        .with_correlation_id("reply-17".into())
        .with_reply_to("foreign-reply".into())
        .with_expiration("120000".into())
        .with_headers(headers.clone());
    let body = b"17";
    inspect
        .basic_publish(
            "".into(),
            source.clone().into(),
            BasicPublishOptions::default(),
            body,
            props.clone(),
        )
        .await?
        .await?;
    let mut receiver = connection.receiver(source_route, 1).await?;
    let mut original = receiver
        .receive(Duration::from_secs(10))
        .await?
        .ok_or("missing original")?;
    let mapped = original.decode_with(|bytes, native| {
        let trusted_id = native
            .message_id()
            .as_ref()
            .and_then(|value| uuid::Uuid::parse_str(value.as_str()).ok())
            .ok_or(WireError::Invalid("missing fixture ID"))?;
        let value = std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.parse().ok())
            .ok_or(WireError::Invalid("invalid fixture body"))?;
        Envelope::with_identity(trusted_id, time, &Probe(value))
    })?;
    assert_eq!(mapped.id(), id);
    assert_eq!(mapped.decode::<Probe>()?.0, 17);
    publisher.publish_native("output", body, &props).await?;
    let outgoing = inspect
        .basic_get(outbound.clone().into(), BasicGetOptions::default())
        .await?
        .ok_or("missing outbound foreign delivery")?;
    assert_eq!(outgoing.delivery.data, body);
    assert_eq!(outgoing.delivery.properties, props);
    outgoing.ack(Default::default()).await?;

    let stack = "é".repeat(8193);
    let failure = || DeadLetterFailure {
        exception_type: "RetryBudget",
        message: "fixture failure",
        stack: &stack,
        failed_at_ms: time.timestamp_millis(),
        attempts: 3,
    };
    for (candidate, alias) in [
        (&publisher, "missing"),
        (&publisher, "self-copy"),
        (&foreign_publisher, "failure"),
    ] {
        assert!(matches!(
            candidate.dead_letter(alias, &mut original, failure()).await,
            Err(TransportError::Rejected)
        ));
    }
    assert!(
        inspect
            .basic_get(dead.clone().into(), BasicGetOptions::default())
            .await?
            .is_none()
    );
    receiver.close().await?;
    assert!(matches!(
        publisher
            .dead_letter("failure", &mut original, failure())
            .await,
        Err(TransportError::Rejected)
    ));
    assert!(
        inspect
            .basic_get(dead.clone().into(), BasicGetOptions::default())
            .await?
            .is_none()
    );
    let mut receiver = connection.receiver(source_route, 1).await?;
    let mut original = receiver
        .receive(Duration::from_secs(10))
        .await?
        .ok_or("original lost after refusal")?;
    assert_eq!(original.native()?.0, body);
    assert_eq!(original.native()?.1.message_id(), props.message_id());
    for _ in 0..2 {
        publisher
            .dead_letter("failure", &mut original, failure())
            .await?
            .source_settlement?;
    }
    assert!(matches!(
        changed_publisher
            .dead_letter("failure", &mut original, failure())
            .await,
        Err(TransportError::Rejected)
    ));
    assert!(original.reject(Requeue::Yes).await.is_err());
    receiver.close().await?;
    assert!(
        inspect
            .basic_get(source.into(), BasicGetOptions::default())
            .await?
            .is_none()
    );
    let copy = inspect
        .basic_get(dead.clone().into(), BasicGetOptions::default())
        .await?
        .ok_or("missing confirmed failure copy")?;
    let copied = &copy.delivery.properties;
    assert_eq!(copy.delivery.data, body);
    assert_eq!(copied.message_id(), props.message_id());
    assert_eq!(copied.correlation_id(), props.correlation_id());
    assert!(copied.expiration().is_none());
    assert!(copied.reply_to().is_none());
    let copied_headers = copied.headers().as_ref().unwrap().inner();
    for (key, value) in headers.inner() {
        assert_eq!(&copied_headers[key], value);
    }
    let AMQPValue::FieldTable(diagnostics) = &copied_headers[&ShortString::from("raddle-failure")]
    else {
        return Err("missing diagnostic table".into());
    };
    let diagnostics = diagnostics.inner();
    assert_eq!(
        diagnostics[&ShortString::from("attempts")],
        AMQPValue::LongUInt(3)
    );
    assert_eq!(
        diagnostics[&ShortString::from("source-queue")],
        AMQPValue::LongString(LongString::from(format!("{prefix}-source")))
    );
    assert_eq!(
        diagnostics[&ShortString::from("failed-at")],
        AMQPValue::LongLongInt(time.timestamp_millis())
    );
    assert_eq!(
        diagnostics[&ShortString::from("exception-stack")],
        AMQPValue::LongString(LongString::from("é".repeat(8192)))
    );
    copy.ack(Default::default()).await?;
    assert!(
        inspect
            .basic_get(dead.into(), BasicGetOptions::default())
            .await?
            .is_none()
    );
    publisher.close().await?;
    changed_publisher.close().await?;
    foreign_publisher.close().await?;
    connection.close().await?;
    unrelated.close().await?;
    admin.close(200, "finished".into()).await?;
    println!(
        "foreign peer verified native bytes and properties; refused copies retained the original across reopen; one confirmed diagnostic copy and source acknowledgement"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires RADDLE_RABBITMQ_TEST_URI for an isolated loopback broker"]
async fn confirms_returns_prefetch_and_explicit_settlement() -> Result<(), Box<dyn Error>> {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI")?;
    let connection = Connection::connect(&uri).await?;
    let admin = AmqpConnection::connect(&uri, ConnectionProperties::default()).await?;
    let channel = admin.create_channel().await?;
    let queue = format!("raddle-test-{}", uuid::Uuid::new_v4());
    channel
        .queue_declare(
            queue.clone().into(),
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    let result = async {
        let publisher = connection
            .publisher([
                Route {
                    alias: "queue".into(),
                    exchange: String::new(),
                    routing_key: queue.clone(),
                },
                Route {
                    alias: "missing".into(),
                    exchange: String::new(),
                    routing_key: format!("{queue}-missing"),
                },
            ])
            .await?;
        let first = Envelope::encode(&Probe(1))?;
        let second = Envelope::encode(&Probe(2))?;
        assert_eq!(
            publisher.publish("unknown", &first).await,
            Err(TransportError::Rejected)
        );
        assert_eq!(
            publisher.publish("missing", &first).await,
            Err(TransportError::Rejected)
        );
        // Concurrent confirms must retain the mandatory return on its own publication.
        let (routed, returned) = tokio::join!(
            publisher.publish("queue", &first),
            publisher.publish("missing", &second)
        );
        routed?;
        assert_eq!(returned, Err(TransportError::Rejected));
        let publisher = publisher.retry_missing_queues();
        assert_eq!(
            publisher.publish("missing", &second).await,
            Err(TransportError::Transient)
        );
        assert_eq!(
            publisher.publish("unknown", &second).await,
            Err(TransportError::Rejected)
        );
        publisher.publish("queue", &second).await?;
        let mut receiver = connection.receiver(&queue, 1).await?;
        let mut held = receiver
            .receive(Duration::from_secs(5))
            .await?
            .ok_or("missing delivery")?;
        assert_eq!(held.decode()?.id(), first.id());
        assert!(
            receiver
                .receive(Duration::from_millis(100))
                .await?
                .is_none(),
            "prefetch=1 must stop before acknowledgment"
        );
        held.reject(Requeue::Yes).await?;
        assert!(held.complete().await.is_err());
        let mut redelivered = receiver
            .receive(Duration::from_secs(5))
            .await?
            .ok_or("missing requeue")?;
        assert_eq!(redelivered.decode()?.id(), first.id());
        redelivered.complete().await?;
        let mut held = receiver
            .receive(Duration::from_secs(5))
            .await?
            .ok_or("missing second delivery")?;
        assert_eq!(held.decode()?.id(), second.id());
        // Closing a channel without acknowledging preserves work for another consumer.
        receiver.close().await?;
        assert!(
            held.complete().await.is_err(),
            "a closed receiver cannot acknowledge"
        );
        assert!(
            held.reject(Requeue::No).await.is_err(),
            "a closed receiver cannot reject"
        );
        let mut receiver = connection.receiver(&queue, 1).await?;
        let mut held = receiver
            .receive(Duration::from_secs(5))
            .await?
            .ok_or("missing channel-close requeue")?;
        assert_eq!(held.decode()?.id(), second.id());
        held.reject(Requeue::No).await?;
        assert!(
            receiver
                .receive(Duration::from_millis(100))
                .await?
                .is_none()
        );
        receiver.close().await?;
        publisher.close().await?;
        Ok::<_, Box<dyn Error>>(())
    }
    .await;
    // Cleanup is attempted even if the adapter returned an error.
    let deletion = channel
        .queue_delete(queue.into(), QueueDeleteOptions::default())
        .await;
    let adapter_close = connection.close().await;
    let admin_close = admin.close(200, "finished".into()).await;
    result?;
    deletion?;
    adapter_close?;
    admin_close?;
    Ok(())
}
