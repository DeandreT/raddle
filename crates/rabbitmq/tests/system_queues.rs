//! Explicit opt-in reply and control topology against an independent broker.

use std::error::Error;
use std::time::Duration;

use lapin::options::{QueueDeclareOptions, QueueDeleteOptions};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{Connection as AmqpConnection, ConnectionProperties, ErrorKind};
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_rabbitmq::{Connection, Route, SystemQueue, SystemReceiver};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

type TestResult = Result<(), Box<dyn Error>>;

const WAIT: Duration = Duration::from_secs(8);
const NODE: &str = "same-node";
const UNPREFIXED: &str = "raddle.control.same-node";

#[derive(Serialize, Deserialize)]
struct Letter(u8);

impl WireMessage for Letter {
    const NAME: &'static str = "fixture.rabbitmq-system-queue";
    const VERSION: u32 = 1;
}

async fn assert_declaration(admin: &AmqpConnection, name: &str, expires_ms: u32) -> TestResult {
    let channel = admin.create_channel().await?;
    let mut flags = FieldTable::default();
    flags.insert(
        "x-queue-type".into(),
        AMQPValue::LongString("classic".into()),
    );
    flags.insert("x-expires".into(), AMQPValue::LongUInt(expires_ms));
    let queue = channel
        .queue_declare(
            name.into(),
            QueueDeclareOptions {
                durable: true,
                auto_delete: true,
                ..Default::default()
            },
            flags,
        )
        .await?;
    assert_eq!(queue.consumer_count(), 1);
    channel.close(200, "observed".into()).await?;
    Ok(())
}

async fn wait_deleted(admin: &AmqpConnection, name: &str) -> TestResult {
    timeout(WAIT, async {
        loop {
            let channel = admin.create_channel().await?;
            let result = channel
                .queue_declare(
                    name.into(),
                    QueueDeclareOptions { passive: true, ..Default::default() },
                    FieldTable::default(),
                )
                .await;
            match result {
                Err(error) if matches!(error.kind(), ErrorKind::ProtocolError(inner) if inner.get_id() == 404) => {
                    return Ok(());
                }
                Err(error) => return Err(error),
                Ok(_) => channel.close(200, "still present".into()).await?,
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await??;
    Ok(())
}

async fn deliver(connection: &Connection, target: &mut SystemReceiver, value: u8) -> TestResult {
    let publisher = connection
        .publisher([Route {
            alias: "system".into(),
            exchange: String::new(),
            routing_key: target.logical_name.clone(),
        }])
        .await?;
    let original = Envelope::encode(&Letter(value))?;
    publisher.publish("system", &original).await?;
    let mut received = target
        .receiver
        .receive(WAIT)
        .await?
        .ok_or("system queue lost original")?;
    let envelope = received.decode()?;
    assert_eq!(envelope.id(), original.id());
    assert_eq!(envelope.decode::<Letter>()?.0, value);
    received.complete().await?;
    publisher.close().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable localhost RabbitMQ vhost with distinct admin and application identities"]
async fn reply_and_control_queues_are_classic_expiring_and_scope_auto_deletion() -> TestResult {
    let admin_uri = std::env::var("RADDLE_RABBITMQ_TEST_URI")?;
    let app_uri = std::env::var("RADDLE_RABBITMQ_APP_URI")?;
    for uri in [&admin_uri, &app_uri] {
        assert_eq!(url::Url::parse(uri)?.host_str(), Some("127.0.0.1"));
    }
    let admin = AmqpConnection::connect(&admin_uri, ConnectionProperties::default()).await?;
    let observer = admin.create_channel().await?;
    observer
        .queue_declare(
            UNPREFIXED.into(),
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    let left = Connection::connect(&app_uri)
        .await?
        .with_identifier_prefix("raddle-owned-left")?;
    let right = Connection::connect(&app_uri)
        .await?
        .with_identifier_prefix("raddle-owned-right")?;
    assert!(matches!(
        left.system_receiver(SystemQueue::Control(NODE), 0).await,
        Err(raddle_rabbitmq::Error::Invalid(_))
    ));
    wait_deleted(&admin, "raddle-owned-left-raddle.control.same-node").await?;
    let mut left_reply = left.system_receiver(SystemQueue::Reply, 1).await?;
    let mut right_reply = right.system_receiver(SystemQueue::Reply, 1).await?;
    let mut left_control = left.system_receiver(SystemQueue::Control(NODE), 1).await?;
    let mut right_control = right.system_receiver(SystemQueue::Control(NODE), 1).await?;
    assert_ne!(left_reply.logical_name, right_reply.logical_name);
    assert_eq!(left_control.logical_name, right_control.logical_name);
    assert_eq!(
        left_control.queue_name,
        "raddle-owned-left-raddle.control.same-node"
    );
    assert_eq!(
        right_control.queue_name,
        "raddle-owned-right-raddle.control.same-node"
    );
    for (target, ttl) in [
        (&left_reply, 1_800_000),
        (&right_reply, 1_800_000),
        (&left_control, 180_000),
        (&right_control, 180_000),
    ] {
        assert_declaration(&admin, &target.queue_name, ttl).await?;
    }
    deliver(&left, &mut left_reply, 1).await?;
    deliver(&right, &mut right_reply, 2).await?;
    deliver(&left, &mut left_control, 3).await?;
    deliver(&right, &mut right_control, 4).await?;

    left_reply.receiver.close().await?;
    left_control.receiver.close().await?;
    wait_deleted(&admin, &left_reply.queue_name).await?;
    wait_deleted(&admin, &left_control.queue_name).await?;
    deliver(&right, &mut right_control, 5).await?;
    let mut renewed = left.system_receiver(SystemQueue::Reply, 1).await?;
    assert_ne!(renewed.queue_name, left_reply.queue_name);
    deliver(&left, &mut renewed, 6).await?;
    renewed.receiver.close().await?;
    wait_deleted(&admin, &renewed.queue_name).await?;

    right_reply.receiver.close().await?;
    right_control.receiver.close().await?;
    wait_deleted(&admin, &right_reply.queue_name).await?;
    wait_deleted(&admin, &right_control.queue_name).await?;
    observer
        .queue_declare(
            UNPREFIXED.into(),
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    observer
        .queue_delete(UNPREFIXED.into(), QueueDeleteOptions::default())
        .await?;
    left.close().await?;
    right.close().await?;
    admin.close(200, "finished".into()).await?;
    println!(
        "two applications used independent durable classic reply and control queues; broker verified expiry arguments and auto-deleted only queues whose last consumer closed"
    );
    Ok(())
}
