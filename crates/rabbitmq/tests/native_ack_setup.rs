//! The public shard configuration against a disposable loopback broker.
#![allow(clippy::unwrap_used)]

use std::error::Error;
use std::time::Duration;

use lapin::options::{QueueDeclareOptions, QueueDeleteOptions};
use lapin::types::FieldTable;
use lapin::{Connection as AmqpConnection, ConnectionProperties};
use raddle::grouping::GroupId;
use raddle::sequencing::SlotSet;
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_rabbitmq::{
    Connection, Error as RabbitError, NativeAckShards, Queue, Receiver, Route, Topology,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Letter(u32);

impl WireMessage for Letter {
    const NAME: &'static str = "test.rabbitmq.shard-setup";
    const VERSION: u32 = 1;
}

async fn handle_and_ack(
    receiver: &mut Receiver,
    expected: &Envelope,
    value: u32,
) -> Result<(), Box<dyn Error>> {
    let mut held = receiver
        .receive(Duration::from_secs(5))
        .await?
        .ok_or("shard delivery missing")?;
    let envelope = held.decode()?;
    assert_eq!(envelope.id(), expected.id());
    assert_eq!(envelope.decode::<Letter>()?.0, value);
    held.complete().await?;
    Ok(())
}

#[test]
fn validates_shard_set_before_connecting() {
    assert!(NativeAckShards::new("orders", 0).is_err());
    assert!(NativeAckShards::new("orders", 257).is_err());
    assert!(NativeAckShards::new("amq.private", 2).is_err());
    assert!(NativeAckShards::new("contains space", 2).is_err());
    assert!(NativeAckShards::new(&"a".repeat(127), 10).is_err());

    let full = NativeAckShards::new("orders", 256).unwrap();
    assert_eq!(full.queue_names().len(), 256);
    assert_eq!(
        (
            full.queue_names()[0].as_str(),
            full.queue_names()[255].as_str()
        ),
        ("orders1", "orders256")
    );
}

#[tokio::test]
#[ignore = "requires RADDLE_RABBITMQ_TEST_URI for an isolated loopback broker"]
async fn configured_shards_declare_route_listen_and_redeclare() -> Result<(), Box<dyn Error>> {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI")?;
    let endpoint = url::Url::parse(&uri)?;
    assert!(
        endpoint.scheme() == "amqp"
            && endpoint
                .host_str()
                .and_then(|host| {
                    host.trim_matches(['[', ']'])
                        .parse::<std::net::IpAddr>()
                        .ok()
                })
                .is_some_and(|ip| ip.is_loopback()),
        "this test requires a disposable numeric loopback AMQP endpoint"
    );
    tokio::time::timeout(Duration::from_secs(30), async {
        let left = Connection::connect(&uri).await?;
        let right = Connection::connect(&uri).await?;
        let admin = AmqpConnection::connect(&uri, ConnectionProperties::default()).await?;
        let inspect = admin.create_channel().await?;

        let base = format!("raddle-setup-{}-", Uuid::new_v4());
        let left_shards = NativeAckShards::new(&base, 2)?;
        let right_shards = NativeAckShards::new(&base, 2)?;
        assert_eq!(
            left_shards.queue_names(),
            [format!("{base}1"), format!("{base}2")]
        );
        assert_eq!(left_shards.queue_names(), right_shards.queue_names());
        left_shards.declare(&left).await?;
        let left_sender = left_shards.publisher(&left).await?;
        let right_sender = right_shards.publisher(&right).await?;

        let first = Envelope::encode(&Letter(1))?;
        let other = Envelope::encode(&Letter(2))?;
        let second = Envelope::encode(&Letter(3))?;
        let tenant = "fixture";
        let mapping = SlotSet::new(&base, 2)?;
        let group = GroupId::new("orders");
        let slot = mapping.slot(tenant, Some(&group), first.id());
        let other_group = (0..64)
            .map(|index| GroupId::new(format!("other-{index}")))
            .find(|group| mapping.slot(tenant, Some(group), other.id()) != slot)
            .ok_or("could not choose a group for the other slot")?;

        left_sender.publish(tenant, &group, &first).await?;
        right_sender.publish(tenant, &other_group, &other).await?;
        right_shards.declare(&right).await?;
        for name in left_shards.queue_names() {
            let queue = inspect
                .queue_declare(
                    name.as_str().into(),
                    QueueDeclareOptions {
                        passive: true,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await?;
            assert_eq!((queue.message_count(), queue.consumer_count()), (1, 0));
            println!("redeclared {name}: one retained message");
        }

        assert!(matches!(
            right_shards.receiver(&right, 2).await,
            Err(RabbitError::Invalid(_))
        ));
        let mut owner = left_shards.receiver(&left, slot).await?;
        let mut independent = right_shards.receiver(&right, 1 - slot).await?;
        handle_and_ack(&mut owner, &first, 1).await?;
        handle_and_ack(&mut independent, &other, 2).await?;
        println!("independent connections handled and ACKed one matching delivery on each slot");

        owner.close().await?;
        let mut new_owner = right_shards.receiver(&right, slot).await?;
        right_sender.publish(tenant, &group, &second).await?;
        handle_and_ack(&mut new_owner, &second, 3).await?;
        println!("independently configured second publisher routed the same group to slot {slot}");
        new_owner.close().await?;
        independent.close().await?;

        // This queue is otherwise compatible but was declared without the single-active argument.
        let conflict = NativeAckShards::new(&format!("{base}plain-"), 1)?;
        let plain = &conflict.queue_names()[0];
        left.declare_topology(&Topology::new(
            [],
            [Queue {
                name: plain.clone(),
                durable: true,
            }],
            [],
        )?)
        .await?;
        let plain_sender = left
            .publisher([Route {
                alias: plain.clone(),
                exchange: String::new(),
                routing_key: plain.clone(),
            }])
            .await?;
        plain_sender.publish(plain, &first).await?;
        assert!(matches!(
            conflict.declare(&right).await,
            Err(RabbitError::Broker)
        ));
        let mut plain_receiver = left.receiver(plain, 1).await?;
        handle_and_ack(&mut plain_receiver, &first, 1).await?;
        println!("incompatible plain queue refused; existing message remained readable");
        plain_receiver.close().await?;
        plain_sender.close().await?;

        left_sender.close().await?;
        right_sender.close().await?;
        for name in left_shards.queue_names().iter().chain([plain]) {
            inspect
                .queue_delete(
                    name.as_str().into(),
                    QueueDeleteOptions {
                        if_unused: true,
                        if_empty: true,
                        ..Default::default()
                    },
                )
                .await?;
        }
        admin.close(200, "finished".into()).await?;
        left.close().await?;
        right.close().await?;
        Ok(())
    })
    .await?
}
