//! Intake diagnostics and explicit backpressure on an owned loopback broker.

use std::error::Error;
use std::time::{Duration, SystemTime};

use lapin::options::{QueueDeclareOptions, QueueDeleteOptions};
use lapin::types::FieldTable;
use lapin::{Channel, Connection as Inspector, ConnectionProperties};
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_rabbitmq::{
    Connection, EndpointDirection, EndpointStatus, Error as RabbitError, Queue, Receiver,
    ReceiverState, Route, Topology, TransportHealth,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Probe(u32);

impl WireMessage for Probe {
    const NAME: &'static str = "test.rabbitmq.receiver-health";
    const VERSION: u32 = 1;
}

async fn counts(channel: &Channel, name: &str) -> Result<(u32, u32), lapin::Error> {
    let queue = channel
        .queue_declare(
            name.into(),
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    Ok((queue.consumer_count(), queue.message_count()))
}

async fn settle(receiver: &mut Receiver, expected: &Envelope) -> Result<(), Box<dyn Error>> {
    let mut delivery = receiver
        .receive(Duration::from_secs(5))
        .await?
        .ok_or("missing delivery")?;
    let actual = delivery.decode()?;
    assert_eq!(actual.id(), expected.id());
    assert_eq!(actual.decode::<Probe>()?.0, expected.decode::<Probe>()?.0);
    delivery.complete().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires RADDLE_RABBITMQ_TEST_URI for an isolated loopback broker"]
async fn accepting_receiver_pauses_for_backpressure_and_delivers_after_restart()
-> Result<(), Box<dyn Error>> {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI")?;
    let endpoint = url::Url::parse(&uri).map_err(|_| "invalid broker test URI")?;
    assert!(
        endpoint.scheme() == "amqp"
            && endpoint
                .host_str()
                .and_then(|host| host
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .ok())
                .is_some_and(|ip| ip.is_loopback())
    );
    tokio::time::timeout(Duration::from_secs(35), async {
        let prefix = format!("receiver-{}", Uuid::new_v4().simple());
        let connection = Connection::connect(&uri)
            .await?
            .with_identifier_prefix(&prefix)?;
        let admin = Inspector::connect(&uri, ConnectionProperties::default()).await?;
        let inspect = admin.create_channel().await?;
        let names = ["work", "neighbor"];
        let [queue, neighbor_queue] = names.map(|name| format!("{prefix}-{name}"));
        connection
            .declare_topology(&Topology::new(
                [],
                names.map(|name| Queue {
                    name: name.into(),
                    durable: true,
                }),
                [],
            )?)
            .await?;
        let publisher = connection
            .publisher(names.map(|name| Route {
                alias: name.into(),
                exchange: String::new(),
                routing_key: name.into(),
            }))
            .await?;
        assert!(matches!(
            connection.receiver("work", 0).await,
            Err(RabbitError::Invalid(_))
        ));
        let opening = SystemTime::now();
        let mut receiver = connection.receiver("work", 17).await?;
        let opened = SystemTime::now();
        let mut neighbor = connection.receiver("neighbor", 1).await?;
        let initial = receiver.health();
        assert_eq!(initial.name, queue);
        assert_eq!(initial.state, ReceiverState::Accepting);
        assert_eq!(initial.in_flight_limit, Some(17));
        assert_eq!(neighbor.health().in_flight_limit, Some(1));
        assert_eq!(initial.deliveries, 0);
        let baseline = initial.last_queue_activity_at;
        assert!((opening..=opened).contains(&baseline));
        assert_eq!(receiver.health(), initial);
        assert!(receiver.receive(Duration::from_millis(20)).await?.is_none());
        assert_eq!(receiver.health().last_queue_activity_at, baseline);
        assert_eq!(receiver.health().deliveries, 0);
        assert_eq!(counts(&inspect, &queue).await?, (1, 0));
        assert_eq!(connection.health(), TransportHealth::Connected);
        let sender = publisher.health("work").ok_or("missing sender")?;
        assert_eq!(sender.direction, EndpointDirection::Sending);
        assert_eq!(sender.status, EndpointStatus::Available);
        assert_eq!(sender.in_flight_limit, None);
        assert!(publisher.health("unknown").is_none());

        let first = Envelope::encode(&Probe(1))?;
        publisher.publish("work", &first).await?;
        let receiving = SystemTime::now();
        settle(&mut receiver, &first).await?;
        let first_at = receiver.health().last_queue_activity_at;
        assert!((receiving..=SystemTime::now()).contains(&first_at));
        assert!(first_at > baseline);
        assert_eq!(receiver.health().deliveries, 1);
        let paused = receiver.pause_too_busy().await?;
        assert_eq!(paused.health().state, ReceiverState::TooBusy);
        assert_eq!(paused.health().in_flight_limit, None);
        assert_eq!(counts(&inspect, &queue).await?, (0, 0));
        let pending = Envelope::encode(&Probe(2))?;
        publisher.publish("work", &pending).await?;
        let independent = Envelope::encode(&Probe(3))?;
        publisher.publish("neighbor", &independent).await?;
        settle(&mut neighbor, &independent).await?;
        assert_eq!(counts(&inspect, &queue).await?, (0, 1));
        assert_eq!(paused.health().deliveries, 1);
        assert_eq!(paused.health().last_queue_activity_at, first_at);
        assert_eq!(publisher.health("work"), Some(sender));

        let mut receiver = paused.start().await?;
        assert_eq!(receiver.health().state, ReceiverState::Accepting);
        assert_eq!(receiver.health().name, queue);
        assert_eq!(receiver.health().in_flight_limit, Some(17));
        assert_eq!(receiver.health().last_queue_activity_at, first_at);
        settle(&mut receiver, &pending).await?;
        let pending_at = receiver.health().last_queue_activity_at;
        assert!(pending_at > first_at);
        let fresh = Envelope::encode(&Probe(4))?;
        assert_ne!(fresh.id(), pending.id());
        publisher.publish("work", &fresh).await?;
        let receiving = SystemTime::now();
        settle(&mut receiver, &fresh).await?;
        let fresh_at = receiver.health().last_queue_activity_at;
        assert!((receiving..=SystemTime::now()).contains(&fresh_at));
        assert!(fresh_at > pending_at);
        assert_eq!(receiver.health().deliveries, 3);
        let stopped = receiver.stop().await?;
        assert_eq!(stopped.health().state, ReceiverState::Stopped);
        assert_eq!(stopped.health().in_flight_limit, None);
        assert_eq!(stopped.health().last_queue_activity_at, fresh_at);
        assert_eq!(counts(&inspect, &queue).await?, (0, 0));
        let other = Envelope::encode(&Probe(5))?;
        publisher.publish("neighbor", &other).await?;
        settle(&mut neighbor, &other).await?;
        let neighbor_at = neighbor.health().last_queue_activity_at;
        assert_eq!(neighbor.health().deliveries, 2);
        assert_eq!(neighbor.health().in_flight_limit, Some(1));
        let active = stopped.start().await?;
        assert_eq!(active.health().name, queue);
        assert_eq!(active.health().state, ReceiverState::Accepting);
        assert_eq!(active.health().in_flight_limit, Some(17));
        assert_eq!(active.health().last_queue_activity_at, fresh_at);
        assert_eq!(counts(&inspect, &queue).await?, (1, 0));

        inspect
            .queue_delete(neighbor_queue.into(), QueueDeleteOptions::default())
            .await?;
        assert!(matches!(
            neighbor.receive(Duration::from_secs(5)).await,
            Err(RabbitError::Closed)
        ));
        assert_eq!(neighbor.health().state, ReceiverState::Unavailable);
        assert_eq!(neighbor.health().in_flight_limit, None);
        assert_eq!(neighbor.health().last_queue_activity_at, neighbor_at);
        assert_eq!(active.health().in_flight_limit, Some(17));
        assert_eq!(connection.health(), TransportHealth::Connected);
        assert_eq!(publisher.health("work"), Some(sender));
        connection.close().await?;
        assert_eq!(active.health().state, ReceiverState::Unavailable);
        assert_eq!(active.health().in_flight_limit, None);
        assert_eq!(active.health().last_queue_activity_at, fresh_at);
        assert_eq!(active.health().deliveries, 3);
        assert_eq!(connection.health(), TransportHealth::Disconnected);
        assert_eq!(
            publisher.health("work").map(|s| s.status),
            Some(EndpointStatus::Unavailable)
        );
        inspect
            .queue_delete(
                queue.into(),
                QueueDeleteOptions {
                    if_empty: true,
                    if_unused: true,
                    ..Default::default()
                },
            )
            .await?;
        admin.close(200, "finished".into()).await?;
        Ok::<_, Box<dyn Error>>(())
    })
    .await?
}
