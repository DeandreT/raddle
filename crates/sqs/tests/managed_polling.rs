//! Ordinary managed SQS listener against an isolated Floci endpoint.
#![cfg(feature = "managed-polling")]
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use aws_sdk_sqs::config::{Credentials, Region};
use aws_sdk_sqs::{Client, Config};
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use raddle_host::Host;
use raddle_sqs::{
    Canonical, Disposition, EnvelopeMapper, Error, Inbound, ListenerControl, ListenerStatus,
    Message, Queue, QueueDefinition, QueueName, ReceiveSettings, Receiver, Timing, Topology,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize)]
struct Reading(u32);
impl WireMessage for Reading {
    const NAME: &'static str = "test.sqs.listener";
    const VERSION: u32 = 1;
}

fn client() -> Client {
    let endpoint = std::env::var("RADDLE_FLOCI_ENDPOINT").unwrap();
    let url = url::Url::parse(&endpoint).unwrap();
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    assert_eq!(
        url.as_str(),
        format!("http://127.0.0.1:{}/", url.port().unwrap())
    );
    Client::from_conf(
        Config::builder()
            .behavior_version_latest()
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "000000000000",
                "fixture",
                None,
                None,
                "raddle-floci",
            ))
            .endpoint_url(endpoint)
            .build(),
    )
}

async fn send(client: &Client, queue: &Queue, value: u32) -> (Uuid, Uuid) {
    let original = Envelope::encode(&Reading(value)).unwrap();
    let response = client
        .send_message()
        .queue_url(queue.url())
        .message_body(Canonical.encode(&original).unwrap().body)
        .send()
        .await
        .unwrap();
    let scope = Uuid::new_v5(&Uuid::NAMESPACE_URL, queue.url().as_bytes());
    let scope = Uuid::new_v5(&scope, queue.name().as_str().as_bytes());
    let broker = Uuid::new_v5(
        &Uuid::new_v5(&scope, b"sqs"),
        response.message_id().unwrap().as_bytes(),
    );
    (original.id(), broker)
}

enum Event {
    Received(Uuid, Uuid),
    Handled(Uuid),
}

// Force the race after the real broker returned a receipt but before receive()
// can hand it to the listener. No synthetic delivery or visibility change.
struct Observe {
    control: OnceLock<ListenerControl>,
    first: OnceLock<()>,
    events: mpsc::UnboundedSender<Event>,
}

impl EnvelopeMapper for Observe {
    fn encode(&self, envelope: &Envelope) -> Result<Message, Error> {
        Canonical.encode(envelope)
    }

    fn decode(
        &self,
        message: &Message,
        inbound: Inbound<'_>,
        limits: EnvelopeLimits,
    ) -> Result<Envelope, Error> {
        let envelope = Canonical.decode(message, inbound, limits)?;
        self.events
            .send(Event::Received(envelope.id(), inbound.id))
            .unwrap();
        if self.first.set(()).is_ok() {
            let control = self.control.get().unwrap();
            assert_eq!(control.snapshot().status, ListenerStatus::Accepting);
            control.stop();
            assert_eq!(control.snapshot().status, ListenerStatus::TooBusy);
            control.start();
        }
        Ok(envelope)
    }
}

#[tokio::test]
#[ignore = "requires isolated local RADDLE_FLOCI_ENDPOINT"]
async fn pause_fences_old_poll_and_resumes_with_fresh_physical_delivery() {
    let client = client();
    let topology = Topology::new(client.clone(), Timing::default());
    let queue = topology
        .declare(QueueDefinition::new(
            QueueName::new(format!("listener-{}", Uuid::new_v4())).unwrap(),
        ))
        .await
        .unwrap();
    let (events, mut seen) = mpsc::unbounded_channel();
    let observer = Arc::new(Observe {
        control: OnceLock::new(),
        first: OnceLock::new(),
        events: events.clone(),
    });
    let settings = ReceiveSettings {
        batch_size: 1,
        wait_seconds: 1,
        visibility_seconds: 4,
        ..Default::default()
    };
    let receiver = Receiver::new(client.clone(), queue.clone(), settings.clone())
        .unwrap()
        .mapper(observer.clone());
    let mut host = Host::new(WAIT).unwrap();
    let release = Arc::new(Notify::new());
    let gate = release.clone();
    let control = receiver
        .attach_listener(&mut host, "ordinary", move |envelope| {
            let gate = gate.clone();
            let events = events.clone();
            async move {
                events.send(Event::Handled(envelope.id())).unwrap();
                gate.notified().await;
                Disposition::Complete
            }
        })
        .unwrap();
    assert!(observer.control.set(control.clone()).is_ok());
    assert!(control.snapshot().last_activity.is_none());
    let stop = host.handle();
    let running = tokio::spawn(host.run());
    timeout(WAIT, async {
        while !stop.snapshot().ready {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(control.snapshot().status, ListenerStatus::Accepting);
    let original = send(&client, &queue, 1).await;
    for _ in 0..2 {
        assert!(matches!(timeout(WAIT, seen.recv()).await.unwrap(),
            Some(Event::Received(id, physical)) if (id, physical) == original));
    }
    assert!(
        matches!(timeout(WAIT, seen.recv()).await.unwrap(), Some(Event::Handled(id)) if id == original.0)
    );
    control.stop();
    assert_eq!(control.snapshot().status, ListenerStatus::TooBusy);
    assert!(!control.handback(Duration::from_millis(20)).await);
    release.notify_one();
    assert!(control.handback(WAIT).await);
    let before = control.snapshot().last_delivery.unwrap();
    let fresh = send(&client, &queue, 2).await;
    assert_ne!(fresh.0, original.0);
    assert_ne!(fresh.1, original.1);
    assert!(
        timeout(Duration::from_millis(200), seen.recv())
            .await
            .is_err()
    );
    assert_eq!(control.snapshot().last_delivery, Some(before));
    control.start();
    assert_eq!(control.snapshot().status, ListenerStatus::Accepting);
    assert!(matches!(timeout(WAIT, seen.recv()).await.unwrap(),
        Some(Event::Received(id, physical)) if (id, physical) == fresh));
    assert!(
        matches!(timeout(WAIT, seen.recv()).await.unwrap(), Some(Event::Handled(id)) if id == fresh.0)
    );
    let active = control.snapshot();
    assert!(active.last_delivery.unwrap() > before);
    assert_eq!(active.last_activity, active.last_delivery);
    control.stop();
    release.notify_one();
    assert!(control.handback(WAIT).await);
    stop.shutdown();
    running.await.unwrap().unwrap();
    assert_eq!(control.snapshot().status, ListenerStatus::Stopped);
    sleep(Duration::from_secs(5)).await;
    let mut independent = Receiver::new(client, queue.clone(), settings).unwrap();
    assert!(independent.receive().await.unwrap().is_empty());
    assert!(seen.try_recv().is_err());
    topology.delete(&queue).await.unwrap();
}
