//! Independent broker readback for ephemeral cleanup and durable pull resume.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use async_nats::jetstream::context::ConsumerInfoErrorKind;
use raddle::wire::{Envelope, WireMessage};
use raddle_nats::{
    Bounds, ConnectOptions, ConsumerConfig, Core, JetStream, Provision, PublishOptions, Route,
    Source, StreamConfig,
};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(20);

#[derive(Deserialize, Serialize)]
struct Event(u32);

impl WireMessage for Event {
    const NAME: &'static str = "fixture.nats-lifecycle";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires a disposable real JetStream broker"]
async fn ephemeral_pull_consumer_expires_while_named_consumer_resumes() {
    let url = std::env::var("RADDLE_NATS_URL").unwrap();
    let stream = format!("test-{}", uuid::Uuid::new_v4().simple());
    let subject = format!("{stream}.events");
    let core = Core::connect(
        &url,
        ConnectOptions::new(),
        vec![Route {
            alias: "events".into(),
            subject: subject.clone(),
        }],
        Bounds::default(),
    )
    .await
    .unwrap();
    let jet = JetStream::new(core.clone(), None).unwrap();
    jet.provision_stream(
        StreamConfig {
            name: stream.clone(),
            subjects: vec![subject.clone()],
            ..StreamConfig::default()
        },
        Provision::Create,
    )
    .await
    .unwrap();
    let observer_client = async_nats::connect(&url).await.unwrap();
    let observer = async_nats::jetstream::new(observer_client.clone());
    let native = observer.get_stream(&stream).await.unwrap();
    let source = Source {
        client: "fixture".into(),
        tenant: "configured".into(),
        endpoint: "events".into(),
    };
    let named = ConsumerConfig {
        durable_name: Some("worker".into()),
        filter_subject: subject,
        ack_wait: Duration::from_secs(5),
        max_ack_pending: 4,
        ..ConsumerConfig::default()
    };
    let ephemeral = ConsumerConfig {
        durable_name: None,
        inactive_threshold: Duration::from_secs(2),
        ..named.clone()
    };
    let mut ephemeral = jet
        .receiver(&stream, ephemeral, Provision::Create, source.clone(), WAIT)
        .await
        .unwrap();
    let mut durable = jet
        .receiver(
            &stream,
            named.clone(),
            Provision::Create,
            source.clone(),
            WAIT,
        )
        .await
        .unwrap();
    let first = Envelope::encode(&Event(1)).unwrap();
    let first_position = jet
        .send("events", &first, PublishOptions::default())
        .await
        .unwrap();
    let mut held = ephemeral.receive(1, WAIT).await.unwrap().remove(0);
    let temporary = held.position().consumer.clone();
    let info = native.consumer_info(&temporary).await.unwrap();
    assert!(info.config.durable_name.is_none());
    assert_eq!(info.config.inactive_threshold, Duration::from_secs(2));
    assert_eq!(held.decode().unwrap().id(), first.id());
    held.complete().await.unwrap();
    drop(ephemeral);

    let mut held = durable.receive(1, WAIT).await.unwrap().remove(0);
    assert_eq!(held.decode().unwrap().id(), first.id());
    held.complete().await.unwrap();
    drop(durable);
    timeout(WAIT, async {
        loop {
            match native.consumer_info(&temporary).await {
                Err(error) if error.kind() == ConsumerInfoErrorKind::NotFound => break,
                result => {
                    result.unwrap();
                    sleep(Duration::from_millis(100)).await;
                }
            }
        }
    })
    .await
    .unwrap();
    let info = native.consumer_info("worker").await.unwrap();
    assert_eq!(info.ack_floor.stream_sequence, first_position.sequence);

    let second = Envelope::encode(&Event(2)).unwrap();
    let second_position = jet
        .send("events", &second, PublishOptions::default())
        .await
        .unwrap();
    let mut resumed = jet
        .receiver(&stream, named, Provision::Verify, source, WAIT)
        .await
        .unwrap();
    let mut held = resumed.receive(1, WAIT).await.unwrap().remove(0);
    assert_eq!(held.position().sequence, second_position.sequence);
    assert_eq!(held.decode().unwrap().id(), second.id());
    held.complete().await.unwrap();
    drop(resumed);
    observer_client.drain().await.unwrap();
    core.close().await.unwrap();
    println!(
        "broker removed the detached ephemeral consumer and resumed the named worker at the next exact sequence"
    );
}
