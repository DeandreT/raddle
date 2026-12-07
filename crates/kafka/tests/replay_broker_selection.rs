//! Replay through two explicit application configurations for independent brokers.
#![cfg(feature = "replay")]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::net::SocketAddrV4;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, Limits, Membership, Publisher, Topic,
    TopicReplayRequest, TopicSpec, replay_topic,
};
use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Input(String);

impl WireMessage for Input {
    const NAME: &'static str = "fixtures.kafka-replay-broker-selection";
    const VERSION: u32 = 1;
}

type Original = (String, Uuid, Vec<u8>);

fn config(variable: &str) -> ClientConfig {
    let address: SocketAddrV4 = std::env::var(variable).unwrap().parse().unwrap();
    assert!(address.ip().is_loopback());
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", address.to_string())
        .set("security.protocol", "plaintext")
        .set("isolation.level", "read_committed");
    config
}

fn settings(config: &ClientConfig) -> ClientSettings {
    ClientSettings::try_new(
        config.clone(),
        Limits {
            deadline: Duration::from_secs(30),
            ..Limits::default()
        },
    )
    .unwrap()
}

async fn setup(config: &ClientConfig, topic: &Topic, label: &str) -> Vec<Original> {
    let admin = Admin::connect(&settings(config)).await.unwrap();
    admin
        .declare(&[TopicSpec::managed(topic.clone(), 1, 1).unwrap()])
        .await
        .unwrap();
    admin.shutdown().await.unwrap();
    let routes = BTreeMap::from([("input".to_owned(), topic.clone())]);
    let publisher = Publisher::connect(settings(config), routes).await.unwrap();
    let mut originals = Vec::new();
    for offset in 0..2 {
        let value = format!("{label}-{offset}");
        let envelope = Envelope::encode(&Input(value.clone())).unwrap();
        let sent = publisher
            .publish_keyed("input", &envelope, None)
            .await
            .unwrap();
        assert_eq!((sent.partition, sent.offset), (0, offset));
        originals.push((value, envelope.id(), envelope.to_vec().unwrap()));
    }
    publisher.shutdown().await.unwrap();
    originals
}

async fn probe(
    mut config: ClientConfig,
    topic: &Topic,
    group: &str,
    seed: Option<i64>,
) -> (Option<String>, Offset) {
    config
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false");
    let topic = topic.clone();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = config.create().unwrap();
        let mut query = TopicPartitionList::new();
        query.add_partition(topic.as_str(), 0);
        // Fixture-only SDK control seeds distinct pre-existing live positions.
        let cluster = seed.map(|offset| {
            let id = consumer
                .client()
                .fetch_cluster_id(Duration::from_secs(15))
                .unwrap();
            query.set_all_offsets(Offset::Offset(offset)).unwrap();
            consumer.commit(&query, CommitMode::Sync).unwrap();
            id
        });
        let offsets = consumer
            .committed_offsets(query, Duration::from_secs(15))
            .unwrap();
        let entry = offsets.find_partition(topic.as_str(), 0).unwrap();
        entry.error().unwrap();
        (cluster, entry.offset())
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires two independent task-owned Kafka clusters on loopback"]
async fn replay_uses_only_the_selected_application_broker() {
    let default = config("RADDLE_KAFKA_TEST_BROKERS");
    let secondary = config("RADDLE_KAFKA_TEST_SECONDARY_BROKERS");
    assert_ne!(
        default.get("bootstrap.servers"),
        secondary.get("bootstrap.servers")
    );
    let topic = Topic::try_new(format!("raddle-replay-broker-{}", Uuid::new_v4())).unwrap();
    let group = format!("raddle-replay-live-{}", Uuid::new_v4());
    let live = ConsumerSettings::try_new(
        &group,
        vec![topic.clone()],
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap();
    let primary_samples = setup(&default, &topic, "default").await;
    let secondary_samples = setup(&secondary, &topic, "selected").await;
    let (default_id, default_before) = probe(default.clone(), &topic, &group, Some(1)).await;
    let (secondary_id, secondary_before) = probe(secondary.clone(), &topic, &group, Some(2)).await;
    assert_ne!(default_id, secondary_id);
    assert_eq!(
        (default_before, secondary_before),
        (Offset::Offset(1), Offset::Offset(2))
    );

    let handled = Arc::new(Mutex::new(Vec::<Original>::new()));
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.local("listener", queue).unwrap();
    bus.handle::<Input, _, _>("listener", {
        let handled = handled.clone();
        move |input, context| {
            let handled = handled.clone();
            async move {
                handled.lock().unwrap().push((
                    input.0,
                    context.envelope().id(),
                    context.envelope().to_vec().unwrap(),
                ));
                Ok(())
            }
        }
    })
    .unwrap();
    let endpoint = bus
        .build()
        .receiving_endpoint(
            "listener",
            TrustedOrigin::authenticated("fixture-tenant", "listener", None).unwrap(),
        )
        .unwrap();
    // Exercise the same public API with each retained application configuration.
    let primary_client = settings(&default);
    let selected_client = settings(&secondary);
    let request = TopicReplayRequest::new(topic.clone())
        .with_group_id(&group)
        .unwrap();

    let trace = std::env::var_os("RADDLE_KAFKA_TEST_DEFAULT_TRACE");
    let default_frames = || {
        trace
            .as_ref()
            .map(|path| std::fs::metadata(path).unwrap().len())
    };
    let frames_before = default_frames();
    let selected = replay_topic(&selected_client, &live, &request, &endpoint)
        .await
        .unwrap();
    let frames_after_selected = default_frames();
    assert_eq!(frames_before, frames_after_selected);
    assert_eq!(selected.records_replayed, 2);
    assert_eq!(
        std::mem::take(&mut *handled.lock().unwrap()),
        secondary_samples
    );
    let (_, default_after) = probe(default.clone(), &topic, &group, None).await;
    let (_, secondary_after) = probe(secondary.clone(), &topic, &group, None).await;
    assert_eq!(
        (default_after, secondary_after),
        (default_before, secondary_before)
    );

    let frames_before_default = default_frames();
    let primary = replay_topic(&primary_client, &live, &request, &endpoint)
        .await
        .unwrap();
    let frames_after_default = default_frames();
    if let (Some(before), Some(after)) = (frames_before_default, frames_after_default) {
        assert!(
            after > before,
            "the trace must observe ordinary default replay"
        );
    }
    assert_eq!(primary.records_replayed, 2);
    assert_eq!(
        std::mem::take(&mut *handled.lock().unwrap()),
        primary_samples
    );
    println!(
        "default_cluster={} selected_cluster={} selected_originals={:?} default_originals={:?} default_frames_during_selected={frames_before:?}->{frames_after_selected:?} default_frames_during_default={frames_before_default:?}->{frames_after_default:?} live_commits_before=({default_before:?},{secondary_before:?}) after_selected=({default_after:?},{secondary_after:?})",
        default_id.unwrap(),
        secondary_id.unwrap(),
        secondary_samples
            .iter()
            .map(|record| &record.0)
            .collect::<Vec<_>>(),
        primary_samples
            .iter()
            .map(|record| &record.0)
            .collect::<Vec<_>>(),
    );

    for client in [&primary_client, &selected_client] {
        let admin = Admin::connect(client).await.unwrap();
        admin
            .delete_managed(&[TopicSpec::managed(topic.clone(), 1, 1).unwrap()])
            .await
            .unwrap();
        admin.shutdown().await.unwrap();
    }
}
