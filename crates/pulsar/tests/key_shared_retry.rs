//! Broker-backed key affinity, individual settlement and native redelivery.
#![allow(clippy::unwrap_used)]

#[path = "key_shared_retry/inline_effects.rs"]
mod inline_effects;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_pulsar::{
    Connection, DeadLetterPolicy, Error, InitialPosition, Receiver, RetrySubscription, Topic,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Letter(u32);

impl WireMessage for Letter {
    const NAME: &'static str = "test.pulsar-letter";
    const VERSION: u32 = 1;
}

fn fixture(name: &str) -> (String, Topic, Url) {
    let broker = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    let admin = Url::parse(&std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap()).unwrap();
    let leaf = format!("{name}-{}", Uuid::new_v4().simple());
    let topic = Topic::try_new(&format!("persistent://{namespace}/{leaf}")).unwrap();
    let stats = admin
        .join(&format!("/admin/v2/persistent/{namespace}/{leaf}/stats"))
        .unwrap();
    (broker, topic, stats)
}

async fn broker_stats(stats: &Url) -> Value {
    reqwest::Client::new()
        .get(stats.clone())
        .timeout(WAIT)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn drain(
    receiver: &mut Receiver,
    topic: &Topic,
    observed: &AtomicUsize,
    expected: usize,
) -> Vec<(String, Uuid)> {
    let mut own = Vec::new();
    while observed.load(Ordering::Acquire) < expected {
        if let Some(held) = receiver.receive(Duration::from_millis(100)).await.unwrap() {
            let envelope = held.decode().unwrap();
            let key = held.partition_key().unwrap().to_owned();
            assert_eq!(held.topic(), topic.as_str());
            let value = envelope.decode::<Letter>().unwrap().0;
            assert_eq!(key, format!("group-{}", value / 2));
            own.push((key, envelope.id()));
            held.complete().await.unwrap();
            observed.fetch_add(1, Ordering::Release);
        }
    }
    own
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace"]
async fn key_shared_consumers_use_both_nodes_without_straddling_keys() {
    let (broker, topic, stats) = fixture("key-affinity");
    let publisher_connection = Connection::connect(&broker).await.unwrap();
    let first_connection = Connection::connect(&broker).await.unwrap();
    let second_connection = Connection::connect(&broker).await.unwrap();
    let publisher = publisher_connection
        .publisher("letters", &topic)
        .await
        .unwrap();
    let mut first = first_connection
        .receiver_key_shared(&topic, "workers", InitialPosition::Earliest)
        .await
        .unwrap();
    let mut second = second_connection
        .receiver_key_shared(&topic, "workers", InitialPosition::Earliest)
        .await
        .unwrap();
    assert_eq!(
        broker_stats(&stats).await["subscriptions"]["workers"]["type"],
        "Key_Shared"
    );

    let mut originals = BTreeSet::new();
    for value in 0..64 {
        let envelope = Envelope::encode(&Letter(value)).unwrap();
        originals.insert(envelope.id());
        publisher
            .publish_keyed("letters", &envelope, &format!("group-{}", value / 2))
            .await
            .unwrap();
    }
    let observed = AtomicUsize::new(0);
    let (left, right) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            drain(&mut first, &topic, &observed, originals.len()),
            drain(&mut second, &topic, &observed, originals.len())
        )
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "Key_Shared observed {} of {} original receipts",
            observed.load(Ordering::Acquire),
            originals.len()
        )
    });
    assert!(!left.is_empty() && !right.is_empty());
    let mut owners = BTreeMap::new();
    let mut ids = BTreeSet::new();
    for (node, deliveries) in [&left, &right].into_iter().enumerate() {
        for (key, id) in deliveries {
            if let Some(owner) = owners.insert(key, node) {
                assert_eq!(owner, node, "a key never straddles live nodes");
            }
            assert!(
                ids.insert(*id),
                "each original delivered once in this fixture"
            );
        }
    }
    assert_eq!(ids, originals);
    first.close().await.unwrap();
    second.close().await.unwrap();
    assert_eq!(
        broker_stats(&stats).await["subscriptions"]["workers"]["msgBacklog"],
        0
    );
    let mut resumed = second_connection
        .receiver_key_shared(&topic, "workers", InitialPosition::Latest)
        .await
        .unwrap();
    assert!(
        resumed
            .receive(Duration::from_millis(300))
            .await
            .unwrap()
            .is_none()
    );
    resumed.close().await.unwrap();
    publisher.close().await.unwrap();
    println!(
        "two Key_Shared nodes: {} + {} originals, no key straddled, named subscription resumed",
        left.len(),
        right.len()
    );
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace"]
async fn shared_native_retry_redelivers_the_same_broker_id_without_republish() {
    let (broker, topic, stats) = fixture("native-retry");
    let connection = Connection::connect(&broker).await.unwrap();
    let publisher = connection.publisher("letters", &topic).await.unwrap();
    let mut shared = connection
        .receiver_shared(&topic, "shared", InitialPosition::Earliest)
        .await
        .unwrap();
    let mut exclusive = connection
        .receiver(&topic, "exclusive", InitialPosition::Earliest)
        .await
        .unwrap();
    let original = Envelope::encode(&Letter(8)).unwrap();
    publisher.publish("letters", &original).await.unwrap();
    let held = shared.receive(WAIT).await.unwrap().unwrap();
    let native_id = held.message_id();
    assert_eq!(held.decode().unwrap().id(), original.id());
    held.retry().await.unwrap();
    let recovered = shared.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(recovered.message_id(), native_id);
    assert_eq!(recovered.decode().unwrap().id(), original.id());
    recovered.complete().await.unwrap();
    assert!(
        shared
            .receive(Duration::from_millis(300))
            .await
            .unwrap()
            .is_none()
    );

    let read_only = exclusive.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(read_only.message_id(), native_id);
    assert!(matches!(read_only.retry().await, Err(Error::Invalid(_))));
    exclusive.close().await.unwrap();
    let mut resumed = connection
        .receiver(&topic, "exclusive", InitialPosition::Latest)
        .await
        .unwrap();
    let still_pending = resumed.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(still_pending.message_id(), native_id);
    still_pending.complete().await.unwrap();
    let counters = broker_stats(&stats).await;
    assert_eq!(
        counters["msgInCounter"], 1,
        "only the original was published"
    );
    resumed.close().await.unwrap();
    shared.close().await.unwrap();
    publisher.close().await.unwrap();
    println!(
        "Shared NAK preserved broker ID and did not republish; Exclusive refused it with custody intact"
    );
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace"]
async fn opted_shared_and_key_shared_dlqs_keep_the_original_identity() {
    for mode in [RetrySubscription::Shared, RetrySubscription::KeyShared] {
        let (broker, topic, stats) = fixture("native-dlq");
        let (namespace, _) = topic.as_str().rsplit_once('/').unwrap();
        let dead =
            Topic::try_new(&format!("{namespace}/dead-{}", Uuid::new_v4().simple())).unwrap();
        let policy = DeadLetterPolicy::new(dead.clone(), 2).unwrap();
        assert!(DeadLetterPolicy::new(dead.clone(), 0).is_err());
        let connection = Connection::connect(&broker).await.unwrap();
        let own_topic = DeadLetterPolicy::new(topic.clone(), 2).unwrap();
        assert!(matches!(
            connection
                .receiver_with_dead_letters(
                    &topic,
                    "invalid",
                    InitialPosition::Earliest,
                    mode,
                    &own_topic
                )
                .await,
            Err(Error::Invalid(_))
        ));
        let other = Topic::try_new("persistent://outside/unrelated/dead").unwrap();
        let other_namespace = DeadLetterPolicy::new(other, 2).unwrap();
        assert!(matches!(
            connection
                .receiver_with_dead_letters(
                    &topic,
                    "invalid",
                    InitialPosition::Earliest,
                    mode,
                    &other_namespace
                )
                .await,
            Err(Error::Invalid(_))
        ));

        // Keep a durable observer subscription before publishing any copies.
        let observer = pulsar::Pulsar::builder(&broker, pulsar::TokioExecutor)
            .build()
            .await
            .unwrap();
        let open_observer = || {
            observer
                .consumer()
                .with_topic(dead.as_str())
                .with_subscription("inspect")
                .with_options(
                    pulsar::consumer::ConsumerOptions::default()
                        .durable(true)
                        .with_initial_position(pulsar::consumer::InitialPosition::Earliest),
                )
                .build::<Vec<u8>>()
        };
        open_observer().await.unwrap().close().await.unwrap();
        let mut probe = connection
            .receiver(&dead, "proof", InitialPosition::Earliest)
            .await
            .unwrap();
        let mut receiver = connection
            .receiver_with_dead_letters(&topic, "workers", InitialPosition::Earliest, mode, &policy)
            .await
            .unwrap();
        let publisher = connection.publisher("letters", &topic).await.unwrap();
        let failed = Envelope::encode(&Letter(4)).unwrap();
        publisher
            .publish_keyed("letters", &failed, "failed-key")
            .await
            .unwrap();
        let original = receiver.receive(WAIT).await.unwrap().unwrap();
        let native_id = original.message_id();
        assert_eq!(original.decode().unwrap().id(), failed.id());
        original.retry().await.unwrap();
        let retry = receiver.receive(WAIT).await.unwrap().unwrap();
        assert_eq!(retry.message_id(), native_id);
        assert_eq!(retry.decode().unwrap().id(), failed.id());
        retry.retry().await.unwrap();
        let forwarded = probe.receive(WAIT).await.unwrap().unwrap();
        assert_eq!(forwarded.decode().unwrap().id(), failed.id());
        forwarded.complete().await.unwrap();
        probe.close().await.unwrap();

        let neighbor = Envelope::encode(&Letter(5)).unwrap();
        publisher
            .publish_keyed("letters", &neighbor, "independent-key")
            .await
            .unwrap();
        let held = receiver.receive(WAIT).await.unwrap().unwrap();
        assert_eq!(held.decode().unwrap().id(), neighbor.id());
        held.complete().await.unwrap();
        receiver.close().await.unwrap();

        let mut inspect = open_observer().await.unwrap();
        let copy = tokio::time::timeout(WAIT, inspect.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(copy.payload.data, failed.to_vec().unwrap());
        assert_eq!(copy.metadata().partition_key.as_deref(), Some("failed-key"));
        assert!(
            copy.metadata()
                .properties
                .iter()
                .any(|property| property.key == "REAL_TOPIC" && property.value == topic.as_str())
        );
        inspect.ack(&copy).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(300), inspect.next())
                .await
                .is_err()
        );
        inspect.close().await.unwrap();
        let mut resumed = connection
            .receiver_with_dead_letters(&topic, "workers", InitialPosition::Latest, mode, &policy)
            .await
            .unwrap();
        assert!(
            resumed
                .receive(Duration::from_millis(400))
                .await
                .unwrap()
                .is_none()
        );
        resumed.close().await.unwrap();
        let counters = broker_stats(&stats).await;
        assert_eq!(counters["msgInCounter"], 2);
        assert_eq!(counters["subscriptions"]["workers"]["msgBacklog"], 0);
        publisher.close().await.unwrap();
        println!(
            "{mode:?}: native retry preserved broker ID, then one DLQ copy with original bytes/key; neighbor acknowledged; source and DLQ reopened"
        );
    }
}
