//! Registry subject and reader evolution through public Kafka framing APIs.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, Limits, Membership, Publisher,
    Receiver, SchemaFrame, Settlement, Topic, TopicSpec, TopologyOutcome,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

fn config() -> ClientConfig {
    let broker = std::env::var("RADDLE_KAFKA_TEST_BROKERS").unwrap();
    assert!(
        broker
            .strip_prefix("127.0.0.1:")
            .is_some_and(|value| value.parse::<u16>().is_ok())
    );
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", broker)
        .set("security.protocol", "plaintext");
    config
}

fn settings() -> ClientSettings {
    ClientSettings::try_new(
        config(),
        Limits {
            deadline: Duration::from_secs(30),
            ..Limits::default()
        },
    )
    .unwrap()
}

async fn codec(kind: &'static str, topic: &Topic, operation: &'static str, data: Value) -> Value {
    let topic = topic.as_str().to_owned();
    tokio::task::spawn_blocking(move || {
        let script =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance/kafka/schema_codec.py");
        let mut process = Command::new("timeout")
            .args(["85s", "python3", "-IB"])
            .arg(script)
            .args([operation, kind, &topic])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        process
            .stdin
            .take()
            .unwrap()
            .write_all(&serde_json::to_vec(&data).unwrap())
            .unwrap();
        let output = process.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{operation}/{kind}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    })
    .await
    .unwrap()
}

async fn observe(topic: &Topic, offset: i64) -> Vec<u8> {
    let topic = topic.as_str().to_owned();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = config()
            .set(
                "group.id",
                format!("raddle-registry-observer-{}", Uuid::new_v4()),
            )
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut partitions = TopicPartitionList::new();
        partitions
            .add_partition_offset(&topic, 0, Offset::Offset(offset))
            .unwrap();
        consumer.assign(&partitions).unwrap();
        let record = consumer.poll(Duration::from_secs(15)).unwrap().unwrap();
        assert_eq!(record.key(), Some(b"evolution".as_slice()));
        record.payload().unwrap().to_vec()
    })
    .await
    .unwrap()
}

#[derive(Deserialize)]
struct Prep {
    old: u32,
    new: u32,
    bytes: Vec<u8>,
}

#[derive(Deserialize)]
struct Evolved {
    new: u32,
    bytes: Vec<u8>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires owned Kafka and compatible Schema Registry plus Apache Avro codec"]
async fn registry_subject_versions_preserve_writer_identity_and_evolve_actual_data() {
    let admin = Admin::connect(&settings()).await.unwrap();
    let peer: FutureProducer = config().set("acks", "all").create().unwrap();
    for (kind, label) in [("AVRO", "avro"), ("JSON", "json")] {
        let topic = Topic::try_new(format!("raddle-registry-{label}-{}", Uuid::new_v4())).unwrap();
        let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
        assert_eq!(
            admin.declare(&specs).await.unwrap()[0].result,
            Ok(TopologyOutcome::Created)
        );
        let prep: Prep =
            serde_json::from_value(codec(kind, &topic, "prepare", Value::Null).await).unwrap();
        let sent = peer
            .send(
                FutureRecord::to(topic.as_str())
                    .partition(0)
                    .key(b"evolution")
                    .payload(&prep.bytes),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        let mut receiver = Receiver::connect(
            settings(),
            ConsumerSettings::try_new(
                format!("raddle-registry-reader-{}", Uuid::new_v4()),
                vec![topic.clone()],
                Membership::Classic,
                None,
                CommitStrategy::PerMessage,
            )
            .unwrap()
            .from_beginning(),
        )
        .await
        .unwrap();
        let record = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some(record) = receiver.receive().await.unwrap() {
                    return record;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(record.message().offset(), sent.offset);
        let frame = record.schema_frame().unwrap().unwrap();
        assert_eq!(frame.schema_id, prep.old);
        let evolved: Evolved = serde_json::from_value(
            codec(
                kind,
                &topic,
                "evolve",
                json!({ "id": frame.schema_id, "body": frame.payload }),
            )
            .await,
        )
        .unwrap();
        assert_eq!(evolved.new, prep.new);
        let publisher = Publisher::connect(
            settings(),
            BTreeMap::from([("output".into(), topic.clone())]),
        )
        .await
        .unwrap();
        let report = publisher
            .publish_schema(
                "output",
                Some(b"evolution"),
                SchemaFrame {
                    schema_id: evolved.new,
                    payload: &evolved.bytes,
                },
                &[],
            )
            .await
            .unwrap();
        assert_eq!(report.offset, sent.offset + 1);
        let bytes = observe(&topic, report.offset).await;
        let actual = codec(kind, &topic, "read", json!({ "bytes": bytes })).await;
        let expected = if kind == "AVRO" {
            json!({"order": 70, "region": "unknown"})
        } else {
            json!({"order": 70})
        };
        assert_eq!(actual, expected);
        assert_eq!(
            receiver.complete(&record).await.unwrap(),
            Settlement::Committed
        );
        receiver.shutdown().await.unwrap();
        publisher.shutdown().await.unwrap();
        assert_eq!(
            admin.delete_managed(&specs).await.unwrap()[0].result,
            Ok(TopologyOutcome::Deleted)
        );
        println!(
            "{kind}: {topic} value subject accepted v1/v2, rejected v3, native writer IDs {} -> {}; independent codec read {actual}",
            prep.old,
            prep.new,
            topic = topic.as_str()
        );
    }
    tokio::task::spawn_blocking(move || drop(peer))
        .await
        .unwrap();
    admin.shutdown().await.unwrap();
}

#[derive(Debug, Deserialize, PartialEq)]
struct Binding {
    subject: String,
    id: u32,
    bytes: Vec<u8>,
}

async fn bindings(topic: &Topic, operation: &'static str) -> [Binding; 2] {
    serde_json::from_value(codec("JSON", topic, operation, Value::Null).await).unwrap()
}

async fn open_group(topic: &Topic, group: &str) -> Receiver {
    let subscription = ConsumerSettings::try_new(
        group,
        vec![topic.clone()],
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap()
    .from_beginning();
    Receiver::connect(settings(), subscription).await.unwrap()
}

async fn committed(topic: &Topic, group: &str) -> Offset {
    let mut config = config();
    config
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false");
    let topic = topic.as_str().to_owned();
    tokio::task::spawn_blocking(move || {
        let observer: BaseConsumer = config.create().unwrap();
        let mut query = TopicPartitionList::new();
        query.add_partition(&topic, 0);
        let result = observer
            .committed_offsets(query, Duration::from_secs(10))
            .unwrap();
        let entry = result.find_partition(&topic, 0).unwrap();
        entry.error().unwrap();
        entry.offset()
    })
    .await
    .unwrap()
}

async fn receive_bound(
    receiver: &mut Receiver,
    topic: &Topic,
    offset: i64,
    expected: &Binding,
) -> raddle_kafka::Received {
    let record = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(record) = receiver.receive().await.unwrap() {
                return record;
            }
        }
    })
    .await
    .unwrap();
    let message = record.message();
    assert_eq!(message.topic(), topic.as_str());
    assert_eq!(message.partition(), 0);
    assert_eq!(message.offset(), offset);
    assert_eq!(message.key(), Some(b"binding".as_slice()));
    assert_eq!(message.payload(), Some(expected.bytes.as_slice()));
    assert_eq!(
        record.schema_frame().unwrap().unwrap().schema_id,
        expected.id
    );
    record
}

// This caller selects a registry subject. Kafka framing itself has no such policy.
fn accepts(record: &raddle_kafka::Received, selected: &str, writers: &[Binding; 2]) -> bool {
    let frame = record.schema_frame().unwrap().unwrap();
    writers
        .iter()
        .any(|writer| writer.subject == selected && writer.id == frame.schema_id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires owned Kafka and compatible Schema Registry plus Apache Avro codec"]
async fn caller_subject_mismatch_fences_valid_frames_until_same_group_redelivery() {
    let topic = Topic::try_new(format!("raddle-registry-binding-{}", Uuid::new_v4())).unwrap();
    let selected = format!("{}-value", topic.as_str());
    let alternate = format!("{selected}-alternate");
    let group = format!("raddle-binding-{}", Uuid::new_v4());
    let admin = Admin::connect(&settings()).await.unwrap();
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    assert_eq!(
        admin.declare(&specs).await.unwrap()[0].result,
        Ok(TopologyOutcome::Created)
    );
    let writers = bindings(&topic, "register-bindings").await;
    assert_eq!(writers[0].subject, alternate);
    assert_eq!(writers[1].subject, selected);
    assert_ne!(writers[0].id, writers[1].id);
    let peer: FutureProducer = config().set("acks", "all").create().unwrap();
    for (offset, writer) in [0, 1].into_iter().zip(&writers) {
        let sent = peer
            .send(
                FutureRecord::to(topic.as_str())
                    .partition(0)
                    .key(b"binding")
                    .payload(&writer.bytes),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        assert_eq!(sent.offset, offset);
    }
    assert_eq!(committed(&topic, &group).await, Offset::Invalid);
    let mut first = open_group(&topic, &group).await;
    let early = receive_bound(&mut first, &topic, 0, &writers[0]).await;
    assert!(!accepts(&early, &selected, &writers));
    let later = receive_bound(&mut first, &topic, 1, &writers[1]).await;
    assert!(accepts(&later, &selected, &writers));
    assert_eq!(first.complete(&later).await.unwrap(), Settlement::Deferred);
    assert_eq!(committed(&topic, &group).await, Offset::Invalid);
    first.shutdown().await.unwrap();
    assert_eq!(committed(&topic, &group).await, Offset::Invalid);

    // Correct only the caller's selection for the early writer. No new registration or send.
    let confirmed = bindings(&topic, "lookup-bindings").await;
    assert_eq!(confirmed, writers);
    let mut reopened = open_group(&topic, &group).await;
    for (offset, subject, writer) in [
        (0, &alternate, &confirmed[0]),
        (1, &selected, &confirmed[1]),
    ] {
        let record = receive_bound(&mut reopened, &topic, offset, writer).await;
        assert!(accepts(&record, subject, &confirmed));
        assert_eq!(
            reopened.complete(&record).await.unwrap(),
            Settlement::Committed
        );
        assert_eq!(committed(&topic, &group).await, Offset::Offset(offset + 1));
    }
    reopened.shutdown().await.unwrap();
    assert_eq!(committed(&topic, &group).await, Offset::Offset(2));
    tokio::task::spawn_blocking(move || drop(peer))
        .await
        .unwrap();
    assert_eq!(
        admin.delete_managed(&specs).await.unwrap()[0].result,
        Ok(TopologyOutcome::Deleted)
    );
    admin.shutdown().await.unwrap();
    println!(
        "BINDING: {} group {group} alternate {} selected {}; refused 0, deferred 1, closed unset; identical redelivery 0,1 committed 1,2",
        topic.as_str(),
        writers[0].id,
        writers[1].id
    );
}
