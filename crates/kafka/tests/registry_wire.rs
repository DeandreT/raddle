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
