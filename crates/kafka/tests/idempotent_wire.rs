//! A real broker handles both initial requests; the fixture loses both replies.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use raddle_kafka::{
    Admin, ClientSettings, Limits, Publisher, Record, Topic, TopicSpec, TopologyOutcome,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use uuid::Uuid;

fn config() -> ClientConfig {
    let endpoint = std::env::var("RADDLE_KAFKA_TEST_BROKERS").unwrap();
    assert!(
        endpoint
            .strip_prefix("127.0.0.1:")
            .is_some_and(|port| port.parse::<u16>().is_ok())
    );
    assert!(
        std::env::var("RADDLE_KAFKA_CRC_CONTROL")
            .unwrap()
            .starts_with("127.0.0.1:")
    );
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", endpoint)
        .set("security.protocol", "plaintext");
    config
}

fn settings(options: ClientConfig) -> ClientSettings {
    ClientSettings::try_new(
        options,
        Limits {
            deadline: Duration::from_secs(30),
            ..Limits::default()
        },
    )
    .unwrap()
}

async fn records(topic: &Topic) -> Vec<(i64, Vec<u8>)> {
    let topic = topic.as_str().to_owned();
    tokio::task::spawn_blocking(move || {
        let native: BaseConsumer = config()
            .set(
                "group.id",
                format!("idempotence-observer-{}", Uuid::new_v4()),
            )
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let (low, end) = native
            .fetch_watermarks(&topic, 0, Duration::from_secs(10))
            .unwrap();
        assert_eq!(low, 0);
        assert!(
            (1..=2).contains(&end),
            "expected only the initial record and possible repeat"
        );
        let mut partitions = TopicPartitionList::new();
        partitions
            .add_partition_offset(&topic, 0, Offset::Beginning)
            .unwrap();
        native.assign(&partitions).unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut records = Vec::new();
        while records.len() < end as usize && Instant::now() < deadline {
            if let Some(result) = native.poll(Duration::from_millis(200)) {
                let message = result.unwrap();
                assert_eq!(message.key(), Some(b"immutable-key".as_slice()));
                records.push((message.offset(), message.payload().unwrap().to_vec()));
            }
        }
        records
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the run-owned Kafka delivery-report loss wire fixture"]
async fn lost_real_broker_report_retries_same_batch_without_duplicate_only_when_enabled() {
    let admin = Admin::connect(&settings(config())).await.unwrap();
    for (mode, enabled, last_offset) in [("enabled", "true", 0), ("disabled", "false", 1)] {
        let topic =
            Topic::try_new(format!("raddle-idempotence-{mode}-{}", Uuid::new_v4())).unwrap();
        let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
        assert_eq!(
            admin.declare(&specs).await.unwrap()[0].result,
            Ok(TopologyOutcome::Created)
        );
        let mut options = config();
        options
            .set("client.id", format!("raddle-idempotence-{mode}"))
            .set("enable.idempotence", enabled)
            .set("retries", "3")
            .set("linger.ms", "0");
        let publisher = Publisher::connect(
            settings(options),
            BTreeMap::from([("input".into(), topic.clone())]),
        )
        .await
        .unwrap();
        let payload = Uuid::new_v4().as_bytes().to_vec();
        let confirmed = publisher
            .publish_record(
                "input",
                Record::value(Some(b"immutable-key"), &payload, &[]),
            )
            .await
            .unwrap();
        assert_eq!((confirmed.partition, confirmed.offset), (0, last_offset));
        let expected: Vec<_> = (0..=last_offset)
            .map(|position| (position, payload.clone()))
            .collect();
        assert_eq!(records(&topic).await, expected);
        println!(
            "idempotence {mode}: one Raddle call, confirmed offset {last_offset}, records={}",
            expected.len()
        );
        if mode == "enabled" {
            let new_call = publisher
                .publish_record(
                    "input",
                    Record::value(Some(b"immutable-key"), &payload, &[]),
                )
                .await
                .unwrap();
            assert_eq!(new_call.offset, 1);
            assert_eq!(
                records(&topic).await,
                vec![(0, payload.clone()), (1, payload)]
            );
            println!(
                "idempotence enabled: separate identical application call appended at offset 1"
            );
        }
        publisher.shutdown().await.unwrap();
        assert_eq!(
            admin.delete_managed(&specs).await.unwrap()[0].result,
            Ok(TopologyOutcome::Deleted)
        );
    }
    admin.shutdown().await.unwrap();
}
