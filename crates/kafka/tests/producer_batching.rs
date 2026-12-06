//! Confirmed sends for one native partition. The fixture reads broker batch boundaries.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::Instant;

use raddle_kafka::{Admin, ClientSettings, Limits, Publisher, Record, Topic, TopicSpec};
use rdkafka::ClientConfig;

fn settings(brokers: &str, count: &str, linger: &str) -> ClientSettings {
    let mut options = ClientConfig::new();
    options
        .set("bootstrap.servers", brokers)
        .set("security.protocol", "plaintext")
        .set("batch.num.messages", count)
        .set("linger.ms", linger);
    ClientSettings::try_new(options, Limits::default()).unwrap()
}

async fn send_three(publisher: &Publisher) {
    let send = |value| publisher.publish_record("out", Record::value(Some(b"one-key"), value, &[]));
    let confirmed = tokio::join!(send(b"first"), send(b"second"), send(b"third"));
    let mut offsets = [confirmed.0, confirmed.1, confirmed.2].map(|ack| {
        let receipt = ack.unwrap();
        assert_eq!(receipt.partition, 0);
        receipt.offset
    });
    offsets.sort_unstable();
    assert_eq!(offsets, [0, 1, 2]);
}

#[tokio::test]
#[ignore = "requires owned Kafka 4 fixture and direct broker batch readback"]
async fn confirmed_producer_exercises_full_partial_and_inline_native_batches() {
    let brokers = std::env::var("RADDLE_KAFKA_TEST_BROKERS").unwrap();
    assert!(brokers.starts_with("127.0.0.1:"));
    let suffix = std::env::var("RADDLE_KAFKA_BATCH_TEST_RUN").unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let [batched, inline] =
        ["batch", "inline"].map(|mode| Topic::try_new(&format!("{mode}-{suffix}")).unwrap());
    let specs = [&batched, &inline].map(|topic| TopicSpec::managed(topic.clone(), 1, 1).unwrap());
    Admin::connect(&settings(&brokers, "3", "1000"))
        .await
        .unwrap()
        .declare(&specs)
        .await
        .unwrap();

    let publisher = Publisher::connect(
        settings(&brokers, "3", "1000"),
        BTreeMap::from([("out".into(), batched)]),
    )
    .await
    .unwrap();
    let start = Instant::now();
    send_three(&publisher).await;
    let full_ms = start.elapsed().as_millis();
    let start = Instant::now();
    let partial = publisher
        .publish_record("out", Record::value(Some(b"one-key"), b"partial", &[]))
        .await
        .unwrap();
    assert_eq!((partial.partition, partial.offset), (0, 3));
    let partial_ms = start.elapsed().as_millis();
    publisher.shutdown().await.unwrap();

    let publisher = Publisher::connect(
        settings(&brokers, "1", "0"),
        BTreeMap::from([("out".into(), inline)]),
    )
    .await
    .unwrap();
    let start = Instant::now();
    send_three(&publisher).await;
    let inline_ms = start.elapsed().as_millis();
    publisher.shutdown().await.unwrap();
    println!(
        "confirmed delivery elapsed ms: full={full_ms} partial={partial_ms} inline={inline_ms}"
    );
}
