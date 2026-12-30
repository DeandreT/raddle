//! Native librdkafka routing against an in-process mock cluster, without a broker fixture.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use raddle_kafka::{ClientSettings, Limits, Publisher, Record, Topic};
use rdkafka::ClientConfig;
use rdkafka::mocking::MockCluster;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v7_routes_exact_key_bytes_with_java_murmur2_unless_overridden() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("routing", 7, 1).unwrap();
    let routes = BTreeMap::from([("out".into(), Topic::try_new("routing").unwrap())]);
    let mut options = ClientConfig::new();
    options
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("security.protocol", "plaintext");
    let limits = Limits::default();
    let v7 = Publisher::connect_wolverine_v7(options.clone(), limits, routes.clone())
        .await
        .unwrap();
    let ordinary = Publisher::connect(
        ClientSettings::try_new(options.clone(), limits).unwrap(),
        routes.clone(),
    )
    .await
    .unwrap();
    options.set("topic.partitioner", "consistent_random");
    let restored = Publisher::connect_wolverine_v7(options, limits, routes)
        .await
        .unwrap();

    // (bytes, (Java Murmur2 & 0x7fff_ffff) % 7, unsigned CRC32 % 7).
    // "kafka" and "1234" have high-bit-set Java hashes d067cf64 and 9fc97b14.
    for (key, java, crc) in [
        (b"kafka".as_slice(), 3, 6),
        (b"1234", 0, 2),
        ("café".as_bytes(), 6, 5),
        ("東京".as_bytes(), 2, 4),
        (b"\xff\0A", 4, 3),
    ] {
        for (publisher, expected) in [(&v7, java), (&ordinary, crc), (&restored, crc)] {
            let report = publisher
                .publish_record("out", Record::value(Some(key), b"value", &[]))
                .await
                .unwrap();
            assert_eq!(report.partition, expected, "{key:?}");
        }
    }
    for publisher in [v7, ordinary, restored] {
        publisher.shutdown().await.unwrap();
    }
}
