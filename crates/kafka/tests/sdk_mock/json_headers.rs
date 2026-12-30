use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use chrono::DateTime;
use raddle::RuntimeBuilder;
use raddle::wire::WireMessage;
use raddle_kafka::{
    CommitStrategy, ConsumerSettings, ForeignScope, Header, Listener, ListenerError, Membership,
    Publisher, RawJson, Receiver, Record, Topic,
};
use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use raddle_serialization::{EndpointCodecs, Error, Limits, Registry};
use rdkafka::message::Message;
use rdkafka::mocking::MockCluster;

use super::{next, settings};

#[derive(serde::Serialize, serde::Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.kafka-order";
    const VERSION: u32 = 1;
}

const KEY: &str = "wolverine-kafka-record-key";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_json_keeps_the_native_key_and_uses_the_selected_producer_partition() {
    use raddle::wire::Envelope;
    use rdkafka::message::Headers;

    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("keyed-orders", 7, 1).unwrap();
    let servers = cluster.bootstrap_servers();
    let topic = Topic::try_new("keyed-orders").unwrap();
    let routes = BTreeMap::from([("orders".into(), topic.clone())]);
    let mut native = rdkafka::ClientConfig::new();
    native
        .set("bootstrap.servers", &servers)
        .set("security.protocol", "plaintext");
    let ordinary = Publisher::connect(settings(&servers), routes.clone())
        .await
        .unwrap();
    let v7 = Publisher::connect_wolverine_v7(native.clone(), Default::default(), routes.clone())
        .await
        .unwrap();
    native.set("topic.partitioner", "consistent_random");
    let restored = Publisher::connect_wolverine_v7(native, Default::default(), routes)
        .await
        .unwrap();
    let subscription = ConsumerSettings::try_new(
        "orders-reader",
        vec![topic],
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap()
    .from_beginning();
    let mut receiver = Receiver::connect(settings(&servers), subscription)
        .await
        .unwrap();
    let mut registry = Registry::default();
    registry.json::<Order>().unwrap();
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default()).unwrap());
    let mapper =
        || RawJson::new::<Order>(codecs.clone(), ["label".into(), "partition-key".into()]).unwrap();
    let legacy = mapper();
    let projected = mapper().with_wolverine_v7_headers();
    let scope = ForeignScope::new("cluster", "north", "orders-reader").unwrap();
    let headers = [
        ("label", "caller"),
        ("partition-key", "1234"),
        ("group-id", "other"),
    ]
    .map(|(name, value)| Header::try_new(name, Some(value.as_bytes().to_vec())).unwrap());
    // The same UTF-8 key maps to 6 under Java Murmur2 and 5 under CRC32.
    // Read each delivery before sending the next: no cross-partition ordering assumption.
    let key = "café";
    for (publisher, partition, number) in [(&v7, 6, 1), (&ordinary, 5, 2), (&restored, 5, 3)] {
        let order = Envelope::encode(&Order(number)).unwrap();
        let body = projected.encode(&order, &headers).unwrap();
        assert_eq!(legacy.encode(&order, &headers).unwrap(), body);
        let receipt = publisher
            .publish_record(
                "orders",
                Record::value(Some(key.as_bytes()), &body, &headers),
            )
            .await
            .unwrap();
        assert_eq!(receipt.partition, partition);
        let record = next(&mut receiver).await;
        let message = record.message();
        assert_eq!(
            (message.partition(), message.offset()),
            (partition, receipt.offset)
        );
        assert_eq!(message.key(), Some(key.as_bytes()));
        assert_eq!(message.payload(), Some(body.as_slice()));
        let wire = message.headers().unwrap();
        assert_eq!(wire.count(), headers.len());
        for (actual, expected) in wire.iter().zip(&headers) {
            assert_eq!(
                (actual.key, actual.value),
                (expected.name(), expected.value())
            );
        }
        let decode = |mapper: &RawJson| {
            mapper
                .decode(&record, &scope, None, DateTime::UNIX_EPOCH)
                .unwrap()
                .unwrap()
        };
        let mapped = decode(&projected);
        let plain = decode(&legacy);
        assert_eq!(mapped.decode::<Order>().unwrap().0, number);
        assert_eq!(mapped.id(), plain.id());
        assert_eq!(mapped.headers()[KEY], key);
        assert_eq!(mapped.headers()["label"], "caller");
        assert!(!mapped.headers().contains_key("partition-key"));
        assert_eq!(plain.headers()["partition-key"], "1234");
        assert!(!plain.headers().contains_key(KEY));
        receiver.complete(&record).await.unwrap();
    }
    receiver.shutdown().await.unwrap();
    for publisher in [ordinary, v7, restored] {
        publisher.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v7_projects_first_application_headers_without_changing_origin_or_identity() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("orders", 1, 1).unwrap();
    let servers = cluster.bootstrap_servers();
    let topic = Topic::try_new("orders").unwrap();
    let publisher = Publisher::connect(
        settings(&servers),
        BTreeMap::from([("input".into(), topic.clone())]),
    )
    .await
    .unwrap();
    let headers = [
        ("label", Some("first")),
        ("label", Some("last")),
        ("masked", None),
        ("masked", Some("late")),
        ("retained", Some("early")),
        ("retained", None),
        ("empty", Some("")),
        ("tenant-id", Some("other")),
        ("source", Some("other-source")),
        ("group-id", Some("wrong")),
        ("partition-key", Some("wrong")),
        ("message-type", Some("wolverine-ping")),
        ("id", Some("forged")),
        ("raddle-reply-to", Some("forged")),
        ("raddle-retry-state", Some("forged")),
        (KEY, Some("forged")),
    ]
    .map(|(name, value)| Header::try_new(name, value.map(|v| v.as_bytes().to_vec())).unwrap());
    let mut headers = headers.to_vec();
    headers.push(Header::try_new("masked", Some(vec![0xff])).unwrap());
    for key in [
        Some(&b"actual"[..]),
        None,
        Some(&b""[..]),
        Some(&b"\xff"[..]),
    ] {
        publisher
            .publish_record("input", Record::value(key, b"47", &headers))
            .await
            .unwrap();
    }
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    bus.local("orders", queue).unwrap();
    bus.handle::<Order, _, _>("orders", {
        let seen = seen.clone();
        move |order, context| {
            assert_eq!(order.0, 47);
            assert_eq!(context.origin().tenant(), "north");
            assert_eq!(context.origin().source(), "configured");
            seen.lock().unwrap().push(context.envelope().clone());
            async { Ok(()) }
        }
    })
    .unwrap();
    let endpoint = bus
        .build()
        .receiving_endpoint(
            "orders",
            TrustedOrigin::authenticated("north", "configured", None).unwrap(),
        )
        .unwrap();
    let inline = Listener::new(topic.clone(), endpoint.clone())
        .with_wolverine_v7_raw_json::<Order>()
        .unwrap();
    let legacy = Listener::new(topic.clone(), endpoint)
        .with_raw_json::<Order>()
        .unwrap();
    let mut registry = Registry::default();
    registry.json::<Order>().unwrap();
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default()).unwrap());
    let mapper = || {
        RawJson::new::<Order>(
            codecs.clone(),
            ["label".into(), "masked".into(), "source".into()],
        )
        .unwrap()
    };
    let scope = ForeignScope::new("cluster", "north", "reader").unwrap();
    let subscription = ConsumerSettings::try_new(
        "reader",
        vec![topic],
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap()
    .from_beginning();
    let mut receiver = Receiver::connect(settings(&servers), subscription)
        .await
        .unwrap();
    let v7 = mapper().with_wolverine_v7_headers();
    for expected in ["actual", "", ""] {
        let record = next(&mut receiver).await;
        inline.dispatch_current(&record).await.unwrap();
        inline.dispatch(&record).await.unwrap();
        legacy.dispatch(&record).await.unwrap();
        {
            let mut seen = seen.lock().unwrap();
            let [first, second, default] = seen.as_slice() else {
                panic!("expected three deliveries")
            };
            assert_ne!(first.id(), second.id());
            assert!(first.dispatch().is_none());
            assert!(first.correlation_id().is_none());
            assert_eq!(
                first.headers(),
                &BTreeMap::from([
                    ("label".into(), "first".into()),
                    ("empty".into(), String::new()),
                    ("retained".into(), "early".into()),
                    (KEY.into(), expected.into()),
                ])
            );
            assert_eq!(default.headers()["label"], "last");
            assert_eq!(default.headers()["masked"], "\u{fffd}");
            assert!(!default.headers().contains_key("retained"));
            seen.clear();
        }
        assert!(matches!(
            mapper().decode(&record, &scope, None, DateTime::UNIX_EPOCH),
            Err(Error::Malformed)
        ));
        let mapped = v7
            .decode(&record, &scope, None, DateTime::UNIX_EPOCH)
            .unwrap()
            .unwrap();
        assert_eq!(mapped.id(), scope.id(&record));
        assert_eq!(
            mapped.headers(),
            &BTreeMap::from([
                ("label".into(), "first".into()),
                (KEY.into(), expected.into())
            ])
        );
        assert_eq!(receiver.pending(), 1);
        receiver.complete(&record).await.unwrap();
    }
    let binary = next(&mut receiver).await;
    assert_eq!(binary.message().key(), Some(&b"\xff"[..]));
    assert!(matches!(
        inline.dispatch(&binary).await,
        Err(ListenerError::Decode(_))
    ));
    assert!(matches!(
        v7.decode(&binary, &scope, None, DateTime::UNIX_EPOCH),
        Err(Error::Malformed)
    ));
    assert!(seen.lock().unwrap().is_empty());
    assert_eq!(receiver.pending(), 1);
    receiver.shutdown().await.unwrap();
}
