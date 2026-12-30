//! Interoperability with an independent native Kafka SDK producer and consumer.

use raddle_kafka::SchemaFrame;
#[cfg(any(feature = "cloudevents", feature = "raw-json"))]
use rdkafka::message::Header as NativeHeader;
use rdkafka::message::{OwnedHeaders, OwnedMessage};
use rdkafka::producer::{FutureProducer, FutureRecord};

use super::custody::committed;
use super::*;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct VersionOne {
    order: u32,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct VersionTwo {
    order: u32,
    region: String,
}

impl WireMessage for VersionTwo {
    const NAME: &'static str = "test.kafka.wire.order";
    const VERSION: u32 = 2;
}

async fn native_send(peer: &FutureProducer, topic: &Topic, value: &[u8], headers: OwnedHeaders) {
    peer.send(
        FutureRecord::to(topic.as_str())
            .partition(0)
            .key(b"\0native\xff".as_slice())
            .payload(value)
            .headers(headers),
        Duration::from_secs(10),
    )
    .await
    .unwrap();
}

async fn native_read(topic: &Topic, offset: i64, count: usize) -> Vec<OwnedMessage> {
    let topic = topic.as_str().to_owned();
    tokio::task::spawn_blocking(move || {
        let observer: BaseConsumer = config()
            .set("group.id", format!("native-wire-{}", Uuid::new_v4()))
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset(&topic, 0, Offset::Offset(offset))
            .unwrap();
        observer.assign(&assignment).unwrap();
        (0..count)
            .map(|_| {
                observer
                    .poll(Duration::from_secs(15))
                    .unwrap()
                    .unwrap()
                    .detach()
            })
            .collect()
    })
    .await
    .unwrap()
}

async fn consumer(topic: &Topic, group: &str) -> Receiver {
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

#[cfg(any(feature = "cloudevents", feature = "raw-json"))]
fn write_header(headers: OwnedHeaders, key: &str, value: Option<&[u8]>) -> OwnedHeaders {
    headers.insert(NativeHeader { key, value })
}

#[cfg(feature = "raw-json")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable native Kafka 4 fixture"]
async fn raw_json_keeps_configured_projection_and_scoped_foreign_id_on_rewind() {
    use raddle_kafka::{ForeignScope, RawJson};
    use raddle_serialization::{EndpointCodecs, Limits as CodecLimits, Registry};
    use std::sync::Arc;

    let topic = name("foreign-json");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    assert_eq!(
        admin.declare(&specs).await.unwrap()[0].result,
        Ok(TopologyOutcome::Created)
    );
    let peer: FutureProducer = config().create().unwrap();
    let input = VersionTwo {
        order: 8,
        region: "west".into(),
    };
    let bytes = serde_json::to_vec(&input).unwrap();
    let wire_id = Uuid::new_v4().to_string();
    let stamp = chrono::Utc::now().timestamp_millis() - 1_000;
    let mut headers = OwnedHeaders::new();
    for (name, value) in [
        ("Tenant_ID", "off-route"),
        ("saga-id", "foreign-saga"),
        ("ID", wire_id.as_str()),
        ("correlation-id", wire_id.as_str()),
        ("Wolverine.Protocol-Version", "999"),
        ("request-label", "wanted"),
    ] {
        headers = write_header(headers, name, Some(value.as_bytes()));
    }
    peer.send(
        FutureRecord::to(topic.as_str())
            .partition(0)
            .key(b"foreign-key")
            .payload(&bytes)
            .headers(headers)
            .timestamp(stamp),
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    let mut registry = Registry::default();
    registry.json::<VersionTwo>().unwrap();
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), CodecLimits::default()).unwrap());
    assert!(matches!(
        RawJson::new::<VersionTwo>(Arc::clone(&codecs), ["Tenant-ID".into()]),
        Err(raddle_serialization::Error::Configuration)
    ));
    let mapper = RawJson::new::<VersionTwo>(codecs, ["request-label".into()]).unwrap();
    let group = format!("raddle-foreign-{}", Uuid::new_v4());
    let scope = ForeignScope::new("a-cluster", "own-tenant", &group).unwrap();
    let fallback = chrono::DateTime::from_timestamp(0, 0).unwrap();
    let mut first = consumer(&topic, &group).await;
    let original = next(&mut first).await;
    let mapped = mapper
        .decode(&original, &scope, None, fallback)
        .unwrap()
        .unwrap();
    assert_eq!(mapped.decode::<VersionTwo>().unwrap(), input);
    assert_eq!(mapped.created_at().timestamp_millis(), stamp);
    assert_ne!(mapped.id().to_string(), wire_id);
    assert_eq!(
        mapped.headers(),
        &BTreeMap::from([("request-label".into(), "wanted".into())])
    );
    assert!(mapped.metadata().correlation_id.is_none());
    assert_eq!(committed(&group, &topic, 0).await, None);
    first.shutdown().await.unwrap();

    let mut rewind = consumer(&topic, &group).await;
    let redelivery = next(&mut rewind).await;
    assert_eq!(redelivery.message().offset(), original.message().offset());
    assert_eq!(scope.id(&redelivery), mapped.id());
    let other_group = format!("raddle-foreign-other-{}", Uuid::new_v4());
    let mut independent = consumer(&topic, &other_group).await;
    let the_same_record = next(&mut independent).await;
    for other_scope in [
        ForeignScope::new("other-cluster", "own-tenant", &group).unwrap(),
        ForeignScope::new("a-cluster", "other-tenant", &group).unwrap(),
        ForeignScope::new("a-cluster", "own-tenant", &other_group).unwrap(),
    ] {
        assert_ne!(other_scope.id(&the_same_record), mapped.id());
    }
    let verified = Uuid::new_v4();
    let overridden = mapper
        .decode(&redelivery, &scope, Some(verified), fallback)
        .unwrap()
        .unwrap();
    assert_eq!(overridden.id(), verified);
    assert_eq!(
        rewind.complete(&redelivery).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(1));
    assert_eq!(committed(&other_group, &topic, 0).await, None);
    rewind.shutdown().await.unwrap();
    independent.shutdown().await.unwrap();

    let headers = [Header::try_new("out-label", Some(b"value".to_vec())).unwrap()];
    let json = mapper.encode(&mapped, &headers).unwrap();
    let forbidden = [Header::try_new("raddle_protocol_version", None).unwrap()];
    assert!(matches!(
        mapper.encode(&mapped, &forbidden),
        Err(raddle_serialization::Error::Reserved)
    ));
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    let ack = publisher
        .publish_record("input", Record::value(Some(b"user-key"), &json, &headers))
        .await
        .unwrap();
    let output = native_read(&topic, ack.offset, 1).await;
    assert_eq!(output[0].key(), Some(b"user-key".as_slice()));
    assert_eq!(
        serde_json::from_slice::<VersionTwo>(output[0].payload().unwrap()).unwrap(),
        input
    );
    let native = output[0].headers().unwrap();
    assert_eq!(native.count(), 1);
    assert_eq!(native.get(0).key, "out-label");
    assert_eq!(native.get(0).value, Some(b"value".as_slice()));
    publisher.shutdown().await.unwrap();
    tokio::task::spawn_blocking(move || drop(peer))
        .await
        .unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "raw JSON reserved headers did not become authority; rewind retained identity, group/tenant/broker scopes differed; native output had only explicit application header"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable native Kafka 4 fixture"]
async fn native_schema_frames_keep_writer_id_bytes_and_offset_barrier() {
    let topic = name("schema-wire");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let peer: FutureProducer = config().create().unwrap();
    // Independent numeric-ID frame, JSON Schema body.
    let v1 = b"\x00\x00\x00\x00\x11{\"order\":7}";
    native_send(&peer, &topic, v1, OwnedHeaders::new()).await;
    // Avro binary record: long 5 encodes as 0x0a; UTF-8 string of
    // length 3 prefixes 0x06. No JSON/Avro transcoding by the adapter.
    let avro = b"\x00\x00\x00\x01\x02\x0a\x06sfo";
    native_send(&peer, &topic, avro, OwnedHeaders::new()).await;
    let group = format!("raddle-wire-{}", Uuid::new_v4());
    let mut receiver = consumer(&topic, &group).await;
    let old = next(&mut receiver).await;
    let old_schema = old.schema_frame().unwrap().unwrap();
    assert_eq!(old_schema.schema_id, 17);
    let old_json: VersionOne = serde_json::from_slice(old_schema.payload).unwrap();
    assert_eq!(old_json.order, 7);
    let evolved = VersionTwo {
        order: old_json.order,
        region: "unknown".into(),
    };
    assert_eq!(
        receiver.complete(&old).await.unwrap(),
        Settlement::Committed
    );
    let binary = next(&mut receiver).await;
    let binary_schema = binary.schema_frame().unwrap().unwrap();
    assert_eq!(binary_schema.schema_id, 258);
    assert_eq!(binary_schema.payload, b"\x0a\x06sfo");
    assert_eq!(binary.message().key(), Some(b"\0native\xff".as_slice()));
    assert_eq!(
        receiver.complete(&binary).await.unwrap(),
        Settlement::Committed
    );

    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    let invalid = b"\x01\x00\x00\x00\x11garbage";
    native_send(&peer, &topic, invalid, OwnedHeaders::new()).await;
    let body = serde_json::to_vec(&evolved).unwrap();
    let headers = [
        Header::try_new("trace", None).unwrap(),
        Header::try_new("trace", Some(Vec::new())).unwrap(),
    ];
    let publication = publisher
        .publish_schema(
            "input",
            Some(b"\0native\xff"),
            SchemaFrame {
                schema_id: 18,
                payload: &body,
            },
            &headers,
        )
        .await
        .unwrap();
    let mut from_kafka = native_read(&topic, publication.offset, 1).await;
    let from_kafka = from_kafka.pop().unwrap();
    let mut expected = vec![0, 0, 0, 0, 18];
    expected.extend_from_slice(&body);
    assert_eq!(from_kafka.payload().unwrap(), expected);
    assert_eq!(from_kafka.key(), Some(b"\0native\xff".as_slice()));
    let headers = from_kafka.headers().unwrap();
    assert_eq!(headers.count(), 2);
    assert_eq!(headers.get(0).key, "trace");
    assert_eq!(headers.get(0).value, None);
    assert_eq!(headers.get(1).value, Some(b"".as_slice()));

    let malformed = next(&mut receiver).await;
    assert!(matches!(malformed.schema_frame(), Err(Error::Rejected)));
    let following = next(&mut receiver).await;
    let frame = following.schema_frame().unwrap().unwrap();
    assert_eq!(frame.schema_id, 18);
    assert_eq!(
        serde_json::from_slice::<VersionTwo>(frame.payload).unwrap(),
        evolved
    );
    assert_eq!(
        receiver.complete(&following).await.unwrap(),
        Settlement::Deferred
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(2));
    receiver.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    tokio::task::spawn_blocking(move || drop(peer))
        .await
        .unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "foreign old JSON and known Avro data kept exact writer IDs; application upgraded JSON to schema 18, independent native observer read framed bytes and null/empty repeated headers; invalid magic fenced offset"
    );
}

#[cfg(feature = "cloudevents")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable native Kafka 4 fixture"]
async fn cloud_events_modes_preserve_native_data_and_reject_spoofed_context() {
    use raddle_kafka::{CloudEventFormat, CloudEventRecord};
    use raddle_serialization::cloudevents::{Aliases, Mapper, NativeIdentity};
    use raddle_serialization::{EndpointCodecs, Limits as CodecLimits, Registry};
    use serde_json::{Value, json};
    use std::sync::Arc;

    let topic = name("cloud-event-wire");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let peer: FutureProducer = config().create().unwrap();
    let attrs = |tenant: bool| {
        let mut headers = OwnedHeaders::new();
        for (name, bytes) in [
            ("ce_specversion", b"1.0".as_slice()),
            ("ce_id", b"outside/non-guid"),
            ("ce_source", b"/counterpart"),
            ("ce_type", b"urn:example:order-v2"),
            ("ce_subject", "雪".as_bytes()),
            ("content-type", b"application/json"),
            ("ce_traceparent", b"untrusted-trace"),
        ] {
            headers = write_header(headers, name, Some(bytes));
        }
        headers = write_header(headers, "extension-bin", None);
        if tenant {
            headers = write_header(headers, "ce_tenant", Some(b"wrong-tenant"));
        }
        headers
    };
    let valid = br#"{"order":7,"region":"north"}"#;
    native_send(&peer, &topic, valid, attrs(false)).await;
    native_send(&peer, &topic, valid, attrs(true)).await;
    let mut registry = Registry::default();
    registry.json::<VersionTwo>().unwrap();
    let codecs = EndpointCodecs::new(Arc::new(registry), CodecLimits::default()).unwrap();
    let mut aliases = Aliases::default();
    aliases
        .register::<VersionTwo>("urn:example:order-v2")
        .unwrap();
    let id = Uuid::new_v4();
    let mapper = Mapper::new(
        Arc::new(codecs),
        aliases,
        CodecLimits::default(),
        move |_| {
            Ok(NativeIdentity {
                id,
                created_at: chrono::DateTime::from_timestamp(1_750_000_000, 0).unwrap(),
            })
        },
    )
    .unwrap();
    let group = format!("raddle-ce-{}", Uuid::new_v4());
    let mut receiver = consumer(&topic, &group).await;
    let first = next(&mut receiver).await;
    let projected = first.cloud_event(&mapper).unwrap().unwrap();
    assert_eq!(projected.envelope.id(), id);
    assert!(projected.envelope.headers().is_empty());
    assert_eq!(projected.external.id, "outside/non-guid");
    assert_eq!(projected.external.subject.as_deref(), Some("雪"));
    assert_eq!(
        projected.external.extensions["traceparent"],
        "untrusted-trace"
    );
    assert_eq!(projected.envelope.decode::<VersionTwo>().unwrap().order, 7);
    assert_eq!(
        receiver.complete(&first).await.unwrap(),
        Settlement::Committed
    );
    let spoofed = next(&mut receiver).await;
    assert!(matches!(
        spoofed.cloud_event(&mapper),
        Err(raddle_serialization::Error::Reserved)
    ));

    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    let mut first_out = None;
    for format in [CloudEventFormat::Structured, CloudEventFormat::Binary] {
        let outbound = CloudEventRecord::encode(
            &mapper,
            format,
            &projected.envelope,
            &projected.external,
            vec![Header::try_new("outside", Some(vec![0, 255])).unwrap()],
        )
        .unwrap();
        let receipt = publisher
            .publish_record("input", outbound.record(Some(b"own-key")))
            .await
            .unwrap();
        first_out.get_or_insert(receipt.offset);
    }
    let output = native_read(&topic, first_out.unwrap(), 2).await;
    for message in &output {
        assert_eq!(message.key(), Some(b"own-key".as_slice()));
        assert!(message.headers().unwrap().iter().any(|header| {
            header.key == "outside" && header.value == Some(b"\0\xff".as_slice())
        }));
    }
    let payload: Value = serde_json::from_slice(output[0].payload().unwrap()).unwrap();
    assert_eq!(payload["id"], "outside/non-guid");
    assert_eq!(payload["data"], json!({"order": 7, "region": "north"}));
    assert!(output[0].headers().unwrap().iter().any(|header| {
        header.key == "content-type"
            && header.value == Some(b"application/cloudevents+json".as_slice())
    }));
    assert_eq!(
        serde_json::from_slice::<Value>(output[1].payload().unwrap()).unwrap(),
        payload["data"]
    );
    assert!(
        output[1]
            .headers()
            .unwrap()
            .iter()
            .any(|header| { header.key == "ce_subject" && header.value == Some("雪".as_bytes()) })
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(1));
    receiver.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    tokio::task::spawn_blocking(move || drop(peer))
        .await
        .unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "actual Kafka peer saw structured and ce_ binary encodings, unchanged chosen keys and raw application bytes; reserved tenant context refused with source offset unchanged"
    );
}
