//! Native Pulsar payload interoperability and version-specific schema lookups.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::StreamExt;
use pulsar::{
    Pulsar, TokioExecutor,
    consumer::ConsumerOptions,
    producer::{Message, ProducerOptions},
};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireError, WireMessage};
use raddle_pulsar::{Connection, InitialPosition, NativeSchema, NativeSchemaType, Topic};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[derive(Deserialize, Serialize)]
struct Order {
    value: i64,
}

impl WireMessage for Order {
    const NAME: &'static str = "test.pulsar-native-order";
    const VERSION: u32 = 1;
}

fn schema(format: NativeSchemaType, evolved: bool) -> NativeSchema {
    let mut fields = vec![json!({"name":"value", "type":"long"})];
    if evolved {
        fields.push(json!({"name":"comment", "type":["null","string"], "default":null}));
    }
    NativeSchema {
        name: "Order".into(),
        schema_data: serde_json::to_vec(&json!({
            "type":"record", "name":"Order", "namespace":"raddle.fixture", "fields":fields
        }))
        .unwrap(),
        r#type: format as i32,
        ..Default::default()
    }
}

#[tokio::test]
#[ignore = "requires disposable loopback Pulsar and an explicit fixture namespace"]
async fn json_and_avro_use_broker_validated_schemas_and_exact_writer_versions() {
    let broker = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    assert!(namespace.starts_with("public/raddle-native-fixture-"));
    let admin = url::Url::parse(&std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap()).unwrap();
    assert_eq!(admin.scheme(), "http");
    assert_eq!(admin.host_str(), Some("127.0.0.1"));
    let policy = admin
        .join(&format!("/admin/v2/namespaces/{namespace}/deduplication"))
        .unwrap();
    let management = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    management
        .post(policy.clone())
        .json(&true)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert!(
        management
            .get(policy)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<bool>()
            .await
            .unwrap()
    );
    let suffix = Uuid::new_v4().simple();
    let json = Topic::try_new(&format!("persistent://{namespace}/schema-json-{suffix}")).unwrap();
    let avro = Topic::try_new(&format!("persistent://{namespace}/schema-avro-{suffix}")).unwrap();
    let raddle = Connection::connect(&broker).await.unwrap();
    let foreign = Pulsar::builder(&broker, TokioExecutor)
        .build()
        .await
        .unwrap();
    let mut reader = raddle
        .receiver(&json, "intake", InitialPosition::Earliest)
        .await
        .unwrap();
    let mut observer = foreign
        .consumer()
        .with_topic(json.as_str())
        .with_subscription("foreign")
        .with_options(
            ConsumerOptions::default()
                .durable(true)
                .with_initial_position(pulsar::consumer::InitialPosition::Earliest),
        )
        .build::<Vec<u8>>()
        .await
        .unwrap();
    let v1 = schema(NativeSchemaType::Json, false);
    let v2 = schema(NativeSchemaType::Json, true);
    let props = BTreeMap::from([("content-type".into(), "application/json".into())]);
    let canonical = Envelope::encode(&Order { value: 41 }).unwrap();
    let mut names = Vec::new();
    for body in [b"{\"value\":41}".as_slice(), b"{\"value\":42}"] {
        let publisher = raddle
            .publisher_with_schema("work", &json, "stable-orders", v1.clone())
            .await
            .unwrap();
        assert_eq!(
            publisher.publish("work", &canonical).await,
            Err(TransportError::Rejected)
        );
        assert_eq!(
            publisher
                .publish_native("other", body, Some("orders"), &props)
                .await,
            Err(TransportError::Rejected)
        );
        publisher
            .publish_native("work", body, Some("orders"), &props)
            .await
            .unwrap();
        publisher.close().await.unwrap();
        let message = tokio::time::timeout(WAIT, observer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(message.payload.data, body);
        assert!(
            message
                .metadata()
                .producer_name
                .starts_with("stable-orders.")
        );
        names.push(message.metadata().producer_name.clone());
        assert_eq!(message.metadata().partition_key.as_deref(), Some("orders"));
        assert!(
            message
                .metadata()
                .properties
                .iter()
                .any(|p| p.key == "content-type" && p.value == "application/json")
        );
        observer.ack(&message).await.unwrap();
    }
    assert_ne!(names[0], names[1]);
    observer.close().await.unwrap();

    let mut evolved = foreign
        .producer()
        .with_topic(json.as_str())
        .with_name("foreign-evolved")
        .with_options(ProducerOptions {
            schema: Some(v2.clone()),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let third = evolved
        .send_non_blocking(Message {
            payload: br#"{"value":43,"comment":"added"}"#.to_vec(),
            properties: [("tenant-id".into(), "untrusted".into())].into(),
            ..Default::default()
        })
        .await
        .unwrap();
    third.await.unwrap();
    evolved.close().await.unwrap();

    let mut versions = Vec::new();
    for (value, expected) in [(41, &v1), (42, &v1), (43, &v2)] {
        let mut message = reader.receive(WAIT).await.unwrap().unwrap();
        let version = message.native().unwrap().schema_version.unwrap().to_vec();
        versions.push(version);
        let writer = message.native_schema().await.unwrap().unwrap();
        assert_eq!(writer.r#type, expected.r#type);
        assert_eq!(
            serde_json::from_slice::<Value>(&writer.schema_data).unwrap(),
            serde_json::from_slice::<Value>(&expected.schema_data).unwrap()
        );
        assert!(
            message
                .decode_with(|_| Err(WireError::Unsupported))
                .is_err()
        );
        let decoded = message
            .decode_with(|native| {
                Envelope::encode(&serde_json::from_slice::<Order>(native.payload)?)
            })
            .unwrap();
        assert_eq!(decoded.decode::<Order>().unwrap().value, value);
        assert!(!decoded.headers().contains_key("tenant-id"));
        message.complete().await.unwrap();
    }
    assert_eq!(versions[0], versions[1]);
    assert_ne!(versions[0], versions[2]);
    reader.close().await.unwrap();

    let mut reader = raddle
        .receiver(&avro, "intake", InitialPosition::Earliest)
        .await
        .unwrap();
    let publisher = raddle
        .publisher_with_schema(
            "work",
            &avro,
            "stable-avro",
            schema(NativeSchemaType::Avro, false),
        )
        .await
        .unwrap();
    // Avro binary long 42: zig-zag encoded to unsigned 84, one byte.
    publisher
        .publish_native("work", &[84], None, &BTreeMap::new())
        .await
        .unwrap();
    let mut message = reader.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(
        message.native_schema().await.unwrap().unwrap().r#type,
        NativeSchemaType::Avro as i32
    );
    let decoded = message
        .decode_with(|native| {
            let [encoded] = native.payload else {
                return Err(WireError::Unsupported);
            };
            Envelope::encode(&Order {
                value: i64::from(encoded >> 1) ^ -i64::from(encoded & 1),
            })
        })
        .unwrap();
    assert_eq!(decoded.decode::<Order>().unwrap().value, 42);
    message.complete().await.unwrap();
    reader.close().await.unwrap();
    publisher.close().await.unwrap();
    println!(
        "broker registered JSON/Avro; old JSON deliveries resolved the old writer after evolution; dedup-enabled reopen delivered new work under a distinct physical producer name"
    );
}
