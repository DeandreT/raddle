//! Mapping non-Raddle Pulsar JSON without granting authority to its properties.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use pulsar::{Pulsar, TokioExecutor, producer::Message};
use raddle::wire::{WireError, WireMessage};
use raddle_pulsar::{Connection, InitialPosition, RawJson, Topic};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Deserialize, Serialize)]
struct Order {
    count: u32,
}

impl WireMessage for Order {
    const NAME: &'static str = "test.pulsar-foreign-order";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar fixture"]
async fn broker_position_scopes_foreign_identity_through_native_retry_and_reopen() {
    let broker = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    assert!(broker.starts_with("pulsar://127.0.0.1:"));
    assert!(namespace.starts_with("public/raddle-native-fixture-"));
    let topic = Topic::try_new(&format!(
        "persistent://{namespace}/foreign-{}",
        Uuid::new_v4().simple()
    ))
    .unwrap();
    let receiver = Connection::connect(&broker).await.unwrap();
    let foreign = Pulsar::builder(&broker, TokioExecutor)
        .build()
        .await
        .unwrap();
    let mut sender = foreign
        .producer()
        .with_topic(topic.as_str())
        .build()
        .await
        .unwrap();
    let mut intake = receiver
        .receiver_shared(&topic, "orders", InitialPosition::Earliest)
        .await
        .unwrap();
    for reserved in [
        "id",
        "tenant-id",
        "correlation-id",
        "group-id",
        "reconsume-times",
    ] {
        assert!(RawJson::new("cluster-a", None, [reserved.into()]).is_err());
    }
    let mapper = RawJson::new(
        "cluster-a",
        Some("trusted-tenant"),
        ["content-type".into(), "label".into()],
    )
    .unwrap();
    let claimed = Uuid::new_v4();
    let trusted = Uuid::new_v4();
    sender
        .send_non_blocking(Message {
            payload: br#"{"count":42}"#.to_vec(),
            partition_key: Some("foreign-routing-key".into()),
            properties: [
                ("id".into(), claimed.to_string()),
                ("tenant-id".into(), "claimed-tenant".into()),
                ("wolverine-id".into(), claimed.to_string()),
                ("correlation-id".into(), claimed.to_string()),
                ("reconsume-times".into(), "100".into()),
                ("content-type".into(), "application/json".into()),
                ("label".into(), "orders-native".into()),
            ]
            .into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .await
        .unwrap();
    let first = intake.receive(WAIT).await.unwrap().unwrap();
    let position = first.message_id();
    let original = mapper.decode::<Order>(&first, None).unwrap();
    assert_ne!(original.id(), claimed);
    assert_eq!(original.id().get_version_num(), 5);
    assert_eq!(original.correlation_id(), None);
    assert_eq!(original.headers().len(), 2);
    assert_eq!(original.headers()["content-type"], "application/json");
    assert_eq!(original.headers()["label"], "orders-native");
    assert_eq!(original.decode::<Order>().unwrap().count, 42);
    assert_eq!(
        mapper.decode::<Order>(&first, Some(trusted)).unwrap().id(),
        trusted
    );
    for (cluster, tenant) in [
        ("cluster-b", "trusted-tenant"),
        ("cluster-a", "other-trusted-tenant"),
    ] {
        let other = RawJson::new(cluster, Some(tenant), []).unwrap();
        assert_ne!(
            other.decode::<Order>(&first, None).unwrap().id(),
            original.id()
        );
    }
    first.retry().await.unwrap();
    {
        let retried = intake.receive(WAIT).await.unwrap().unwrap();
        assert_eq!(retried.message_id(), position);
        assert_eq!(
            mapper
                .decode::<Order>(&retried, None)
                .unwrap()
                .to_vec()
                .unwrap(),
            original.to_vec().unwrap()
        );
    }
    intake.close().await.unwrap();
    let mut reopened = receiver
        .receiver_shared(&topic, "orders", InitialPosition::Latest)
        .await
        .unwrap();
    let retained = reopened.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(retained.message_id(), position);
    assert_eq!(
        mapper.decode::<Order>(&retained, None).unwrap().id(),
        original.id()
    );
    retained.complete().await.unwrap();
    let mut independent = receiver
        .receiver(&topic, "independent-orders", InitialPosition::Earliest)
        .await
        .unwrap();
    let other = independent.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(other.message_id(), position);
    assert_ne!(
        mapper.decode::<Order>(&other, None).unwrap().id(),
        original.id()
    );
    other.complete().await.unwrap();
    independent.close().await.unwrap();

    for message in [
        Message {
            payload: b"{broken".to_vec(),
            ..Default::default()
        },
        Message {
            payload: br#"{"count":43}"#.to_vec(),
            properties: [("label".into(), "x".repeat(4097))].into(),
            ..Default::default()
        },
    ] {
        let valid_native_bounds = message.properties.is_empty();
        sender
            .send_non_blocking(message)
            .await
            .unwrap()
            .await
            .unwrap();
        let poison = reopened.receive(WAIT).await.unwrap().unwrap();
        let decoded = mapper.decode::<Order>(&poison, None);
        if valid_native_bounds {
            assert!(matches!(decoded, Err(WireError::Json(_))));
        } else {
            assert!(matches!(
                decoded,
                Err(WireError::Invalid("Pulsar native limits"))
            ));
        }
        poison.complete().await.unwrap();
    }
    reopened.close().await.unwrap();
    sender.close().await.unwrap();
    println!(
        "foreign JSON never promoted claimed identity or tenant; exact native retry and same-subscription reopen kept its canonical ID, the independent subscription and configured scopes changed it, and malformed/over-limit messages were rejected before settlement"
    );
}
