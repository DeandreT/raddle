use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_sns::primitives::Blob as SnsBlob;
use aws_sdk_sns::types::MessageAttributeValue as SnsAttribute;
use aws_sdk_sqs::primitives::Blob as SqsBlob;
use aws_sdk_sqs::types::{Message as SqsMessage, MessageAttributeValue as SqsAttribute};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::Transport;
use raddle::wire::{Envelope, EnvelopeLimits};
use raddle_messaging::{
    BusBuilder, JsonIngress, LocalQueue, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_sns::{SubscriptionOptions, TopicDefinition};
use raddle_sqs::{Error, Queue, RawJson, ReceiveSettings, Timing};
use serde_json::{Value, json};
use tokio::time::timeout;
use uuid::Uuid;

use super::{Event, Fixture, RawWithAttributes, read};

#[cfg(feature = "wolverine-interop")]
#[path = "wolverine_one_way.rs"]
mod wolverine_one_way;

async fn native_receive(fixture: &Fixture, queue: &Queue) -> SqsMessage {
    timeout(Duration::from_secs(12), async {
        loop {
            let response = fixture
                .sqs
                .receive_message()
                .queue_url(queue.url())
                .wait_time_seconds(1)
                .max_number_of_messages(1)
                .message_attribute_names("All")
                .send()
                .await
                .unwrap();
            if let Some(message) = response.messages.unwrap_or_default().pop() {
                break message;
            }
        }
    })
    .await
    .unwrap()
}

async fn native_delete(fixture: &Fixture, queue: &Queue, message: &SqsMessage) {
    fixture
        .sqs
        .delete_message()
        .queue_url(queue.url())
        .receipt_handle(message.receipt_handle().unwrap())
        .send()
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated Floci fixture; see docs/aws-messaging.md"]
async fn independent_aws_peers_verify_raw_wire_and_reverse_mapping() {
    let fixture = Fixture::new();
    let direct = fixture.queue("direct-wire").await;
    let wrapped = fixture.queue("wrapped-wire").await;
    let topic = fixture
        .topics
        .declare(TopicDefinition::new(fixture.name("wire-topic")).unwrap())
        .await
        .unwrap();
    fixture
        .topics
        .subscribe_sqs(
            &topic,
            &fixture.queues,
            &wrapped,
            SubscriptionOptions {
                grant_queue_send: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mapper = Arc::new(RawWithAttributes {
        json: RawJson::for_type::<Event>().unwrap(),
    });
    let publisher = raddle_sqs::Publisher::new(
        fixture.sqs.clone(),
        BTreeMap::from([(
            "direct".into(),
            raddle_sqs::Route::new(direct.clone()).mapper(mapper.clone()),
        )]),
        Timing::default(),
    )
    .unwrap();
    let original = Envelope::encode(&Event("from-raddle".into()))
        .unwrap()
        .with_header("tenant-id".into(), "sender-claim".into())
        .unwrap();
    publisher.publish("direct", &original).await.unwrap();
    let native = native_receive(&fixture, &direct).await;
    assert_eq!(native.body(), Some("\"from-raddle\""));
    let properties = native.message_attributes().unwrap();
    assert_eq!(properties["kind"].string_value(), Some("test"));
    assert_eq!(properties["data"].data_type(), "Binary");
    assert_eq!(
        properties["data"].binary_value().unwrap().as_ref(),
        &[0, 1, 255]
    );
    assert_eq!(
        properties["raddle-fragment-id"].string_value(),
        Some("ordinary-user-attribute")
    );
    assert!(!properties.contains_key("tenant-id") && !properties.contains_key("id"));
    native_delete(&fixture, &direct, &native).await;

    let forged = Uuid::new_v4();
    fixture
        .sqs
        .send_message()
        .queue_url(direct.url())
        .message_body("\"from-native-sqs\"")
        .message_attributes(
            "kind",
            SqsAttribute::builder()
                .data_type("String")
                .string_value("test")
                .build()
                .unwrap(),
        )
        .message_attributes(
            "data",
            SqsAttribute::builder()
                .data_type("Binary")
                .binary_value(SqsBlob::new([0, 1, 255]))
                .build()
                .unwrap(),
        )
        .message_attributes(
            "id",
            SqsAttribute::builder()
                .data_type("String")
                .string_value(forged.to_string())
                .build()
                .unwrap(),
        )
        .message_attributes(
            "tenant-id",
            SqsAttribute::builder()
                .data_type("String")
                .string_value("forged")
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    let emit = |body: &'static str| {
        fixture
            .sns
            .publish()
            .topic_arn(topic.arn())
            .message(body)
            .message_attributes(
                "kind",
                SnsAttribute::builder()
                    .data_type("String")
                    .string_value("test")
                    .build()
                    .unwrap(),
            )
            .message_attributes(
                "data",
                SnsAttribute::builder()
                    .data_type("Binary")
                    .binary_value(SnsBlob::new([0, 1, 255]))
                    .build()
                    .unwrap(),
            )
            .message_attributes(
                "id",
                SnsAttribute::builder()
                    .data_type("String")
                    .string_value(forged.to_string())
                    .build()
                    .unwrap(),
            )
            .message_attributes(
                "tenant-id",
                SnsAttribute::builder()
                    .data_type("String")
                    .string_value("forged")
                    .build()
                    .unwrap(),
            )
    };
    emit("\"from-native-sns\"").send().await.unwrap();

    let options = ReceiveSettings {
        wait_seconds: 0,
        ..Default::default()
    };
    let mut direct_receiver = fixture
        .receive(&direct, options.clone())
        .mapper(mapper.clone());
    let mut wrapped_receiver = fixture
        .receive(
            &wrapped,
            ReceiveSettings {
                wrapped_sns_topic: Some(topic.arn().into()),
                ..options
            },
        )
        .mapper(mapper);
    let mut direct_delivery = read(&mut direct_receiver, 1).await.remove(0);
    let original_direct_id = direct_delivery.envelope().unwrap().id();
    direct_receiver
        .retry_after(&mut direct_delivery, 0)
        .await
        .unwrap();
    let mut direct_delivery = read(&mut direct_receiver, 1).await.remove(0);
    assert_eq!(direct_delivery.envelope().unwrap().id(), original_direct_id);
    let mut sns_delivery = read(&mut wrapped_receiver, 1).await.remove(0);
    let sns_id = sns_delivery.envelope().unwrap().id();
    assert_ne!(sns_id, original_direct_id);

    let accepted = Arc::new(Mutex::new(Vec::new()));
    let (queue, _inline) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 2,
        parallelism: 1,
    })
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("ordinary", queue).unwrap();
    builder
        .handle::<Event, _, _>("ordinary", {
            let accepted = accepted.clone();
            move |event, context| {
                let accepted = accepted.clone();
                async move {
                    accepted
                        .lock()
                        .unwrap()
                        .push((context.origin().tenant().to_owned(), event.0));
                    Ok(())
                }
            }
        })
        .unwrap();
    builder.route::<Event>("ordinary").unwrap();
    let bus = builder.build();
    for (delivery, expected) in [
        (&direct_delivery, "from-native-sqs"),
        (&sns_delivery, "from-native-sns"),
    ] {
        let envelope = delivery.envelope().unwrap();
        assert_ne!(envelope.id(), forged);
        assert!(envelope.headers().is_empty());
        assert_eq!(envelope.decode::<Event>().unwrap().0, expected);
        bus.receive(
            &JsonIngress::new(EnvelopeLimits::default()),
            &envelope.to_vec().unwrap(),
            TrustedOrigin::authenticated("configured-tenant", "aws-native-fixture", None).unwrap(),
            Utc::now(),
            true,
        )
        .await
        .unwrap();
    }
    assert_eq!(
        *accepted.lock().unwrap(),
        [
            ("configured-tenant".into(), "from-native-sqs".into()),
            ("configured-tenant".into(), "from-native-sns".into()),
        ]
    );
    direct_receiver
        .complete(&mut direct_delivery)
        .await
        .unwrap();
    wrapped_receiver.complete(&mut sns_delivery).await.unwrap();

    emit("{invalid-json").send().await.unwrap();
    let mut malformed = read(&mut wrapped_receiver, 1).await.remove(0);
    assert!(matches!(malformed.envelope(), Err(Error::Mapping)));
    assert!(!malformed.completed());
    let raw = malformed.message().unwrap().body.clone();
    wrapped_receiver
        .retry_after(&mut malformed, 0)
        .await
        .unwrap();
    let original = native_receive(&fixture, &wrapped).await;
    assert_eq!(original.body(), Some(raw.as_str()));
    assert_eq!(
        serde_json::from_str::<Value>(&raw).unwrap()["Message"],
        json!("{invalid-json")
    );
    native_delete(&fixture, &wrapped, &original).await;
    println!(
        "sqs_outbound_native_body_and_attributes=true sdk_sqs_and_sns_reverse=true trusted_tenant_effects=2 malformed_retained=true"
    );
}
