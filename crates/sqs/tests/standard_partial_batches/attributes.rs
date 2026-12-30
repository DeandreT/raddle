use std::sync::Arc;

use raddle_sqs::{ListenMode, RawJson};

use super::*;

fn ordinary(script: &Script) -> Receiver {
    Receiver::new(
        script.client.clone(),
        script.queue.clone(),
        ReceiveSettings {
            wait_seconds: 0,
            ..Default::default()
        },
    )
    .unwrap()
}

fn request(script: &Script, names: Option<Value>) {
    let body = script.request("ReceiveMessage");
    assert_eq!(body.get("MessageAttributeNames"), names.as_ref());
    assert_eq!(body["MessageSystemAttributeNames"], json!(["All"]));
}

#[tokio::test]
async fn default_exact_and_empty_selectors_are_distinct_on_the_wire() {
    let script = Script::new(vec![json!({}); 4]);
    let mut receiver = ordinary(&script);
    for (selection, expected) in [
        (None, Some(json!(["All"]))),
        (
            Some(&["Trace.Id", "trace.id", "Trace.Id", "a_b-2"][..]),
            Some(json!(["Trace.Id", "trace.id", "a_b-2"])),
        ),
        (Some(&[][..]), None),
        (Some(&["All"][..]), Some(json!(["All"]))),
    ] {
        if let Some(names) = selection {
            receiver = receiver.with_message_attribute_names(names).unwrap();
        }
        assert!(receiver.receive().await.unwrap().is_empty());
        request(&script, expected);
    }
    script.no_calls();
}

#[tokio::test]
async fn invalid_names_and_nonordinary_modes_make_no_request() {
    let script = Script::new(vec![]);
    for name in [
        "",
        ".a",
        "a.",
        "a..b",
        "a b",
        "a.*",
        ".*",
        "AWS.private",
        "aMaZoN.private",
        "é",
        "All",
        &"x".repeat(257),
    ] {
        assert!(matches!(
            ordinary(&script).with_message_attribute_names(&["valid", name]),
            Err(Error::Configuration)
        ));
    }
    let fifo = Queue::from_url(format!("{}.fifo", script.queue.url())).unwrap();
    for (queue, settings) in [
        (
            fifo,
            ReceiveSettings {
                batch_size: 1,
                max_in_flight: 1,
                ..Default::default()
            },
        ),
        (
            script.queue.clone(),
            ReceiveSettings {
                mode: ListenMode::NativeAck,
                ..Default::default()
            },
        ),
        (
            script.queue.clone(),
            ReceiveSettings {
                wrapped_sns_topic: Some("arn:aws:sns:us-east-1:000000000000:wrapped".into()),
                ..Default::default()
            },
        ),
    ] {
        let receiver = Receiver::new(script.client.clone(), queue, settings).unwrap();
        assert!(matches!(
            receiver.with_message_attribute_names(&[]),
            Err(Error::Configuration)
        ));
    }
    script.no_calls();
}

#[tokio::test]
async fn reassembly_requests_every_marker_once_and_retains_selected_metadata() {
    let event = Envelope::encode(&Event("projected".into())).unwrap();
    let mut parts = fragments(&event);
    for part in parts["Messages"].as_array_mut().unwrap() {
        part["MessageAttributes"]["Trace"] = json!({"DataType":"String","StringValue":"abc"});
        part["Attributes"] = json!({"ApproximateReceiveCount":"4","MessageGroupId":"group"});
    }
    let script = Script::new(vec![parts, json!({})]);
    let mut receiver = script
        .receiver()
        .with_message_attribute_names(&["Trace", "raddle-fragment-id"])
        .unwrap();
    let deliveries = receiver.receive().await.unwrap();
    let keys = [
        "raddle-fragment-id",
        "raddle-fragment-index",
        "raddle-fragment-count",
        "raddle-fragment-sha256",
    ];
    let mut names = vec!["Trace"];
    names.extend(keys);
    request(&script, Some(json!(names)));
    assert_eq!(deliveries.len(), 1);
    let delivery = &deliveries[0];
    assert_eq!(delivery.envelope().unwrap().id(), event.id());
    assert_eq!(delivery.message_id(), Some("m0"));
    assert_eq!(delivery.receive_count(), Some(4));
    assert_eq!(delivery.group(), Some("group"));
    let attrs = &delivery.message().unwrap().attributes;
    assert_eq!(attrs.len(), 1);
    assert_eq!(attrs["Trace"].text(), Some("abc"));
    receiver = receiver.with_message_attribute_names(&[]).unwrap();
    assert!(receiver.receive().await.unwrap().is_empty());
    request(&script, Some(json!(keys)));
    script.no_calls();
}

#[tokio::test]
async fn projection_retains_sent_time_and_cannot_forward_even_after_reset() {
    let record = json!({"Messages":[{
        "MessageId":"first", "ReceiptHandle":"handle", "Body":"\"event\"",
        "Attributes":{"SentTimestamp":"1700000000123","ApproximateReceiveCount":"3"}
    }]});
    let script = Script::new(vec![record.clone(), record]);
    let destination = Queue::from_url(format!("{}/quarantine", script.queue.url())).unwrap();
    let mapper = Arc::new(RawJson::for_type::<Event>().unwrap());
    for mut receiver in [
        ordinary(&script)
            .mapper(mapper.clone())
            .with_message_attribute_names(&[])
            .unwrap(),
        ordinary(&script)
            .with_message_attribute_names(&[])
            .unwrap()
            .mapper(mapper.clone()),
    ] {
        let mut delivery = receiver.receive().await.unwrap().pop().unwrap();
        request(&script, None);
        let created = delivery.envelope().unwrap().created_at();
        assert_eq!(created.timestamp_millis(), 1_700_000_000_123);
        assert_eq!(delivery.receive_count(), Some(3));
        for reset in [false, true] {
            if reset {
                receiver = receiver.with_message_attribute_names(&["All"]).unwrap();
            }
            assert_eq!(
                receiver
                    .forward_to_quarantine(&mut delivery, &destination)
                    .await,
                Err(Error::Configuration)
            );
            assert!(delivery.forwarded_to().is_none());
            assert!(!delivery.completed());
            script.no_calls();
        }
    }
}

#[tokio::test]
async fn quarantine_uses_the_original_poll_selection_in_both_directions() {
    let record = json!({"Messages":[{
        "MessageId":"first", "ReceiptHandle":"handle", "Body":"body",
        "MessageAttributes":{"Trace":{"DataType":"String","StringValue":"abc"}}
    }]});
    let mut second = record.clone();
    second["Messages"][0]["MessageId"] = json!("second");
    second["Messages"][0]["ReceiptHandle"] = json!("other");
    let script = Script::new(vec![record, second, json!({"MessageId":"copy"}), json!({})]);
    let destination = Queue::from_url(format!("{}/quarantine", script.queue.url())).unwrap();
    let mut receiver = ordinary(&script);
    let mut full = receiver.receive().await.unwrap().pop().unwrap();
    request(&script, Some(json!(["All"])));
    receiver = receiver.with_message_attribute_names(&["Trace"]).unwrap();
    let mut projected = receiver.receive().await.unwrap().pop().unwrap();
    request(&script, Some(json!(["Trace"])));
    assert_eq!(
        receiver
            .forward_to_quarantine(&mut projected, &destination)
            .await,
        Err(Error::Configuration)
    );
    script.no_calls();
    receiver
        .forward_to_quarantine(&mut full, &destination)
        .await
        .unwrap();
    let (target, copy) = script.calls.try_recv().unwrap();
    assert_eq!(target, "AmazonSQS.SendMessage");
    assert_eq!(copy["QueueUrl"], destination.url());
    assert_eq!(copy["MessageBody"], "body");
    assert_eq!(copy["MessageAttributes"]["Trace"]["StringValue"], "abc");
    assert_eq!(script.request("DeleteMessage")["ReceiptHandle"], "handle");
    assert!(full.completed());
    assert!(!projected.completed());
    script.no_calls();
}
