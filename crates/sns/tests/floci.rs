//! Real AWS SDK exchanges against an explicitly selected loopback-only Floci instance.
#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use aws_sdk_sqs::types::QueueAttributeName;
use chrono::Utc;
use raddle::transport::Transport;
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use raddle_sns::{Subscription, SubscriptionOptions, TopicDefinition};
use raddle_sqlite::{Delivery as InboxDelivery, DeliveryKind, Store};
use raddle_sqs::{
    Attribute, Delivery, DeliveryOptions, Disposition, EnvelopeMapper, Error, Inbound, ListenMode,
    ListenerStatus, Message, Queue, QueueDefinition, QueueName, RawJson, ReceiveSettings, Receiver,
    Redrive, Schedule, Timing,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Event(String);

impl WireMessage for Event {
    const NAME: &'static str = "test.aws";
    const VERSION: u32 = 1;
}

struct Fixture {
    id: String,
    sqs: aws_sdk_sqs::Client,
    sns: aws_sdk_sns::Client,
    queues: raddle_sqs::Topology,
    topics: raddle_sns::Topology,
}

impl Fixture {
    fn new() -> Self {
        let endpoint = std::env::var("RADDLE_FLOCI_ENDPOINT").unwrap();
        Self::at(&endpoint, format!("raddle-{}", Uuid::new_v4().simple()))
    }

    fn at(endpoint: &str, id: String) -> Self {
        let url = url::Url::parse(endpoint).unwrap();
        assert_eq!(url.scheme(), "http");
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert!(url.port().is_some() && url.path() == "/");
        assert!(
            url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
        );
        let sqs = aws_sdk_sqs::Client::from_conf(
            aws_sdk_sqs::Config::builder()
                .behavior_version_latest()
                .region(aws_sdk_sqs::config::Region::new("us-east-1"))
                .credentials_provider(aws_sdk_sqs::config::Credentials::new(
                    "000000000000",
                    "fixture",
                    None,
                    None,
                    "raddle-floci",
                ))
                .endpoint_url(endpoint)
                .build(),
        );
        let sns = aws_sdk_sns::Client::from_conf(
            aws_sdk_sns::Config::builder()
                .behavior_version_latest()
                .region(aws_sdk_sns::config::Region::new("us-east-1"))
                .credentials_provider(aws_sdk_sns::config::Credentials::new(
                    "000000000000",
                    "fixture",
                    None,
                    None,
                    "raddle-floci",
                ))
                .endpoint_url(endpoint)
                .build(),
        );
        Self {
            id,
            queues: raddle_sqs::Topology::new(sqs.clone(), Timing::default()),
            topics: raddle_sns::Topology::new(sns.clone(), Timing::default()),
            sqs,
            sns,
        }
    }

    fn name(&self, suffix: &str) -> String {
        format!("{}-{suffix}", self.id)
    }

    async fn queue(&self, suffix: &str) -> Queue {
        self.queues
            .declare(QueueDefinition::new(
                QueueName::new(self.name(suffix)).unwrap(),
            ))
            .await
            .unwrap()
    }

    fn receive(&self, queue: &Queue, options: ReceiveSettings) -> Receiver {
        Receiver::new(self.sqs.clone(), queue.clone(), options).unwrap()
    }
}

async fn redrive_route(fixture: &Fixture) -> (Queue, Queue, raddle_sns::Publisher, String) {
    let dead = fixture.queue("dead").await;
    let attributes = fixture
        .queues
        .attributes(&dead, vec![QueueAttributeName::QueueArn])
        .await
        .unwrap();
    let mut source = QueueDefinition::new(QueueName::new(fixture.name("source")).unwrap());
    source.redrive = Some(Redrive {
        target_arn: attributes[&QueueAttributeName::QueueArn].clone(),
        max_receives: 2,
    });
    let source = fixture.queues.declare(source).await.unwrap();
    let topic = fixture
        .topics
        .declare(TopicDefinition::new(fixture.name("topic")).unwrap())
        .await
        .unwrap();
    let subscription = fixture
        .topics
        .subscribe_sqs(
            &topic,
            &fixture.queues,
            &source,
            SubscriptionOptions {
                grant_queue_send: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(matches!(subscription, Subscription::Confirmed(_)));
    let arn = topic.arn().to_owned();
    let publisher = raddle_sns::Publisher::new(
        fixture.sns.clone(),
        BTreeMap::from([("events".into(), raddle_sns::Route::new(topic))]),
        Timing::default(),
    )
    .unwrap();
    (source, dead, publisher, arn)
}

#[tokio::test]
#[ignore = "requires two separate isolated Floci processes on distinct loopback ports"]
async fn same_names_on_independent_endpoints_keep_fanout_and_redrive_local() {
    let endpoint_a = std::env::var("RADDLE_FLOCI_ENDPOINT").unwrap();
    let endpoint_b = std::env::var("RADDLE_FLOCI_SECOND_ENDPOINT").unwrap();
    assert_ne!(endpoint_a, endpoint_b);
    let id = format!("raddle-{}", Uuid::new_v4().simple());
    let left = Fixture::at(&endpoint_a, id.clone());
    let right = Fixture::at(&endpoint_b, id);
    let (source_a, dead_a, sender_a, arn_a) = redrive_route(&left).await;
    let (source_b, dead_b, sender_b, arn_b) = redrive_route(&right).await;
    assert_eq!(arn_a, arn_b);
    assert_eq!(source_a.name(), source_b.name());
    assert_eq!(dead_a.name(), dead_b.name());

    let polling = ReceiveSettings {
        wait_seconds: 0,
        wrapped_sns_topic: Some(arn_a),
        ..Default::default()
    };
    let mut receiver_a = left.receive(&source_a, polling.clone());
    let mut receiver_b = right.receive(&source_b, polling.clone());
    let mut archive_a = left.receive(&dead_a, polling.clone());
    let mut archive_b = right.receive(&dead_b, polling);
    let failed = Envelope::encode(&Event("left-original".into())).unwrap();
    let healthy = Envelope::encode(&Event("right-original".into())).unwrap();
    sender_a.publish("events", &failed).await.unwrap();
    assert!(receiver_b.receive().await.unwrap().is_empty());
    sender_b.publish("events", &healthy).await.unwrap();

    let mut first = read(&mut receiver_a, 1).await.remove(0);
    assert_eq!(first.envelope().unwrap().id(), failed.id());
    let mut neighbor = read(&mut receiver_b, 1).await.remove(0);
    assert_eq!(neighbor.envelope().unwrap().id(), healthy.id());
    receiver_b.complete(&mut neighbor).await.unwrap();
    receiver_a.retry_after(&mut first, 0).await.unwrap();

    let mut retry = read(&mut receiver_a, 1).await.remove(0);
    assert_eq!(retry.envelope().unwrap().id(), failed.id());
    assert_eq!(retry.receive_count(), Some(2));
    receiver_a.retry_after(&mut retry, 0).await.unwrap();
    assert!(receiver_a.receive().await.unwrap().is_empty());
    let mut dead = read(&mut archive_a, 1).await.remove(0);
    assert_eq!(dead.envelope().unwrap().id(), failed.id());
    archive_a.complete(&mut dead).await.unwrap();
    assert!(archive_b.receive().await.unwrap().is_empty());
    assert!(receiver_b.receive().await.unwrap().is_empty());
    println!(
        "identical SNS ARN and SQS names stayed endpoint-local; left original redrove while the right settled normally"
    );
}

async fn read(receiver: &mut Receiver, count: usize) -> Vec<Delivery> {
    tokio::time::timeout(Duration::from_secs(12), async {
        let mut deliveries = Vec::new();
        while deliveries.len() < count {
            deliveries.extend(receiver.receive().await.unwrap());
            if deliveries.len() < count {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        deliveries
    })
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated Floci fixture; see docs/aws-messaging.md"]
async fn sns_to_sqs_listener_stops_restarts_and_reports_broker_redelivery() {
    let fixture = Fixture::new();
    let queue = fixture.queue("controlled").await;
    let topic = fixture
        .topics
        .declare(TopicDefinition::new(fixture.name("controlled-topic")).unwrap())
        .await
        .unwrap();
    let subscription = fixture
        .topics
        .subscribe_sqs(
            &topic,
            &fixture.queues,
            &queue,
            SubscriptionOptions {
                raw_message_delivery: true,
                grant_queue_send: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let sender = raddle_sns::Publisher::new(
        fixture.sns.clone(),
        BTreeMap::from([("events".into(), raddle_sns::Route::new(topic.clone()))]),
        Timing::default(),
    )
    .unwrap();
    let mut receiver = fixture.receive(
        &queue,
        ReceiveSettings {
            mode: ListenMode::NativeAck,
            wait_seconds: 5,
            visibility_seconds: 15,
            ..Default::default()
        },
    );
    let control = receiver.listener_control();
    assert_eq!(control.status(), ListenerStatus::Accepting);
    assert_eq!(
        fixture.queues.health(&queue).await.unwrap().visible,
        Some(0)
    );

    {
        // A cancelled client poll can still reserve messages at the broker.
        // Exercise that cancellation on an empty queue separate from this test's deliveries.
        let idle_queue = fixture.queue("idle-poll").await;
        let mut idle = fixture.receive(&idle_queue, ReceiveSettings::default());
        let idle_control = idle.listener_control();
        let pending = idle.receive();
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("empty long poll completed before pause"),
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        idle_control.pause();
        assert_eq!(idle_control.status(), ListenerStatus::TooBusy);
        assert!(
            tokio::time::timeout(Duration::from_secs(2), &mut pending)
                .await
                .unwrap()
                .unwrap()
                .is_empty()
        );
        fixture.queues.delete(&idle_queue).await.unwrap();
    }

    control.pause();
    let first = Envelope::encode(&Event("while paused".into())).unwrap();
    sender.publish("events", &first).await.unwrap();
    assert!(receiver.receive().await.unwrap().is_empty());
    assert_eq!(
        fixture.queues.health(&queue).await.unwrap().visible,
        Some(1)
    );
    control.start();
    assert!(control.wait_until_accepting().await);
    let mut first_delivery = read(&mut receiver, 1).await.pop().unwrap();
    assert_eq!(first_delivery.envelope().unwrap().id(), first.id());
    assert_eq!(first_delivery.receive_count(), Some(1));
    assert_eq!(
        fixture.queues.health(&queue).await.unwrap().in_flight,
        Some(1)
    );

    control.stop();
    assert_eq!(control.status(), ListenerStatus::Stopped);
    let second = Envelope::encode(&Event("while stopped".into())).unwrap();
    sender.publish("events", &second).await.unwrap();
    // Stopping does not settle the original or forbid its explicit disposition.
    assert!(!first_delivery.completed());
    receiver
        .process(&mut first_delivery, async |_| Disposition::RetryAfter(0))
        .await
        .unwrap();
    assert!(receiver.receive().await.unwrap().is_empty());

    control.start();
    let mut deliveries = read(&mut receiver, 2).await;
    for delivery in &mut deliveries {
        let id = delivery.envelope().unwrap().id();
        if id == first.id() {
            assert_eq!(delivery.receive_count(), Some(2));
            assert_eq!(delivery.message_id(), first_delivery.message_id());
        } else {
            assert_eq!(id, second.id());
            assert_eq!(delivery.receive_count(), Some(1));
        }
        receiver
            .process(delivery, async |_| Disposition::Complete)
            .await
            .unwrap();
        assert!(delivery.completed());
    }
    assert_ne!(
        deliveries[0].envelope().unwrap().id(),
        deliveries[1].envelope().unwrap().id()
    );
    let empty = fixture.queues.health(&queue).await.unwrap();
    assert_eq!(
        (empty.visible, empty.in_flight, empty.delayed),
        (Some(0), Some(0), Some(0))
    );
    drop(receiver);
    control.start();
    assert_eq!(control.status(), ListenerStatus::Closed);
    assert!(!control.wait_until_accepting().await);
    fixture.topics.unsubscribe(&subscription).await.unwrap();
    fixture.topics.delete(&topic).await.unwrap();
    fixture.queues.delete(&queue).await.unwrap();
    assert!(fixture.queues.health(&queue).await.is_err());
}

#[tokio::test]
#[ignore = "requires isolated Floci fixture; see docs/aws-messaging.md"]
async fn sqs_custody_heartbeat_fragmentation_and_redrive() {
    let fixture = Fixture::new();
    let queue = fixture.queue("custody").await;
    assert_eq!(
        fixture.queues.resolve(queue.name(), None).await.unwrap(),
        queue
    );
    let publisher = raddle_sqs::Publisher::new(
        fixture.sqs.clone(),
        BTreeMap::from([(
            "custody".into(),
            raddle_sqs::Route::new(queue.clone())
                .fair_groups()
                .fragment_oversized(),
        )]),
        Timing::default(),
    )
    .unwrap();
    let settings = ReceiveSettings {
        wait_seconds: 0,
        visibility_seconds: 2,
        mode: ListenMode::NativeAck,
        reassemble_fragments: true,
        ..Default::default()
    };
    let mut receiver = fixture.receive(&queue, settings.clone());
    let mut outsider = fixture.receive(&queue, settings);
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("aws.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let original = Envelope::encode(&Event("take custody".into())).unwrap();
    publisher
        .publish_with(
            "custody",
            &original,
            DeliveryOptions {
                group: Some("fair-tenant"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut first = read(&mut receiver, 1).await.remove(0);
    assert_eq!(first.group(), Some("fair-tenant"));
    assert_eq!(first.receive_count(), Some(1));
    assert_eq!(
        outsider.complete(&mut first).await,
        Err(Error::Configuration)
    );

    let accepted = async {
        receiver
            .process(&mut first, async |envelope| {
                let mut scope = store.begin().await.unwrap();
                scope
                    .stage(
                        "sqs",
                        "test",
                        envelope,
                        &[InboxDelivery::new(
                            DeliveryKind::Local,
                            "work",
                            envelope.created_at(),
                        )],
                    )
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(2750)).await;
                scope.commit(Utc::now()).await.unwrap();
                Disposition::Complete
            })
            .await
            .unwrap();
    };
    let competing_poll = async {
        tokio::time::sleep(Duration::from_millis(2300)).await;
        assert!(outsider.receive().await.unwrap().is_empty());
    };
    tokio::join!(accepted, competing_poll);
    assert!(first.completed());
    assert!(receiver.receive().await.unwrap().is_empty());
    assert_eq!(
        store
            .claim(DeliveryKind::Local, 10, Duration::from_secs(30), Utc::now())
            .await
            .unwrap()
            .len(),
        1
    );
    store.close().await;

    let now = Utc::now();
    assert_eq!(
        queue.schedule(now + chrono::Duration::milliseconds(100), now),
        Schedule::Native(1)
    );
    assert_eq!(
        queue.schedule(now + chrono::Duration::seconds(901), now),
        Schedule::Durable
    );
    publisher
        .publish_with(
            "custody",
            &original,
            DeliveryOptions {
                delay_seconds: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(receiver.receive().await.unwrap().is_empty());
    let mut delayed = read(&mut receiver, 1).await.remove(0);
    receiver.complete(&mut delayed).await.unwrap();

    let body = Event("é🛻".repeat(110_000));
    let large = Envelope::encode(&body).unwrap();
    let small = Envelope::encode(&Event("whole".into())).unwrap();
    let batch = [
        (&large, DeliveryOptions::default()),
        (&small, DeliveryOptions::default()),
    ];
    let results = publisher.publish_batch("custody", &batch).await;
    assert!(results[0].as_ref().unwrap().message_ids.len() > 2);
    assert_eq!(results[1].as_ref().unwrap().message_ids.len(), 1);
    let mut deliveries = read(&mut receiver, 2).await;
    let decoded = deliveries
        .iter()
        .find_map(|delivery| {
            let envelope = delivery.envelope().unwrap();
            (envelope.id() == large.id()).then(|| envelope.decode::<Event>().unwrap())
        })
        .unwrap();
    assert_eq!(decoded, body);
    assert_eq!(
        receiver.complete_batch(&mut deliveries).await,
        [Ok(()), Ok(())]
    );
    assert!(deliveries.iter().all(Delivery::completed));
    assert!(receiver.receive().await.unwrap().is_empty());

    // Take real framed messages out of the fixture and alter one body while
    // retaining the original producer's content hash on every fragment.
    publisher.publish("custody", &large).await.unwrap();
    let parts = fixture
        .sqs
        .receive_message()
        .queue_url(queue.url())
        .max_number_of_messages(10)
        .wait_time_seconds(1)
        .message_attribute_names("All")
        .send()
        .await
        .unwrap();
    assert_eq!(
        parts.messages().len(),
        results[0].as_ref().unwrap().message_ids.len()
    );
    let corrupt_queue = fixture.queue("corrupt").await;
    for (index, part) in parts.messages().iter().enumerate() {
        let body = part.body().unwrap();
        let body = if index == 0 {
            format!("{body} ")
        } else {
            body.to_owned()
        };
        fixture
            .sqs
            .send_message()
            .queue_url(corrupt_queue.url())
            .message_body(body)
            .set_message_attributes(part.message_attributes().cloned())
            .send()
            .await
            .unwrap();
    }
    let mut corrupt = fixture.receive(
        &corrupt_queue,
        ReceiveSettings {
            wait_seconds: 0,
            reassemble_fragments: true,
            ..Default::default()
        },
    );
    let rejected = read(&mut corrupt, 1).await.remove(0);
    assert!(matches!(rejected.envelope(), Err(Error::Mapping)));
    assert!(!rejected.completed());

    let dead = fixture.queue("dead").await;
    let arn = fixture
        .queues
        .attributes(&dead, vec![QueueAttributeName::QueueArn])
        .await
        .unwrap();
    let mut definition = QueueDefinition::new(QueueName::new(fixture.name("redrive")).unwrap());
    definition.redrive = Some(Redrive {
        target_arn: arn[&QueueAttributeName::QueueArn].clone(),
        max_receives: 2,
    });
    let source = fixture.queues.declare(definition).await.unwrap();
    let publisher = raddle_sqs::Publisher::new(
        fixture.sqs.clone(),
        BTreeMap::from([("redrive".into(), raddle_sqs::Route::new(source.clone()))]),
        Timing::default(),
    )
    .unwrap();
    let options = ReceiveSettings {
        wait_seconds: 0,
        ..Default::default()
    };
    let mut receiver = fixture.receive(&source, options.clone());
    let mut dead_receiver = fixture.receive(&dead, options);
    publisher.publish("redrive", &original).await.unwrap();
    for count in 1..=2 {
        let mut failed = read(&mut receiver, 1).await.remove(0);
        assert_eq!(failed.receive_count(), Some(count));
        assert_eq!(failed.envelope().unwrap().id(), original.id());
        receiver.retry_after(&mut failed, 0).await.unwrap();
        assert!(!failed.completed());
    }
    assert!(receiver.receive().await.unwrap().is_empty());
    let mut recovered = read(&mut dead_receiver, 1).await.remove(0);
    dead_receiver
        .process(&mut recovered, async |envelope| {
            assert_eq!(envelope.id(), original.id());
            Disposition::Complete
        })
        .await
        .unwrap();
    assert!(recovered.completed());

    fixture
        .sqs
        .send_message()
        .queue_url(source.url())
        .message_body("not an envelope")
        .send()
        .await
        .unwrap();
    let mut malformed = read(&mut receiver, 1).await.remove(0);
    assert!(matches!(malformed.envelope(), Err(Error::Mapping)));
    assert!(!malformed.completed());
    receiver
        .forward_to_quarantine(&mut malformed, &dead)
        .await
        .unwrap();
    assert_eq!(malformed.forwarded_to(), Some(&dead));
    assert!(malformed.completed());
    let mut quarantined = read(&mut dead_receiver, 1).await.remove(0);
    assert_eq!(quarantined.message().unwrap().body, "not an envelope");
    dead_receiver.complete(&mut quarantined).await.unwrap();
}

struct RawWithAttributes {
    json: RawJson,
}

impl EnvelopeMapper for RawWithAttributes {
    fn encode(&self, envelope: &Envelope) -> Result<Message, Error> {
        let mut message = self.json.encode(envelope)?;
        message
            .attributes
            .insert("kind".into(), Attribute::string("test"));
        message.attributes.insert(
            "raddle-fragment-id".into(),
            Attribute::string("ordinary-user-attribute"),
        );
        message.attributes.insert(
            "data".into(),
            Attribute::Binary {
                data_type: "Binary".into(),
                value: vec![0, 1, 255],
            },
        );
        Ok(message)
    }

    fn decode(
        &self,
        message: &Message,
        inbound: Inbound<'_>,
        limits: EnvelopeLimits,
    ) -> Result<Envelope, Error> {
        if message.attributes.get("kind").and_then(Attribute::text) != Some("test")
            || message.attributes.get("data")
                != Some(&Attribute::Binary {
                    data_type: "Binary".into(),
                    value: vec![0, 1, 255],
                })
        {
            return Err(Error::Mapping);
        }
        self.json.decode(message, inbound, limits)
    }
}

#[tokio::test]
#[ignore = "requires isolated Floci fixture; see docs/aws-messaging.md"]
async fn sns_fans_out_wrapped_and_raw_with_attributes_and_batching() {
    let fixture = Fixture::new();
    let wrapped_queue = fixture.queue("wrapped").await;
    let raw_queue = fixture.queue("raw").await;
    let topic = fixture
        .topics
        .declare(TopicDefinition::new(fixture.name("topic")).unwrap())
        .await
        .unwrap();
    assert_eq!(fixture.topics.resolve(topic.name()).await.unwrap(), topic);
    let original = json!({ "Effect": "Deny", "Sid": "Preserve",
        "Principal": "*", "Action": "sqs:DeleteQueue", "Resource": "*" });
    fixture
        .queues
        .set_attributes(
            &wrapped_queue,
            HashMap::from([(
                QueueAttributeName::Policy,
                json!({"Version":"2012-10-17", "Statement": original}).to_string(),
            )]),
        )
        .await
        .unwrap();
    let filter = json!({"kind": ["test"]}).as_object().unwrap().clone();
    let options = SubscriptionOptions {
        grant_queue_send: true,
        filter_policy: Some(filter),
        ..Default::default()
    };
    let wrapped = fixture
        .topics
        .subscribe_sqs(&topic, &fixture.queues, &wrapped_queue, options.clone())
        .await
        .unwrap();
    let raw = fixture
        .topics
        .subscribe_sqs(
            &topic,
            &fixture.queues,
            &raw_queue,
            SubscriptionOptions {
                raw_message_delivery: true,
                ..options.clone()
            },
        )
        .await
        .unwrap();
    assert!(matches!(raw, Subscription::Confirmed(_)));
    assert!(matches!(wrapped, Subscription::Confirmed(_)));
    assert!(
        fixture
            .topics
            .subscribe_sqs(&topic, &fixture.queues, &wrapped_queue, options)
            .await
            .unwrap()
            == wrapped
    );
    let queue_attributes = fixture
        .queues
        .attributes(&wrapped_queue, vec![QueueAttributeName::Policy])
        .await
        .unwrap();
    let policy: Value =
        serde_json::from_str(&queue_attributes[&QueueAttributeName::Policy]).unwrap();
    let statements = policy["Statement"].as_array().unwrap();
    assert_eq!(statements.len(), 2);
    assert_eq!(statements[0], original);
    assert_eq!(
        statements[1]["Condition"]["ArnEquals"]["aws:SourceArn"],
        topic.arn()
    );

    let mapper = Arc::new(RawWithAttributes {
        json: RawJson::for_type::<Event>().unwrap(),
    });
    let publisher = raddle_sns::Publisher::new(
        fixture.sns.clone(),
        BTreeMap::from([(
            "events".into(),
            raddle_sns::Route::new(topic.clone()).mapper(mapper.clone()),
        )]),
        Timing::default(),
    )
    .unwrap();
    let items: Vec<_> = (0..12)
        .map(|value| Envelope::encode(&Event(value.to_string())).unwrap())
        .collect();
    let entries: Vec<_> = items
        .iter()
        .map(|item| (item, DeliveryOptions::default()))
        .collect();
    assert!(
        publisher
            .publish_batch("events", &entries)
            .await
            .iter()
            .all(Result::is_ok)
    );
    let settings = ReceiveSettings {
        wait_seconds: 0,
        ..Default::default()
    };
    let mut raw_receiver = fixture
        .receive(&raw_queue, settings.clone())
        .mapper(mapper.clone());
    let mut wrapped_receiver = fixture
        .receive(
            &wrapped_queue,
            ReceiveSettings {
                wrapped_sns_topic: Some(topic.arn().to_owned()),
                ..settings
            },
        )
        .mapper(mapper);
    let mut raw_messages = read(&mut raw_receiver, 12).await;
    let mut wrapped_messages = read(&mut wrapped_receiver, 12).await;
    let expected: Vec<_> = (0..12).map(|value| value.to_string()).collect();
    for messages in [&raw_messages, &wrapped_messages] {
        let mut values: Vec<_> = messages
            .iter()
            .map(|msg| msg.envelope().unwrap().decode::<Event>().unwrap().0)
            .collect();
        values.sort();
        let mut expected = expected.clone();
        expected.sort();
        assert_eq!(values, expected);
    }
    let mut first = raw_messages.remove(0);
    let id = first.envelope().unwrap().id();
    assert_eq!(
        first.message().unwrap().attributes["raddle-fragment-id"].text(),
        Some("ordinary-user-attribute")
    );
    raw_receiver.retry_after(&mut first, 0).await.unwrap();
    let mut redelivered = read(&mut raw_receiver, 1).await.remove(0);
    assert_eq!(redelivered.envelope().unwrap().id(), id);
    assert_eq!(redelivered.receive_count(), Some(2));
    let quarantine = fixture.queue("quarantine").await;
    raw_receiver
        .forward_to_quarantine(&mut redelivered, &quarantine)
        .await
        .unwrap();
    let mut quarantine_receiver = fixture
        .receive(
            &quarantine,
            ReceiveSettings {
                wait_seconds: 0,
                ..Default::default()
            },
        )
        .mapper(Arc::new(RawWithAttributes {
            json: RawJson::for_type::<Event>().unwrap(),
        }));
    let mut copy = read(&mut quarantine_receiver, 1).await.remove(0);
    assert_eq!(
        copy.message().unwrap().body,
        redelivered.message().unwrap().body
    );
    assert_ne!(copy.envelope().unwrap().id(), id);
    quarantine_receiver.complete(&mut copy).await.unwrap();
    assert!(
        raw_receiver
            .complete_batch(&mut raw_messages)
            .await
            .iter()
            .all(Result::is_ok)
    );
    assert!(
        wrapped_receiver
            .complete_batch(&mut wrapped_messages)
            .await
            .iter()
            .all(Result::is_ok)
    );
}

#[tokio::test]
#[ignore = "requires isolated Floci fixture; see docs/aws-messaging.md"]
async fn fifo_preserves_group_order_and_deduplicates() {
    let fixture = Fixture::new();
    let queue = fixture.queue("ordered.fifo").await;
    let topic = fixture
        .topics
        .declare(TopicDefinition::new(fixture.name("ordered.fifo")).unwrap())
        .await
        .unwrap();
    fixture
        .topics
        .subscribe_sqs(
            &topic,
            &fixture.queues,
            &queue,
            SubscriptionOptions {
                raw_message_delivery: true,
                grant_queue_send: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let publisher = raddle_sns::Publisher::new(
        fixture.sns.clone(),
        BTreeMap::from([(
            "ordered".into(),
            raddle_sns::Route::new(topic).default_group("group-1"),
        )]),
        Timing::default(),
    )
    .unwrap();
    let first = Envelope::encode(&Event("first".into())).unwrap();
    let second = Envelope::encode(&Event("second".into())).unwrap();
    publisher.publish("ordered", &first).await.unwrap();
    publisher.publish("ordered", &first).await.unwrap(); // same stable deduplication ID
    publisher.publish("ordered", &second).await.unwrap();
    let mut settings = ReceiveSettings {
        mode: ListenMode::NativeAck,
        wait_seconds: 0,
        ..Default::default()
    };
    assert!(matches!(
        Receiver::new(fixture.sqs.clone(), queue.clone(), settings.clone()),
        Err(Error::Configuration)
    ));
    settings.mode = ListenMode::Inline;
    assert!(matches!(
        Receiver::new(
            fixture.sqs.clone(),
            queue.clone(),
            ReceiveSettings {
                reassemble_fragments: true,
                ..settings.clone()
            }
        ),
        Err(Error::Configuration)
    ));
    assert!(matches!(
        raddle_sqs::Publisher::new(
            fixture.sqs.clone(),
            BTreeMap::from([(
                "bad".into(),
                raddle_sqs::Route::new(queue.clone()).fragment_oversized()
            )]),
            Timing::default()
        ),
        Err(Error::Configuration)
    ));
    let mut receiver = fixture.receive(&queue, settings);
    let mut initial = read(&mut receiver, 1).await;
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0].envelope().unwrap().id(), first.id());
    assert!(receiver.receive().await.unwrap().is_empty());
    receiver.retry_after(&mut initial[0], 0).await.unwrap();
    receiver.retry_after(&mut initial[0], 0).await.unwrap();
    assert_eq!(
        receiver.retry_after(&mut initial[0], 1).await,
        Err(Error::Rejected)
    );
    for (original, count) in [(&first, 2), (&second, 1)] {
        let mut delivery = read(&mut receiver, 1).await.remove(0);
        assert_eq!(delivery.envelope().unwrap().id(), original.id());
        assert_eq!(delivery.group(), Some("group-1"));
        assert_eq!(delivery.receive_count(), Some(count));
        receiver.complete(&mut delivery).await.unwrap();
    }
    assert!(receiver.receive().await.unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Floci fixture; see docs/aws-messaging.md"]
async fn fifo_content_deduplication_uses_body_with_explicit_id_override() {
    let fixture = Fixture::new();
    let standard_dead = fixture.queue("standard-dead").await;
    let dead = fixture.queue("fifo-dead.fifo").await;
    let queues = &fixture.queues;
    let arn = |queue: Queue| async move {
        queues
            .attributes(&queue, vec![QueueAttributeName::QueueArn])
            .await
            .unwrap()[&QueueAttributeName::QueueArn]
            .clone()
    };
    let name = QueueName::new(fixture.name("content-direct.fifo")).unwrap();
    let mut mismatched = QueueDefinition::new(name.clone());
    mismatched.redrive = Some(Redrive {
        target_arn: arn(standard_dead).await,
        max_receives: 2,
    });
    assert!(matches!(
        fixture.queues.declare(mismatched).await,
        Err(Error::Configuration)
    ));
    assert!(fixture.queues.resolve(&name, None).await.is_err());

    let dead_arn = arn(dead).await;
    let mut definition = QueueDefinition::new(name);
    definition
        .attributes
        .insert(QueueAttributeName::ContentBasedDeduplication, "true".into());
    definition.redrive = Some(Redrive {
        target_arn: dead_arn.clone(),
        max_receives: 2,
    });
    let direct = fixture.queues.declare(definition).await.unwrap();
    let observed = fixture
        .queues
        .attributes(
            &direct,
            vec![
                QueueAttributeName::ContentBasedDeduplication,
                QueueAttributeName::RedrivePolicy,
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        observed[&QueueAttributeName::ContentBasedDeduplication],
        "true"
    );
    let policy: Value =
        serde_json::from_str(&observed[&QueueAttributeName::RedrivePolicy]).unwrap();
    assert_eq!(policy["deadLetterTargetArn"], dead_arn);

    let fanout = fixture.queue("content-fanout.fifo").await;
    let mut definition = TopicDefinition::new(fixture.name("content.fifo")).unwrap();
    definition
        .attributes
        .insert("ContentBasedDeduplication".into(), "true".into());
    let topic = fixture.topics.declare(definition).await.unwrap();
    let observed = fixture
        .sns
        .get_topic_attributes()
        .topic_arn(topic.arn())
        .send()
        .await
        .unwrap();
    assert_eq!(
        observed.attributes().unwrap()["ContentBasedDeduplication"],
        "true"
    );
    let confirmed = fixture
        .topics
        .subscribe_sqs(
            &topic,
            &fixture.queues,
            &fanout,
            SubscriptionOptions {
                raw_message_delivery: true,
                grant_queue_send: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(matches!(confirmed, Subscription::Confirmed(_)));

    let raw = Arc::new(RawJson::for_type::<Event>().unwrap());
    let sqs = raddle_sqs::Publisher::new(
        fixture.sqs.clone(),
        BTreeMap::from([(
            "work".into(),
            raddle_sqs::Route::new(direct.clone())
                .default_group("active")
                .mapper(raw.clone())
                .broker_content_deduplication(),
        )]),
        Timing::default(),
    )
    .unwrap();
    let sns = raddle_sns::Publisher::new(
        fixture.sns.clone(),
        BTreeMap::from([(
            "work".into(),
            raddle_sns::Route::new(topic)
                .default_group("active")
                .mapper(raw.clone())
                .broker_content_deduplication(),
        )]),
        Timing::default(),
    )
    .unwrap();
    let initial = Envelope::encode(&Event("same-body".into())).unwrap();
    let same_body = Envelope::encode(&Event("same-body".into())).unwrap();
    let other_body = Envelope::encode(&Event("next-body".into())).unwrap();
    assert_ne!(initial.id(), same_body.id());
    let batch = [
        (&same_body, DeliveryOptions::default()),
        (
            &same_body,
            DeliveryOptions {
                deduplication: Some("force-separate"),
                ..Default::default()
            },
        ),
        (&other_body, DeliveryOptions::default()),
    ];
    sqs.publish("work", &initial).await.unwrap();
    sns.publish("work", &initial).await.unwrap();
    assert!(
        sqs.publish_batch("work", &batch)
            .await
            .iter()
            .all(Result::is_ok)
    );
    assert!(
        sns.publish_batch("work", &batch)
            .await
            .iter()
            .all(Result::is_ok)
    );

    for queue in [&direct, &fanout] {
        let mut input = fixture.receive(
            queue,
            ReceiveSettings {
                mode: ListenMode::Inline,
                wait_seconds: 0,
                ..Default::default()
            },
        );
        for expected in ["\"same-body\"", "\"same-body\"", "\"next-body\""] {
            let mut delivery = read(&mut input, 1).await.remove(0);
            assert_eq!(delivery.message().unwrap().body, expected);
            assert_eq!(delivery.group(), Some("active"));
            input.complete(&mut delivery).await.unwrap();
        }
        assert!(input.receive().await.unwrap().is_empty());
    }
    println!(
        "FIFO SQS and SNS used body-based duplicate suppression and explicit override; Standard DLQ refused without creating a FIFO source, matching FIFO DLQ attribute retained"
    );
}
