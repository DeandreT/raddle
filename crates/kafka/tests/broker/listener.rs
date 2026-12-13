use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_kafka::{
    Admin, CommitStrategy, ConsumerSettings, Listener, ListenerError, Membership, Receiver,
    Settlement, TopicSpec,
};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, QueueError, QueueMode, QueueSettings, TrustedOrigin,
};
use rdkafka::message::{Header, Message, OwnedHeaders, Timestamp};
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Input, config, custody::committed, name, next, settings};

#[derive(Debug, Deserialize, Serialize)]
struct Order {
    #[serde(rename = "orderNumber")]
    number: u32,
}

impl WireMessage for Order {
    const NAME: &'static str = "fixture.foreign-order";
    const VERSION: u32 = 1;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn typed_raw_json_listener_dispatches_plain_producer_records() {
    let topic = name("foreign-json");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let group = format!("raddle-foreign-{}", Uuid::new_v4());
    let subscription = ConsumerSettings::try_new(
        &group,
        vec![topic.clone()],
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap()
    .from_beginning();

    let handled = Arc::new(Mutex::new(Vec::new()));
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    bus.local("orders", queue).unwrap();
    bus.handle::<Order, _, _>("orders", {
        let handled = handled.clone();
        move |order, context| {
            let handled = handled.clone();
            async move {
                assert_eq!(context.origin().tenant(), "configured-tenant");
                assert_eq!(context.origin().source(), "kafka-orders");
                if order.number == 99 {
                    return Err(QueueError::Handler);
                }
                handled
                    .lock()
                    .unwrap()
                    .push((order.number, context.envelope().clone()));
                Ok(())
            }
        }
    })
    .unwrap();
    let endpoint = bus
        .build()
        .receiving_endpoint(
            "orders",
            TrustedOrigin::authenticated("configured-tenant", "kafka-orders", None).unwrap(),
        )
        .unwrap();
    let native = Listener::new(topic.clone(), endpoint.clone());
    assert!(matches!(
        Listener::new(topic.clone(), endpoint.clone()).with_raw_json::<Input>(),
        Err(BusError::Invalid("binding requires a registered handler"))
    ));
    let raw = Listener::new(topic.clone(), endpoint)
        .with_raw_json::<Order>()
        .unwrap();

    // Use librdkafka's standard producer directly, without Raddle publishing.
    let producer: FutureProducer = config().create().unwrap();
    let sent_at = Utc::now().timestamp_millis() - 3_600_000;
    let spoofed_id = Uuid::new_v4().to_string();
    let foreign_headers = [
        ("supplier", "first"),
        ("supplier", "warehouse-a"),
        ("sent-at", "application-header-time"),
        ("id", spoofed_id.as_str()),
        ("tenant-id", "wire-tenant"),
        ("saga-id", "wire-saga"),
        ("destination", "elsewhere"),
        ("source", "wire-source"),
        ("correlation-id", spoofed_id.as_str()),
        ("partition-key", "wire-key"),
    ]
    .into_iter()
    .fold(OwnedHeaders::new(), |headers, (key, value)| {
        headers.insert(Header {
            key,
            value: Some(value),
        })
    });
    let foreign = FutureRecord::to(topic.as_str())
        .partition(0)
        .key("broker-key")
        .timestamp(sent_at)
        .payload(r#"{"orderNumber":47}"#)
        .headers(foreign_headers);
    let delivery = producer
        .send(foreign, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!((delivery.partition, delivery.offset), (0, 0));

    let native_envelope = Envelope::encode(&Order { number: 58 }).unwrap();
    let bytes = native_envelope.to_vec().unwrap();
    let native_record = FutureRecord::<str, _>::to(topic.as_str())
        .partition(0)
        .payload(&bytes);
    let delivery = producer
        .send(native_record, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(delivery.offset, 1);
    for (payload, offset) in [
        (r#"{"orderNumber":"not a number"}"#, 2),
        (r#"{"orderNumber":99}"#, 3),
    ] {
        let record = FutureRecord::<str, _>::to(topic.as_str())
            .partition(0)
            .payload(payload)
            .headers(OwnedHeaders::new().insert(Header {
                key: "message-type",
                value: Some(Input::NAME),
            }));
        let delivery = producer.send(record, Duration::from_secs(5)).await.unwrap();
        assert_eq!(delivery.offset, offset);
    }

    let mut receiver = Receiver::connect(settings(), subscription).await.unwrap();
    let record = next(&mut receiver).await;
    let message = record.message();
    assert_eq!(message.topic(), topic.as_str());
    assert_eq!((message.partition(), message.offset()), (0, 0));
    assert_eq!(message.key(), Some(b"broker-key".as_slice()));
    assert_eq!(message.timestamp(), Timestamp::CreateTime(sent_at));
    assert!(matches!(
        native.dispatch(&record).await,
        Err(ListenerError::Decode(_))
    ));
    assert!(handled.lock().unwrap().is_empty());
    assert_eq!(committed(&group, &topic, 0).await, None);

    raw.dispatch(&record).await.unwrap();
    assert_eq!(
        receiver.complete(&record).await.unwrap(),
        Settlement::Committed
    );
    let record = next(&mut receiver).await;
    assert_eq!(record.message().offset(), 1);
    native.dispatch(&record).await.unwrap();
    assert_eq!(
        receiver.complete(&record).await.unwrap(),
        Settlement::Committed
    );
    {
        let handled = handled.lock().unwrap();
        let [(47, mapped), (58, original)] = handled.as_slice() else {
            panic!("expected the raw and native records in the registered handler")
        };
        assert_eq!(mapped.contract(), Order::NAME);
        assert_eq!(mapped.version(), Order::VERSION);
        assert_ne!(mapped.id().to_string(), spoofed_id);
        assert!(!mapped.id().is_nil());
        assert_eq!(mapped.correlation_id(), None);
        assert_eq!(mapped.created_at().timestamp_millis(), sent_at);
        assert_eq!(
            mapped.headers(),
            &BTreeMap::from([
                ("sent-at".into(), "application-header-time".into()),
                ("supplier".into(), "warehouse-a".into()),
            ])
        );
        assert_eq!(original.to_vec().unwrap(), bytes);
    }

    let bad_payload = next(&mut receiver).await;
    assert_eq!(bad_payload.message().offset(), 2);
    assert!(matches!(
        raw.dispatch(&bad_payload).await,
        Err(ListenerError::Decode(_))
    ));
    let handler_failure = next(&mut receiver).await;
    assert_eq!(handler_failure.message().offset(), 3);
    assert!(matches!(
        raw.dispatch(&handler_failure).await,
        Err(ListenerError::Dispatch(BusError::Queue(
            QueueError::Handler
        )))
    ));
    assert_eq!(handled.lock().unwrap().len(), 2);
    receiver.shutdown().await.unwrap();
    let committed_after_errors = committed(&group, &topic, 0).await;
    assert_eq!(committed_after_errors, Some(2));
    println!(
        "standalone_producer raw_value=47 typed_handler=orders tenant=configured-tenant \
         broker_key=broker-key partition=0 offset=0 broker_create_time_ms={sent_at} \
         app_headers=[supplier:warehouse-a,sent-at:application-header-time] spoof_headers=ignored \
         no_raw_mapping=decode_error commit_before=None native_value=58 native_bytes=unchanged \
         incompatible_json=decode_error handler_error=dispatch_error committed_after_errors={committed_after_errors:?}"
    );
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn cooperative_handoff_fences_queued_dispatch_and_late_completion() {
    use raddle_kafka::{Error, Topic};
    use tokio::sync::{Semaphore, mpsc};
    use tokio::time::timeout;

    fn orders(
        topic: &Topic,
        gate: Arc<Semaphore>,
        effects: mpsc::UnboundedSender<(u32, Uuid)>,
    ) -> Listener {
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        let (queue, _runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 2,
            parallelism: 2,
        })
        .unwrap();
        bus.local("orders", queue).unwrap();
        bus.handle::<Order, _, _>("orders", move |order, context| {
            let effects = effects.clone();
            let gate = gate.clone();
            async move {
                assert_eq!(context.origin().tenant(), "configured-tenant");
                assert_eq!(context.origin().source(), "kafka-orders");
                effects
                    .send((order.number, context.envelope().id()))
                    .unwrap();
                if order.number.is_multiple_of(2) {
                    gate.acquire().await.unwrap().forget();
                }
                Ok(())
            }
        })
        .unwrap();
        let origin =
            TrustedOrigin::authenticated("configured-tenant", "kafka-orders", None).unwrap();
        Listener::new(
            topic.clone(),
            bus.build().receiving_endpoint("orders", origin).unwrap(),
        )
    }

    let topic = name("listener-handoff");
    let specs = [TopicSpec::managed(topic.clone(), 2, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let group = format!("raddle-handoff-{}", Uuid::new_v4());
    let subscribe = || {
        ConsumerSettings::try_new(
            &group,
            vec![topic.clone()],
            Membership::Cooperative,
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let producer: FutureProducer = config().create().unwrap();
    let mut originals = Vec::new();
    for number in 0..4_u32 {
        let envelope = Envelope::encode(&Order { number }).unwrap();
        let bytes = envelope.to_vec().unwrap();
        let partition = (number / 2) as i32;
        let sent = producer
            .send(
                FutureRecord::<str, _>::to(topic.as_str())
                    .partition(partition)
                    .payload(&bytes),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        assert_eq!(
            (sent.partition, sent.offset),
            (partition, i64::from(number % 2))
        );
        originals.push((number, envelope.id(), bytes));
    }
    let mut first = Receiver::connect(settings(), subscribe()).await.unwrap();
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(next(&mut first).await);
    }
    held.sort_by_key(|r| (r.message().partition(), r.message().offset()));
    for (i, r) in held.iter().enumerate() {
        assert_eq!(
            (r.message().partition(), r.message().offset()),
            ((i / 2) as i32, (i % 2) as i64)
        );
        assert_eq!(r.message().payload(), Some(originals[i].2.as_slice()));
    }
    // Each partition has an inline handler in progress and one caller-queued
    // follower. Don't assume which partition the broker will move.
    let gate = Arc::new(Semaphore::new(0));
    let (tx, mut old_effects) = mpsc::unbounded_channel();
    let old = orders(&topic, gate.clone(), tx);
    let effect = |i: usize| (originals[i].0, originals[i].1);
    let transfer = async {
        let mut started = [
            old_effects.recv().await.unwrap(),
            old_effects.recv().await.unwrap(),
        ];
        started.sort_by_key(|entry| entry.0);
        assert_eq!(started, [effect(0), effect(2)]);
        let mut second = Receiver::connect(settings(), subscribe()).await.unwrap();
        let mut recovered = Vec::new();
        while recovered.len() < 2 {
            assert!(first.receive().await.unwrap().is_none());
            if let Some(record) = second.receive().await.unwrap() {
                recovered.push(record);
            }
        }
        assert!(first.receive().await.unwrap().is_none());
        gate.add_permits(2);
        (second, recovered)
    };
    let (left, right, (mut second, recovered)) = timeout(Duration::from_secs(60), async {
        tokio::join!(
            old.dispatch_current(&held[0]),
            old.dispatch_current(&held[2]),
            transfer
        )
    })
    .await
    .unwrap();
    left.unwrap();
    right.unwrap();
    let moved = recovered[0].message().partition();
    assert!(matches!(moved, 0 | 1));
    let i = moved as usize * 2;
    let keep = 2 - i;
    assert!(matches!(
        old.dispatch_current(&held[i + 1]).await,
        Err(ListenerError::Record(Error::Stale))
    ));
    assert!(old_effects.try_recv().is_err());
    assert_eq!(first.complete(&held[i]).await, Err(Error::Stale));
    assert_eq!(first.complete(&held[i + 1]).await, Err(Error::Stale));
    assert_eq!(committed(&group, &topic, moved).await, None);
    assert_eq!(
        first.complete(&held[keep]).await.unwrap(),
        Settlement::Committed
    );
    old.dispatch_current(&held[keep + 1]).await.unwrap();
    assert_eq!(old_effects.try_recv().unwrap(), effect(keep + 1));
    assert_eq!(
        first.complete(&held[keep + 1]).await.unwrap(),
        Settlement::Committed
    );

    // The already-started effect is visible again on the successor. Only
    // offset settlement is fenced; the old effect was not rolled back.
    let (tx, mut new_effects) = mpsc::unbounded_channel();
    let replacement = orders(&topic, Arc::new(Semaphore::new(1)), tx);
    for (offset, record) in recovered.iter().enumerate() {
        let message = record.message();
        assert_eq!(
            (message.topic(), message.partition(), message.offset()),
            (topic.as_str(), moved, offset as i64)
        );
        assert_eq!(message.payload(), Some(originals[i + offset].2.as_slice()));
        replacement.dispatch_current(record).await.unwrap();
        assert_eq!(new_effects.try_recv().unwrap(), effect(i + offset));
        assert_eq!(
            second.complete(record).await.unwrap(),
            Settlement::Committed
        );
        let position = committed(&group, &topic, moved).await;
        assert_eq!(position, Some(offset as i64 + 1));
        println!(
            "group={group} topic={} partition={moved} offset={offset} original={} committed={position:?}",
            topic.as_str(),
            originals[i + offset].1
        );
    }
    assert_eq!(committed(&group, &topic, 1 - moved).await, Some(2));
    println!(
        "old_effect_returned=true queued_refused=true stale_completions=2 prior_commit=None retained_commit=2"
    );
    second.shutdown().await.unwrap();
    first.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
