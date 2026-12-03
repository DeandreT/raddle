use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::RuntimeBuilder;
use raddle::wire::Envelope;
use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, Error, Limits, Membership, Publisher,
    Receiver, ReplayError, ReplayRequest, Settlement, Topic, TopicReplayReport, TopicReplayRequest,
    TopicSpec, replay, replay_topic,
};
use raddle_messaging::{
    BusBuilder, LocalQueue, QueueError, QueueMode, QueueSettings, TrustedOrigin,
};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use tokio::sync::Notify;
use tokio::time::timeout;
use uuid::Uuid;

use super::{Input, config, custody::committed, name, next, route, settings};

type Captured = (u32, Uuid, Vec<u8>);

async fn publish(
    publisher: &Publisher,
    key: &[u8],
    partition: i32,
    offset: i64,
    input: u32,
) -> Captured {
    let envelope = Envelope::encode(&Input(input))
        .unwrap()
        .with_header("tenant".into(), "original-untrusted-header".into())
        .unwrap();
    let receipt = publisher
        .publish_keyed("input", &envelope, Some(key))
        .await
        .unwrap();
    assert_eq!((receipt.partition, receipt.offset), (partition, offset));
    (input, envelope.id(), envelope.to_vec().unwrap())
}

fn windows(report: &TopicReplayReport) -> Vec<(i32, i64, i64, u64)> {
    report
        .partitions
        .iter()
        .map(|part| (part.partition, part.start, part.end, part.records_replayed))
        .collect()
}

async fn live_offsets(group: &str, topic: &Topic) -> [Option<i64>; 3] {
    let (first, second, empty) = tokio::join!(
        committed(group, topic, 0),
        committed(group, topic, 1),
        committed(group, topic, 2),
    );
    [first, second, empty]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn topic_replay_captures_independent_partition_windows_before_dispatch() {
    let topic = name("topic-replay");
    let missing = name("missing-replay-topic");
    let specs = [TopicSpec::managed(topic.clone(), 3, 1).unwrap()];
    let client = settings();
    let admin = Admin::connect(&client).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let mut native = config();
    native.set("partitioner", "consistent");
    let publisher = Publisher::connect(
        ClientSettings::try_new(native, Limits::default()).unwrap(),
        route(&topic),
    )
    .await
    .unwrap();
    // CRC32 routes d/g/f to partitions 0/1/2. Assert every delivery receipt.
    let mut first = Vec::new();
    let mut second = Vec::new();
    for offset in 0..3 {
        first.push(publish(&publisher, b"d", 0, i64::from(offset), offset).await);
    }
    for offset in 0..5 {
        second.push(publish(&publisher, b"g", 1, i64::from(offset), 100 + offset).await);
    }

    let group = format!("raddle-topic-live-{}", Uuid::new_v4());
    let subscription = |topics| {
        ConsumerSettings::try_new(
            &group,
            topics,
            Membership::Classic,
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let live = subscription(vec![topic.clone()]);
    let mut receiver = Receiver::connect(settings(), subscription(vec![topic.clone()]))
        .await
        .unwrap();
    timeout(Duration::from_secs(30), async {
        let mut pending_commits = 3;
        while pending_commits > 0 {
            let received = next(&mut receiver).await;
            if matches!(
                (received.message().partition(), received.message().offset()),
                (0, 0) | (1, 0 | 1)
            ) {
                assert_eq!(
                    receiver.complete(&received).await.unwrap(),
                    Settlement::Committed
                );
                pending_commits -= 1;
            }
        }
    })
    .await
    .unwrap();
    let before = live_offsets(&group, &topic).await;
    assert_eq!(before, [Some(1), Some(2), None]);

    let received = Arc::new(Mutex::new(Vec::<Captured>::new()));
    let hold = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.local("topic-listener", queue).unwrap();
    bus.handle::<Input, _, _>("topic-listener", {
        let received = received.clone();
        let hold = hold.clone();
        let entered = entered.clone();
        let resume = resume.clone();
        move |input, context| {
            let received = received.clone();
            let hold = hold.clone();
            let entered = entered.clone();
            let resume = resume.clone();
            async move {
                assert_eq!(context.origin().tenant(), "fixture-tenant");
                if input.0 == 105 {
                    return Err(QueueError::Handler);
                }
                received.lock().unwrap().push((
                    input.0,
                    context.envelope().id(),
                    context.envelope().to_vec().unwrap(),
                ));
                if hold.swap(false, Ordering::AcqRel) {
                    entered.notify_one();
                    resume.notified().await;
                }
                Ok(())
            }
        }
    })
    .unwrap();
    let endpoint = bus
        .build()
        .receiving_endpoint(
            "topic-listener",
            TrustedOrigin::authenticated("fixture-tenant", "topic-listener", None).unwrap(),
        )
        .unwrap();

    let request = TopicReplayRequest::new(topic.clone());
    let selection = request
        .clone()
        .with_partitions(&[1, 99, 1])
        .unwrap()
        .with_offsets(Some(1), Some(4))
        .unwrap()
        .with_group_id(&group)
        .unwrap();
    let selected = replay_topic(&client, &live, &selection, &endpoint)
        .await
        .unwrap();
    assert_eq!(windows(&selected), [(1, 1, 4, 3)]);
    assert_eq!(selected.records_replayed, 3);
    assert_eq!(&*received.lock().unwrap(), &second[1..4]);
    received.lock().unwrap().clear();
    let after_selection = live_offsets(&group, &topic).await;
    assert_eq!(after_selection, before);

    let snapshot = request.clone().with_offsets(Some(1), None).unwrap();
    hold.store(true, Ordering::Release);
    let (all, ()) = tokio::join!(replay_topic(&client, &live, &snapshot, &endpoint), async {
        timeout(Duration::from_secs(15), entered.notified())
            .await
            .unwrap();
        publish(&publisher, b"d", 0, 3, 3).await;
        publish(&publisher, b"g", 1, 5, 105).await;
        publish(&publisher, b"f", 2, 0, 200).await;
        resume.notify_one();
    });
    let all = all.unwrap();
    assert_eq!(windows(&all), [(0, 1, 3, 2), (1, 1, 5, 4), (2, 0, 0, 0)]);
    assert_eq!(all.records_replayed, 6);
    let mut actual = std::mem::take(&mut *received.lock().unwrap());
    actual.sort_unstable_by_key(|record| record.0);
    assert_eq!(actual, [&first[1..], &second[1..]].concat());

    let empty_all = request
        .clone()
        .with_partitions(&[])
        .unwrap()
        .with_offsets(Some(99), None)
        .unwrap();
    let empty = replay_topic(&client, &live, &empty_all, &endpoint)
        .await
        .unwrap();
    assert_eq!(windows(&empty), [(0, 4, 4, 0), (1, 6, 6, 0), (2, 1, 1, 0)]);
    assert_eq!(empty.records_replayed, 0);
    let unmatched = request.clone().with_partitions(&[99]).unwrap();
    let none = replay_topic(&client, &live, &unmatched, &endpoint)
        .await
        .unwrap();
    assert!(none.partitions.is_empty());
    assert_eq!(none.records_replayed, 0);
    assert!(matches!(
        replay_topic(
            &client,
            &subscription(vec![missing.clone()]),
            &TopicReplayRequest::new(missing),
            &endpoint,
        )
        .await,
        Err(ReplayError::Kafka(Error::MissingTopic))
    ));
    let refused = request
        .with_partitions(&[1])
        .unwrap()
        .with_offsets(Some(5), Some(6))
        .unwrap();
    assert!(matches!(
        replay_topic(&client, &live, &refused, &endpoint).await,
        Err(ReplayError::Partition { partition: 1, source })
            if matches!(*source, ReplayError::Dispatch { offset: 5, .. })
    ));
    assert!(received.lock().unwrap().is_empty());
    let after_all = live_offsets(&group, &topic).await;
    assert_eq!(after_all, before);
    println!(
        "strict={:?} all={:?} appends=[(0,3),(1,5),(2,0)] empty={:?} dispatch_error=(1,5) live_before={before:?} after_strict={after_selection:?} after_all={after_all:?}",
        windows(&selected),
        windows(&all),
        windows(&empty),
    );

    receiver.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn topic_replay_resolves_record_timestamp_edges_and_no_matches_per_partition() {
    let topic = name("replay-timestamps");
    let specs = [TopicSpec::managed(topic.clone(), 3, 1).unwrap()];
    let client = settings();
    let admin = Admin::connect(&client).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let broker_time = Utc::now().timestamp_millis() - 60_000;
    let at = |delta| DateTime::from_timestamp_millis(broker_time + delta).unwrap();
    let envelope_time = at(-30_000);
    let producer: FutureProducer = config().create().unwrap();
    let mut samples = [Vec::<Captured>::new(), Vec::<Captured>::new()];

    // Test-only SDK production sets Kafka CreateTime and the partition.
    // Replay and handler dispatch use the public Raddle API.
    for (partition, timestamps) in [
        (0, &[0, 1000, 2000, 3000, 5000][..]),
        (1, &[0, 500, 1000, 2500, 3000, 6000][..]),
    ] {
        for (offset, delta) in timestamps.iter().enumerate() {
            let input = u32::try_from(partition).unwrap() * 100 + u32::try_from(offset).unwrap();
            let envelope = Envelope::with_identity(Uuid::new_v4(), envelope_time, &Input(input))
                .unwrap()
                .with_header("tenant".into(), "original-envelope-header".into())
                .unwrap();
            let bytes = envelope.to_vec().unwrap();
            let delivery = producer
                .send(
                    FutureRecord::to(topic.as_str())
                        .partition(partition)
                        .key(b"timestamp-test")
                        .payload(bytes.as_slice())
                        .timestamp(at(*delta).timestamp_millis()),
                    Duration::from_secs(10),
                )
                .await
                .unwrap();
            assert_eq!(
                (delivery.partition, delivery.offset),
                (partition, i64::try_from(offset).unwrap())
            );
            samples[usize::try_from(partition).unwrap()].push((input, envelope.id(), bytes));
        }
    }

    let group = format!("raddle-timestamp-live-{}", Uuid::new_v4());
    let subscription = || {
        ConsumerSettings::try_new(
            &group,
            vec![topic.clone()],
            Membership::Classic,
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let live = subscription();
    let mut receiver = Receiver::connect(settings(), subscription()).await.unwrap();
    timeout(Duration::from_secs(30), async {
        let mut committed_first = 0;
        while committed_first < 2 {
            let received = next(&mut receiver).await;
            if received.message().offset() == 0 {
                assert_eq!(
                    received.message().timestamp().to_millis(),
                    Some(broker_time)
                );
                assert_eq!(
                    receiver.complete(&received).await.unwrap(),
                    Settlement::Committed
                );
                committed_first += 1;
            }
        }
    })
    .await
    .unwrap();
    let before = live_offsets(&group, &topic).await;
    assert_eq!(before, [Some(1), Some(1), None]);

    let received = Arc::new(Mutex::new(Vec::<Captured>::new()));
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.local("timestamp-listener", queue).unwrap();
    bus.handle::<Input, _, _>("timestamp-listener", {
        let received = received.clone();
        move |input, context| {
            let received = received.clone();
            async move {
                assert_eq!(context.envelope().created_at(), envelope_time);
                received.lock().unwrap().push((
                    input.0,
                    context.envelope().id(),
                    context.envelope().to_vec().unwrap(),
                ));
                Ok(())
            }
        }
    })
    .unwrap();
    let endpoint = bus
        .build()
        .receiving_endpoint(
            "timestamp-listener",
            TrustedOrigin::authenticated("fixture-tenant", "timestamp-listener", None).unwrap(),
        )
        .unwrap();
    let take_received = || {
        let mut actual = std::mem::take(&mut *received.lock().unwrap());
        actual.sort_unstable_by_key(|record| record.0);
        actual
    };
    let request = TopicReplayRequest::new(topic.clone())
        .with_group_id(&group)
        .unwrap();
    let temporal = request
        .clone()
        .with_partitions(&[0, 1])
        .unwrap()
        .with_timestamps(Some(at(1000)), Some(at(3000)))
        .unwrap();
    let matched = replay_topic(&client, &live, &temporal, &endpoint)
        .await
        .unwrap();
    assert_eq!(windows(&matched), [(0, 1, 3, 2), (1, 2, 4, 2)]);
    assert_eq!(matched.records_replayed, 4);
    assert_eq!(
        take_received(),
        [&samples[0][1..3], &samples[1][2..4]].concat()
    );

    let mixed = request
        .clone()
        .with_offsets(Some(4), None)
        .unwrap()
        .with_timestamps(None, Some(at(5500)))
        .unwrap();
    let mixed = replay_topic(&client, &live, &mixed, &endpoint)
        .await
        .unwrap();
    assert_eq!(windows(&mixed), [(0, 4, 5, 1), (1, 4, 5, 1), (2, 0, 0, 0)]);
    assert_eq!(mixed.records_replayed, 2);
    assert_eq!(
        take_received(),
        [&samples[0][4..5], &samples[1][4..5]].concat()
    );

    let future = request
        .with_timestamps(Some(at(7000)), Some(at(3000)))
        .unwrap();
    let empty = replay_topic(&client, &live, &future, &endpoint)
        .await
        .unwrap();
    assert_eq!(windows(&empty), [(0, 5, 3, 0), (1, 6, 4, 0), (2, 0, 0, 0)]);
    assert_eq!(empty.records_replayed, 0);
    assert!(take_received().is_empty());

    let single = ReplayRequest::new(topic.clone(), 1)
        .unwrap()
        .with_timestamps(Some(at(1100)), Some(at(3000)))
        .unwrap();
    let single = replay(&client, &live, &single, &endpoint).await.unwrap();
    assert_eq!(
        (
            single.partition,
            single.start,
            single.end,
            single.records_replayed
        ),
        (1, 3, 4, 1)
    );
    assert_eq!(take_received(), samples[1][3..4]);
    let after = live_offsets(&group, &topic).await;
    assert_eq!(after, before);
    println!(
        "sdk_kafka_createtime_base_ms={broker_time} envelope_time_ms={} timestamps=[+1000,+3000) windows={:?} mixed_end=+5500 windows={:?} no_match_start=+7000 windows={:?} single=[3,4) live_before={before:?} live_after={after:?}",
        envelope_time.timestamp_millis(),
        windows(&matched),
        windows(&mixed),
        windows(&empty),
    );

    receiver.shutdown().await.unwrap();
    drop(producer);
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
