use std::time::{Duration, Instant};

use raddle::wire::Envelope;
use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, Error, Limits, Membership, Publisher,
    Receiver, Record, Settlement, Topic, TopicSpec,
};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use uuid::Uuid;

use super::{config, name, next, route, settings};

pub(super) async fn committed(group: &str, topic: &Topic, partition: i32) -> Option<i64> {
    committed_with(config(), group, topic, partition).await
}

pub(super) async fn committed_with(
    mut config: rdkafka::ClientConfig,
    group: &str,
    topic: &Topic,
    partition: i32,
) -> Option<i64> {
    config
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false");
    let topic = topic.as_str().to_owned();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = config.create().unwrap();
        let mut offsets = TopicPartitionList::new();
        offsets.add_partition(&topic, partition);
        let result = consumer
            .committed_offsets(offsets, Duration::from_secs(10))
            .unwrap();
        let entry = result.find_partition(&topic, partition).unwrap();
        entry.error().unwrap();
        match entry.offset() {
            Offset::Offset(offset) => Some(offset),
            Offset::Invalid => None,
            unexpected => panic!("unexpected committed position {unexpected:?}"),
        }
    })
    .await
    .unwrap()
}

fn subscription(group: &str, topic: &Topic, strategy: CommitStrategy) -> ConsumerSettings {
    ConsumerSettings::try_new(
        group,
        vec![topic.clone()],
        Membership::Classic,
        None,
        strategy,
    )
    .unwrap()
    .from_beginning()
}

fn bounded(capacity: usize) -> ClientSettings {
    ClientSettings::try_new(
        config(),
        Limits {
            max_pending: capacity,
            deadline: Duration::from_secs(20),
            ..Default::default()
        },
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn inbound_tombstone_is_distinct_and_blocks_unfinished_partition_progress() {
    let topic = name("inbound-tombstone");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let producer: FutureProducer = config().create().unwrap();
    let key = [0, 255, 7];
    let ordinary = Envelope::encode(&super::Input(42))
        .unwrap()
        .to_vec()
        .unwrap();
    let payloads: [Option<&[u8]>; 4] = [None, Some(b""), Some(b"null"), Some(&ordinary)];
    let mut offsets = Vec::new();
    for payload in payloads {
        let record = FutureRecord::<[u8], [u8]>::to(topic.as_str())
            .partition(0)
            .key(&key);
        let record = match payload {
            Some(bytes) => record.payload(bytes),
            None => record,
        };
        let confirmed = producer
            .send(record, Duration::from_secs(10))
            .await
            .unwrap();
        assert_eq!(confirmed.partition, 0);
        offsets.push(confirmed.offset);
    }
    assert!(offsets.windows(2).all(|pair| pair[1] == pair[0] + 1));

    let group = format!("raddle-inbound-tombstone-{}", Uuid::new_v4());
    let configured = || subscription(&group, &topic, CommitStrategy::PerMessage);
    let mut receiver = Receiver::connect(settings(), configured()).await.unwrap();
    let records = [
        next(&mut receiver).await,
        next(&mut receiver).await,
        next(&mut receiver).await,
        next(&mut receiver).await,
    ];
    for ((record, payload), offset) in records.iter().zip(payloads).zip(&offsets) {
        record.validate().unwrap();
        let message = record.message();
        assert_eq!((message.partition(), message.offset()), (0, *offset));
        assert_eq!(message.key(), Some(key.as_slice()));
        assert_eq!(message.payload(), payload);
    }

    for record in &records[1..] {
        assert_eq!(
            receiver.complete(record).await.unwrap(),
            Settlement::Deferred
        );
    }
    receiver.flush().await.unwrap();
    assert_eq!(receiver.pending(), 4);
    assert_eq!(committed(&group, &topic, 0).await, None);
    assert_eq!(
        receiver.complete(&records[0]).await.unwrap(),
        Settlement::Committed
    );
    let resumed_offset = offsets[3] + 1;
    assert_eq!(receiver.pending(), 0);
    assert_eq!(committed(&group, &topic, 0).await, Some(resumed_offset));
    receiver.shutdown().await.unwrap();

    let confirmed = producer
        .send(
            FutureRecord::to(topic.as_str())
                .partition(0)
                .key(&key)
                .payload(b"after-commit"),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    assert_eq!(confirmed.offset, resumed_offset);
    let mut successor = Receiver::connect(settings(), configured()).await.unwrap();
    let resumed = next(&mut successor).await;
    assert_eq!(resumed.message().offset(), resumed_offset);
    assert_eq!(
        resumed.message().payload(),
        Some(b"after-commit".as_slice())
    );
    assert_eq!(
        successor.complete(&resumed).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(resumed_offset + 1));
    successor.shutdown().await.unwrap();

    drop(producer);
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "inbound_values=[keyed_null,empty_bytes,json_null_bytes,ordinary_envelope]; offsets={offsets:?}; held_tombstone_group_offset=None; after_explicit_completion={resumed_offset}; successor_offset={resumed_offset}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn all_strategies_preserve_incomplete_barriers_and_flush_gracefully_below_threshold() {
    for strategy in [
        CommitStrategy::StoreThenAutoFlush(Duration::from_millis(100)),
        CommitStrategy::PerMessage,
        CommitStrategy::BatchCount(2),
        CommitStrategy::Interval(Duration::from_secs(1)),
    ] {
        let topic = name("four-strategies");
        let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
        let admin = Admin::connect(&settings()).await.unwrap();
        admin.declare(&specs).await.unwrap();
        let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
        for value in [b"first".as_slice(), b"middle", b"last", b"tail"] {
            publisher
                .publish_record("input", Record::value(None, value, &[]))
                .await
                .unwrap();
        }
        let group = format!("raddle-strategy-{}", Uuid::new_v4());
        let mut receiver = Receiver::connect(bounded(3), subscription(&group, &topic, strategy))
            .await
            .unwrap();
        let first = next(&mut receiver).await;
        let middle = next(&mut receiver).await;
        let last = next(&mut receiver).await;
        for _ in 0..3 {
            assert!(matches!(receiver.receive().await, Err(Error::Capacity)));
            assert_eq!(receiver.pending(), 3);
        }
        assert_eq!(
            receiver.complete(&last).await.unwrap(),
            Settlement::Deferred
        );
        assert_eq!(committed(&group, &topic, 0).await, None);
        let settlement = receiver.complete(&first).await.unwrap();
        if matches!(strategy, CommitStrategy::StoreThenAutoFlush(_)) {
            assert_eq!(settlement, Settlement::Stored);
            let deadline = Instant::now() + Duration::from_secs(10);
            while committed(&group, &topic, 0).await != Some(1) {
                assert!(
                    Instant::now() < deadline,
                    "auto-commit never flushed the safe stored prefix"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            // The SDK's later uncorrelated callback is not evidence for this
            // receiver's generation. A repeat stays conservatively Stored.
            assert_eq!(receiver.complete(&first).await.unwrap(), Settlement::Stored);
        }
        receiver.flush().await.unwrap();
        assert_eq!(committed(&group, &topic, 0).await, Some(1));
        receiver.complete(&middle).await.unwrap();
        receiver.flush().await.unwrap();
        assert_eq!(committed(&group, &topic, 0).await, Some(3));
        let tail = next(&mut receiver).await;
        assert_eq!(tail.message().payload(), Some(b"tail".as_slice()));
        let outcome = receiver.complete(&tail).await.unwrap();
        if matches!(strategy, CommitStrategy::BatchCount(_)) {
            assert_eq!(outcome, Settlement::Deferred);
            assert_eq!(committed(&group, &topic, 0).await, Some(3));
        }
        receiver.shutdown().await.unwrap();
        assert_eq!(committed(&group, &topic, 0).await, Some(4));
        publisher
            .publish_record("input", Record::value(None, b"restart", &[]))
            .await
            .unwrap();
        let mut restarted = Receiver::connect(bounded(3), subscription(&group, &topic, strategy))
            .await
            .unwrap();
        let fresh = next(&mut restarted).await;
        assert_eq!(fresh.message().payload(), Some(b"restart".as_slice()));
        restarted.complete(&fresh).await.unwrap();
        restarted.shutdown().await.unwrap();
        publisher.shutdown().await.unwrap();
        admin.delete_managed(&specs).await.unwrap();
        admin.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn oversized_count_threshold_flushes_at_full_admission_without_deadlock() {
    let topic = name("capacity-flush");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    for value in [b"one".as_slice(), b"two", b"three"] {
        publisher
            .publish_record("input", Record::value(None, value, &[]))
            .await
            .unwrap();
    }
    let group = format!("raddle-capacity-{}", Uuid::new_v4());
    let mut receiver = Receiver::connect(
        bounded(2),
        subscription(&group, &topic, CommitStrategy::BatchCount(1000)),
    )
    .await
    .unwrap();
    let first = next(&mut receiver).await;
    let last = next(&mut receiver).await;
    assert_eq!(
        receiver.complete(&last).await.unwrap(),
        Settlement::Deferred
    );
    assert_eq!(
        receiver.complete(&first).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(receiver.pending(), 0);
    assert_eq!(committed(&group, &topic, 0).await, Some(2));
    let tail = next(&mut receiver).await;
    assert_eq!(
        receiver.complete(&tail).await.unwrap(),
        Settlement::Deferred
    );
    receiver.shutdown().await.unwrap();
    assert_eq!(committed(&group, &topic, 0).await, Some(3));
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn polling_at_capacity_keeps_custody_but_max_poll_loss_fences_old_receipts() {
    const MAX_POLL: Duration = Duration::from_secs(8);
    let topic = name("capacity-max-poll");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    for body in [b"committed".as_slice(), b"held", b"deferred"] {
        publisher
            .publish_record("input", Record::value(None, body, &[]))
            .await
            .unwrap();
    }

    let group = format!("raddle-max-poll-{}", Uuid::new_v4());
    let subscription = || subscription(&group, &topic, CommitStrategy::PerMessage);
    let mut native = config();
    native
        .set("max.poll.interval.ms", MAX_POLL.as_millis().to_string())
        .set("session.timeout.ms", "6000")
        .set("heartbeat.interval.ms", "1000");
    let limits = Limits {
        max_pending: 2,
        deadline: Duration::from_secs(20),
        ..Default::default()
    };
    let mut receiver = Receiver::connect(
        ClientSettings::try_new(native, limits).unwrap(),
        subscription(),
    )
    .await
    .unwrap();
    let predecessor = next(&mut receiver).await;
    assert_eq!(
        predecessor.message().payload(),
        Some(b"committed".as_slice())
    );
    assert_eq!(
        receiver.complete(&predecessor).await.unwrap(),
        Settlement::Committed
    );
    let held = next(&mut receiver).await;
    let deferred = next(&mut receiver).await;
    assert_eq!(held.message().payload(), Some(b"held".as_slice()));
    assert_eq!(deferred.message().payload(), Some(b"deferred".as_slice()));
    assert_eq!(
        receiver.complete(&deferred).await.unwrap(),
        Settlement::Deferred
    );
    assert!(matches!(receiver.receive().await, Err(Error::Capacity)));
    publisher
        .publish_record("input", Record::value(None, b"past-capacity", &[]))
        .await
        .unwrap();

    // Keep polling the assigned consumer at its admission limit. This is
    // longer than its max-poll interval, but it must neither admit the tail
    // nor give up the two held receipts.
    let active_until = Instant::now() + MAX_POLL + Duration::from_millis(500);
    while Instant::now() < active_until {
        assert!(matches!(receiver.receive().await, Err(Error::Capacity)));
        assert_eq!(receiver.pending(), 2);
    }
    assert_eq!(
        receiver.complete(&deferred).await.unwrap(),
        Settlement::Deferred
    );
    let watermark = committed(&group, &topic, 0).await;
    assert_eq!(watermark, Some(held.message().offset()));

    // This is the deliberate failure, rather than a static duplicate or a
    // separate consumer joining the group. Observe the local fence before
    // opening a replacement, so its join cannot account for the loss.
    tokio::time::sleep(MAX_POLL + Duration::from_secs(2)).await;
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            match receiver.receive().await {
                Err(Error::ReceiverFenced) => break,
                Err(Error::Capacity) | Ok(None) => {}
                Ok(Some(_)) => panic!("receiver admitted a delivery after max-poll expiry"),
                Err(error) => panic!("expected max-poll fence, got {error}"),
            }
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        receiver.complete(&held).await,
        Err(Error::ReceiverFenced)
    ));
    assert!(matches!(
        receiver.complete(&deferred).await,
        Err(Error::ReceiverFenced)
    ));
    assert_eq!(committed(&group, &topic, 0).await, watermark);
    assert!(matches!(
        receiver.shutdown().await,
        Err(Error::ReceiverFenced)
    ));

    let mut replacement = Receiver::connect(bounded(2), subscription()).await.unwrap();
    for (body, offset) in [
        (b"held".as_slice(), held.message().offset()),
        (b"deferred".as_slice(), deferred.message().offset()),
        (b"past-capacity".as_slice(), deferred.message().offset() + 1),
    ] {
        let recovered = next(&mut replacement).await;
        assert_eq!(recovered.message().offset(), offset);
        assert_eq!(recovered.message().payload(), Some(body));
        assert_eq!(
            replacement.complete(&recovered).await.unwrap(),
            Settlement::Committed
        );
    }
    assert_eq!(
        committed(&group, &topic, 0).await,
        Some(deferred.message().offset() + 2)
    );
    replacement.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "full receiver polled beyond max.poll without extra admission; stopping polls fenced both old receipts and preserved the broker watermark; a replacement saw both exact originals before the later tail"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn elapsed_interval_flushes_an_idle_tail_through_regular_caller_polls() {
    let topic = name("idle-flush");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    for value in [b"reset-clock".as_slice(), b"idle-tail"] {
        publisher
            .publish_record("input", Record::value(None, value, &[]))
            .await
            .unwrap();
    }
    let group = format!("raddle-idle-{}", Uuid::new_v4());
    let mut receiver = Receiver::connect(
        bounded(3),
        subscription(
            &group,
            &topic,
            CommitStrategy::Interval(Duration::from_secs(2)),
        ),
    )
    .await
    .unwrap();
    let first = next(&mut receiver).await;
    let tail = next(&mut receiver).await;
    receiver.complete(&first).await.unwrap();
    receiver.flush().await.unwrap();
    // Include the broker probe in elapsed time, rather than assuming that RPC
    // stays fast on a shared, heavily loaded qualification host.
    let start = Instant::now();
    assert_eq!(
        receiver.complete(&tail).await.unwrap(),
        Settlement::Deferred
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(1));
    let deadline = start + Duration::from_secs(10);
    while receiver.pending() != 0 {
        assert!(receiver.receive().await.unwrap().is_none());
        assert!(Instant::now() < deadline, "idle tail did not flush");
    }
    assert!(start.elapsed() >= Duration::from_secs(1));
    assert_eq!(committed(&group, &topic, 0).await, Some(2));
    assert_eq!(
        receiver.complete(&tail).await.unwrap(),
        Settlement::Committed
    );
    receiver.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn count_flush_confirms_other_partition_without_crossing_a_blocked_prefix() {
    let topic = name("independent-prefix");
    let specs = [TopicSpec::managed(topic.clone(), 2, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let producer: FutureProducer = config().create().unwrap();
    for (partition, payload) in [
        (0, b"blocked".as_slice()),
        (0, b"later"),
        (1, b"independent"),
    ] {
        producer
            .send(
                FutureRecord::<(), [u8]>::to(topic.as_str())
                    .partition(partition)
                    .payload(payload),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    let group = format!("raddle-independent-{}", Uuid::new_v4());
    let mut receiver = Receiver::connect(
        bounded(4),
        subscription(&group, &topic, CommitStrategy::BatchCount(2)),
    )
    .await
    .unwrap();
    let records = [
        next(&mut receiver).await,
        next(&mut receiver).await,
        next(&mut receiver).await,
    ];
    let blocked = records
        .iter()
        .find(|record| record.message().partition() == 0 && record.message().offset() == 0)
        .unwrap();
    let later = records
        .iter()
        .find(|record| record.message().partition() == 0 && record.message().offset() == 1)
        .unwrap();
    let independent = records
        .iter()
        .find(|record| record.message().partition() == 1)
        .unwrap();
    assert_eq!(
        receiver.complete(later).await.unwrap(),
        Settlement::Deferred
    );
    // Repeating a completion must not make the count threshold fire early.
    assert_eq!(
        receiver.complete(later).await.unwrap(),
        Settlement::Deferred
    );
    assert_eq!(
        receiver.complete(independent).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(committed(&group, &topic, 0).await, None);
    assert_eq!(committed(&group, &topic, 1).await, Some(1));
    assert_eq!(receiver.pending(), 2);
    assert_eq!(
        receiver.complete(blocked).await.unwrap(),
        Settlement::Deferred
    );
    receiver.flush().await.unwrap();
    assert_eq!(committed(&group, &topic, 0).await, Some(2));
    assert_eq!(receiver.pending(), 0);
    receiver.shutdown().await.unwrap();
    tokio::task::spawn_blocking(move || drop(producer))
        .await
        .unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn count_threshold_counts_new_completions_not_retained_completed_records() {
    let topic = name("completion-count");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    for payload in [b"zero".as_slice(), b"one", b"two", b"three"] {
        publisher
            .publish_record("input", Record::value(None, payload, &[]))
            .await
            .unwrap();
    }
    let group = format!("raddle-count-reset-{}", Uuid::new_v4());
    let mut receiver = Receiver::connect(
        bounded(8),
        subscription(&group, &topic, CommitStrategy::BatchCount(3)),
    )
    .await
    .unwrap();
    let records = [
        next(&mut receiver).await,
        next(&mut receiver).await,
        next(&mut receiver).await,
        next(&mut receiver).await,
    ];
    for index in [0, 2, 3] {
        assert_eq!(
            receiver.complete(&records[index]).await.unwrap(),
            Settlement::Deferred
        );
    }
    assert_eq!(committed(&group, &topic, 0).await, Some(1));
    assert_eq!(receiver.pending(), 3);
    // Two retained completions were already counted in the preceding flush.
    // This is only one new completion, so it must wait for explicit/tail flush.
    assert_eq!(
        receiver.complete(&records[1]).await.unwrap(),
        Settlement::Deferred
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(1));
    receiver.flush().await.unwrap();
    assert_eq!(committed(&group, &topic, 0).await, Some(4));
    assert_eq!(receiver.pending(), 0);
    receiver.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
