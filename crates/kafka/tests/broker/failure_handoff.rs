use chrono::Utc;
use raddle_kafka::Failure;

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn failed_copy_leaves_the_offset_pending_and_confirmed_copy_is_never_repeated() {
    let source = name("handoff-source");
    let dead = name("handoff-dead");
    let missing = name("handoff-unprovisioned");
    let spec = [source.clone(), dead.clone()].map(|topic| TopicSpec::managed(topic, 1, 1).unwrap());
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&spec).await.unwrap();
    let producer = Publisher::connect(settings(), route(&source))
        .await
        .unwrap();
    let original = Envelope::encode(&Input(41)).unwrap();
    let data = original.to_vec().unwrap();
    let originals = [
        Header::try_new("tag", None).unwrap(),
        Header::try_new("tag", Some(Vec::new())).unwrap(),
        Header::try_new("exception-type", Some(b"foreign-claim".to_vec())).unwrap(),
    ];
    let key = b"\0\xff";
    producer
        .publish_record("input", Record::value(Some(key), &data, &originals))
        .await
        .unwrap();
    producer
        .publish_record("input", Record::value(None, b"neighbor", &[]))
        .await
        .unwrap();
    let group = format!("raddle-handoff-{}", Uuid::new_v4());
    let subscription = || {
        ConsumerSettings::try_new(
            &group,
            vec![source.clone()],
            Membership::Classic,
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let routes = || {
        BTreeMap::from([
            ("dead".into(), dead.clone()),
            ("missing".into(), missing.clone()),
        ])
    };
    let stack = "α".repeat(8500);
    let cause = Failure {
        exception_type: "FixtureError",
        message: "handler rejected the original",
        stack: &stack,
        failed_at: Utc::now(),
        attempts: 2,
    };

    let mut receiver = Receiver::connect_with_failure_routes(settings(), subscription(), routes())
        .await
        .unwrap();
    let mut failed = next(&mut receiver).await;
    assert_eq!(failed.message().payload(), Some(data.as_slice()));
    let offset = failed.message().offset();
    let partition = failed.message().partition();
    assert!(matches!(
        receiver
            .handoff_failure(&mut failed, "missing", cause)
            .await,
        Err(Error::MissingTopic | Error::Uncertain)
    ));
    let neighbor = next(&mut receiver).await;
    assert_eq!(neighbor.message().payload(), Some(b"neighbor".as_slice()));
    assert_eq!(
        receiver.complete(&neighbor).await.unwrap(),
        Settlement::Deferred
    );
    assert_eq!(receiver.pending(), 2);
    receiver.shutdown().await.unwrap();

    let mut resumed = Receiver::connect_with_failure_routes(settings(), subscription(), routes())
        .await
        .unwrap();
    assert_eq!(
        resumed.handoff_failure(&mut failed, "dead", cause).await,
        Err(Error::Stale)
    );
    let mut redelivery = next(&mut resumed).await;
    assert_eq!(redelivery.message().offset(), offset);
    assert_eq!(redelivery.message().partition(), partition);
    assert_eq!(redelivery.message().payload(), Some(data.as_slice()));
    let confirmed = resumed
        .handoff_failure(&mut redelivery, "dead", cause)
        .await
        .unwrap();
    assert_eq!(confirmed.settlement, Ok(Settlement::Committed));
    assert_eq!(
        resumed
            .handoff_failure(&mut redelivery, "dead", cause)
            .await
            .unwrap(),
        confirmed
    );
    let neighbor = next(&mut resumed).await;
    assert_eq!(neighbor.message().payload(), Some(b"neighbor".as_slice()));
    assert_eq!(
        resumed.complete(&neighbor).await.unwrap(),
        Settlement::Committed
    );
    resumed.shutdown().await.unwrap();
    producer.shutdown().await.unwrap();

    let independent: BaseConsumer = config()
        .set(
            "group.id",
            format!("fixture-dlq-observer-{}", Uuid::new_v4()),
        )
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut assigned = TopicPartitionList::new();
    assigned
        .add_partition_offset(dead.as_str(), 0, Offset::Beginning)
        .unwrap();
    independent.assign(&assigned).unwrap();
    let copied = independent.poll(Duration::from_secs(10)).unwrap().unwrap();
    assert_eq!(copied.offset(), confirmed.publication.offset);
    assert_eq!(copied.key(), Some(key.as_slice()));
    assert_eq!(copied.payload(), Some(data.as_slice()));
    let headers = copied.headers().unwrap();
    for (index, original) in originals.iter().enumerate() {
        let header = headers.get(index);
        assert_eq!(
            (header.key, header.value),
            (original.name(), original.value())
        );
    }
    let diagnostics: BTreeMap<_, _> = headers
        .iter()
        .skip(originals.len())
        .map(|header| {
            (
                header.key,
                std::str::from_utf8(header.value.unwrap()).unwrap(),
            )
        })
        .collect();
    assert_eq!(diagnostics["exception-type"], cause.exception_type);
    assert_eq!(diagnostics["exception-message"], cause.message);
    assert_eq!(diagnostics["exception-stack"], "α".repeat(8192));
    assert_eq!(
        diagnostics["failed-at"],
        cause.failed_at.timestamp_millis().to_string()
    );
    assert_eq!(diagnostics["original-destination"], source.as_str());
    assert_eq!(diagnostics["original-partition"], partition.to_string());
    assert_eq!(diagnostics["original-offset"], offset.to_string());
    assert_eq!(diagnostics["attempts"], "2");
    drop(copied);
    let (low, high) = independent
        .fetch_watermarks(dead.as_str(), 0, Duration::from_secs(10))
        .unwrap();
    assert_eq!((low, high), (0, 1), "exactly one confirmed DLQ record");
    drop(independent);
    admin.delete_managed(&spec).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "failed destination retained original offset; confirmed copy preserved bytes/key/headers, settled source once, and allowed neighbor progress"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn process_exit_after_confirm_redelivers_source_and_can_repeat_the_copy() {
    const CASE: &str =
        "failure_handoff::process_exit_after_confirm_redelivers_source_and_can_repeat_the_copy";
    const EXIT_AFTER_CONFIRM: i32 = 86;
    let bounded = || {
        let mut settings = config();
        settings.set("session.timeout.ms", "6000");
        settings.set("heartbeat.interval.ms", "1500");
        ClientSettings::try_new(
            settings,
            Limits {
                deadline: Duration::from_secs(20),
                ..Limits::default()
            },
        )
        .unwrap()
    };
    let subscribe = |group: &str, topic: &Topic, strategy| {
        ConsumerSettings::try_new(
            group,
            vec![topic.clone()],
            Membership::Classic,
            None,
            strategy,
        )
        .unwrap()
        .from_beginning()
    };
    let cause = || Failure {
        exception_type: "FixtureFailure",
        message: "process loss control",
        stack: "",
        failed_at: Utc::now(),
        attempts: 1,
    };
    if let Ok(group) = std::env::var("RADDLE_KAFKA_FIXTURE_CRASH_GROUP") {
        let source =
            Topic::try_new(std::env::var("RADDLE_KAFKA_FIXTURE_CRASH_SOURCE").unwrap()).unwrap();
        let dead =
            Topic::try_new(std::env::var("RADDLE_KAFKA_FIXTURE_CRASH_DLQ").unwrap()).unwrap();
        let mut receiver = Receiver::connect_with_failure_routes(
            bounded(),
            subscribe(&group, &source, CommitStrategy::BatchCount(10)),
            BTreeMap::from([("dead".into(), dead)]),
        )
        .await
        .unwrap();
        let mut original = next(&mut receiver).await;
        let report = receiver
            .handoff_failure(&mut original, "dead", cause())
            .await
            .unwrap();
        assert_eq!(report.settlement, Ok(Settlement::Deferred));
        assert_eq!(report.publication.offset, 0);
        // Bypass all Rust destructors and the receiver's graceful flush.
        std::process::exit(EXIT_AFTER_CONFIRM);
    }
    let source = name("crash-source");
    let dead = name("crash-dead");
    let specs =
        [source.clone(), dead.clone()].map(|topic| TopicSpec::managed(topic, 1, 1).unwrap());
    let admin = Admin::connect(&bounded()).await.unwrap();
    for outcome in admin.declare(&specs).await.unwrap() {
        assert_eq!(outcome.result, Ok(TopologyOutcome::Created));
    }
    let producer = Publisher::connect(bounded(), route(&source)).await.unwrap();
    let original = Envelope::encode(&Input(73)).unwrap().to_vec().unwrap();
    producer
        .publish_record("input", Record::value(Some(b"order-key"), &original, &[]))
        .await
        .unwrap();
    producer.shutdown().await.unwrap();

    let group = format!("raddle-crash-{}", Uuid::new_v4());
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", CASE, "--ignored", "--nocapture"])
        .env("RADDLE_KAFKA_FIXTURE_CRASH_GROUP", &group)
        .env("RADDLE_KAFKA_FIXTURE_CRASH_SOURCE", source.as_str())
        .env("RADDLE_KAFKA_FIXTURE_CRASH_DLQ", dead.as_str())
        .status()
        .unwrap();
    assert_eq!(child.code(), Some(EXIT_AFTER_CONFIRM));
    let inspector: BaseConsumer = config()
        .set("group.id", &group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .create()
        .unwrap();
    assert_eq!(
        inspector
            .fetch_watermarks(dead.as_str(), 0, Duration::from_secs(10))
            .unwrap(),
        (0, 1)
    );
    let mut offsets = TopicPartitionList::new();
    offsets.add_partition(source.as_str(), 0);
    let committed = inspector
        .committed_offsets(offsets.clone(), Duration::from_secs(10))
        .unwrap();
    assert_eq!(
        committed
            .find_partition(source.as_str(), 0)
            .unwrap()
            .offset(),
        Offset::Invalid
    );

    let mut resumed = Receiver::connect_with_failure_routes(
        bounded(),
        subscribe(&group, &source, CommitStrategy::PerMessage),
        BTreeMap::from([("dead".into(), dead.clone())]),
    )
    .await
    .unwrap();
    let mut original_again = next(&mut resumed).await;
    assert_eq!(original_again.message().offset(), 0);
    assert_eq!(
        original_again.message().payload(),
        Some(original.as_slice())
    );
    let report = resumed
        .handoff_failure(&mut original_again, "dead", cause())
        .await
        .unwrap();
    assert_eq!(report.settlement, Ok(Settlement::Committed));
    resumed.shutdown().await.unwrap();
    let committed = inspector
        .committed_offsets(offsets, Duration::from_secs(10))
        .unwrap();
    assert_eq!(
        committed
            .find_partition(source.as_str(), 0)
            .unwrap()
            .offset(),
        Offset::Offset(1)
    );
    assert_eq!(
        inspector
            .fetch_watermarks(dead.as_str(), 0, Duration::from_secs(10))
            .unwrap(),
        (0, 2)
    );
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(dead.as_str(), 0, Offset::Beginning)
        .unwrap();
    inspector.assign(&assignment).unwrap();
    for offset in [0, 1] {
        let copy = inspector.poll(Duration::from_secs(10)).unwrap().unwrap();
        assert_eq!(copy.offset(), offset);
        assert_eq!(copy.payload(), Some(original.as_slice()));
        assert_eq!(copy.key(), Some(b"order-key".as_slice()));
    }
    drop(inspector);
    for outcome in admin.delete_managed(&specs).await.unwrap() {
        assert_eq!(outcome.result, Ok(TopologyOutcome::Deleted));
    }
    admin.shutdown().await.unwrap();
    println!(
        "hard exit after confirmed copy left no source commit; replacement received the original and settled it after a second identical copy"
    );
}
