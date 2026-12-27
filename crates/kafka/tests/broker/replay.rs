use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::Envelope;
use raddle_kafka::{
    Admin, CommitStrategy, ConsumerSettings, Membership, Publisher, Receiver, ReplayRequest,
    Settlement, TopicSpec, replay,
};
use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use rdkafka::message::Message;
use tokio::sync::Notify;
use tokio::time::timeout;
use uuid::Uuid;

use super::{Input, custody::committed, name, next, route, settings};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn replay_dispatches_only_the_fixed_partition_window_without_moving_live_offsets() {
    let topic = name("replay");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let client = settings();
    let admin = Admin::connect(&client).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    let group = format!("raddle-live-{}", Uuid::new_v4());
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

    let captured = Arc::new(Mutex::new(Vec::new()));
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
    bus.local("orders-listener", queue.clone()).unwrap();
    bus.local("other-route", queue).unwrap();
    bus.route::<Input>("other-route").unwrap();
    bus.handle::<Input, _, _>("other-route", |_, _| async {
        panic!("replay must use the configured receiving endpoint");
    })
    .unwrap();
    bus.handle::<Input, _, _>("orders-listener", {
        let (captured, hold, entered, resume) = (
            captured.clone(),
            hold.clone(),
            entered.clone(),
            resume.clone(),
        );
        move |input, context| {
            let (captured, hold, entered, resume) = (
                captured.clone(),
                hold.clone(),
                entered.clone(),
                resume.clone(),
            );
            async move {
                assert_eq!(context.origin().source(), "configured-kafka-listener");
                assert_eq!(context.origin().tenant(), "fixture-tenant");
                assert!(context.bus().is_some());
                captured.lock().unwrap().push((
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
            "orders-listener",
            TrustedOrigin::authenticated("fixture-tenant", "configured-kafka-listener", None)
                .unwrap(),
        )
        .unwrap();
    let snapshot = ReplayRequest::new(topic.clone(), 0).unwrap();
    let empty = replay(&client, &live, &snapshot, &endpoint).await.unwrap();
    assert_eq!((empty.start, empty.end, empty.records_replayed), (0, 0, 0));

    let mut expected = Vec::new();
    for index in 0..6 {
        let envelope = Envelope::encode(&Input(index))
            .unwrap()
            .with_header("tenant".into(), "untrusted-wire-value".into())
            .unwrap();
        let receipt = publisher
            .publish_keyed("input", &envelope, Some(b"orders"))
            .await
            .unwrap();
        assert_eq!((receipt.partition, receipt.offset), (0, i64::from(index)));
        expected.push((index, envelope.id(), envelope.to_vec().unwrap()));
    }

    let mut receiver = Receiver::connect(settings(), subscription()).await.unwrap();
    let first = next(&mut receiver).await;
    assert_eq!(first.message().offset(), 0);
    assert_eq!(
        receiver.complete(&first).await.unwrap(),
        Settlement::Committed
    );
    let before = committed(&group, &topic, 0).await;
    assert_eq!(before, Some(1));

    // Reusing even the exact live group name must not read or advance its offset.
    let range = ReplayRequest::new(topic.clone(), 0)
        .unwrap()
        .with_offsets(Some(2), Some(5))
        .unwrap()
        .with_group_id(&group)
        .unwrap();
    let report = replay(&client, &live, &range, &endpoint).await.unwrap();
    assert_eq!(
        (
            report.partition,
            report.start,
            report.end,
            report.records_replayed
        ),
        (0, 2, 5, 3)
    );
    assert_eq!(&*captured.lock().unwrap(), &expected[2..5]);
    captured.lock().unwrap().clear();
    let after_range = committed(&group, &topic, 0).await;
    assert_eq!(after_range, before);

    hold.store(true, Ordering::Release);
    let append = async {
        timeout(Duration::from_secs(15), entered.notified())
            .await
            .unwrap();
        let later = Envelope::encode(&Input(6)).unwrap();
        let receipt = publisher
            .publish_keyed("input", &later, None)
            .await
            .unwrap();
        assert_eq!((receipt.partition, receipt.offset), (0, 6));
        resume.notify_one();
        receipt.offset
    };
    let (report, appended) = tokio::join!(replay(&client, &live, &snapshot, &endpoint), append);
    let report = report.unwrap();
    assert_eq!(
        (report.start, report.end, report.records_replayed),
        (0, 6, 6)
    );
    assert_eq!(&*captured.lock().unwrap(), &expected);
    let after_snapshot = committed(&group, &topic, 0).await;
    assert_eq!(after_snapshot, before);
    println!(
        "partition=0 explicit=[2,5) records=3 snapshot=[0,6) records=6 appended_offset={appended} live_committed_before={before:?} after_explicit={after_range:?} after_snapshot={after_snapshot:?}"
    );

    receiver.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
