use std::time::Duration;

use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, Limits, Membership, Observer,
    ObserverSettings, Publisher, Receiver, Record, Settlement, Topic, TopicSpec,
};
use rdkafka::message::Message;
use tokio::time::timeout;
use uuid::Uuid;

use super::{config, custody::committed, name, next, route, settings};

const WAIT: Duration = Duration::from_secs(30);

async fn publish(publisher: &Publisher, value: u8) {
    let receipt = publisher
        .publish_record("input", Record::value(None, &[value], &[]))
        .await
        .unwrap();
    assert_eq!((receipt.partition, receipt.offset), (0, i64::from(value)));
}

fn automatic_client() -> ClientSettings {
    let mut native = config();
    native
        .set("enable.auto.commit", "true")
        .set("auto.commit.interval.ms", "100");
    ClientSettings::try_new(native, Limits::default()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn automatic_advances_while_an_unfinished_safe_receiver_does_not() {
    let topic = name("automatic");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    publish(&publisher, 0).await;
    let safe_group = format!("safe-{}", Uuid::new_v4());
    let automatic_group = format!("automatic-{}", Uuid::new_v4());
    let safe = ConsumerSettings::try_new(
        &safe_group,
        vec![topic.clone()],
        Membership::Classic,
        None,
        CommitStrategy::StoreThenAutoFlush(Duration::from_millis(100)),
    )
    .unwrap()
    .from_beginning();
    let mut client = config();
    client
        .set("enable.auto.commit", "true")
        .set("enable.auto.offset.store", "false");
    let mut receiver = Receiver::connect(
        ClientSettings::try_new(client, Limits::default()).unwrap(),
        safe,
    )
    .await
    .unwrap();
    let unfinished = next(&mut receiver).await;
    let automatic = ObserverSettings::automatic(
        &automatic_group,
        vec![topic.clone()],
        Membership::Classic,
        None,
    )
    .unwrap()
    .from_beginning();
    let mut observer = Observer::connect(automatic_client(), automatic)
        .await
        .unwrap();
    let held = timeout(WAIT, observer.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    timeout(WAIT, async {
        while committed(&automatic_group, &topic, 0).await != Some(1) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(held.offset(), 0);
    assert_eq!(held.payload(), unfinished.message().payload());
    assert_eq!(committed(&safe_group, &topic, 0).await, None);
    assert_eq!(
        receiver.complete(&unfinished).await.unwrap(),
        Settlement::Stored
    );
    receiver.shutdown().await.unwrap();
    assert_eq!(committed(&safe_group, &topic, 0).await, Some(1));
    observer.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}

async fn tail(topic: &Topic, durable: &str) -> (Observer, String) {
    let mut native = config();
    native
        .set("group.id", durable)
        .set("enable.partition.eof", "true")
        .set("topic.auto.offset.reset", "earliest")
        .set("enable.auto.commit", "true")
        .set("enable.auto.offset.store", "true")
        .set("auto.commit.interval.ms", "100");
    let client = ClientSettings::try_new(native, Limits::default()).unwrap();
    let subscription =
        ObserverSettings::uncommitted_tail("dashboard", topic.clone(), Membership::Classic)
            .unwrap();
    let group = subscription
        .resolve(&client)
        .unwrap()
        .native()
        .get("group.id")
        .unwrap()
        .to_owned();
    assert_ne!(group, durable);
    let mut observer = Observer::connect(client, subscription).await.unwrap();
    // A partition EOF on this one-partition topic proves the initial fetch
    // reached the tail without delivering backlog. Subscription alone cannot.
    assert!(
        timeout(WAIT, observer.receive())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    (observer, group)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn uncommitted_tail_broadcasts_and_restarts_without_leaving_positions() {
    let topic = name("uncommitted");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    publish(&publisher, 0).await;
    publish(&publisher, 1).await;
    let durable = format!("durable-{}", Uuid::new_v4());
    let subscription = ConsumerSettings::try_new(
        &durable,
        vec![topic.clone()],
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap()
    .from_beginning();
    let mut receiver = Receiver::connect(settings(), subscription).await.unwrap();
    let record = next(&mut receiver).await;
    assert_eq!(
        receiver.complete(&record).await.unwrap(),
        Settlement::Committed
    );
    receiver.shutdown().await.unwrap();
    assert_eq!(committed(&durable, &topic, 0).await, Some(1));

    let ((mut a, first), (mut b, second)) =
        tokio::join!(tail(&topic, &durable), tail(&topic, &durable));
    assert_ne!(first, second);
    publish(&publisher, 2).await;
    for observer in [&mut a, &mut b] {
        let live = timeout(WAIT, observer.receive())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(live.offset(), 2);
        assert_eq!(live.payload(), Some(&[2][..]));
    }
    a.shutdown().await.unwrap();
    publish(&publisher, 3).await;
    let (mut restarted, third) = tail(&topic, &durable).await;
    assert_ne!(third, first);
    assert_ne!(third, second);
    assert_eq!(committed(&second, &topic, 0).await, None);
    publish(&publisher, 4).await;
    let live = timeout(WAIT, restarted.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(live.offset(), 4);
    b.shutdown().await.unwrap();
    restarted.shutdown().await.unwrap();
    for group in [first, second, third] {
        assert_eq!(committed(&group, &topic, 0).await, None);
    }
    assert_eq!(committed(&durable, &topic, 0).await, Some(1));
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
