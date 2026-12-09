use std::sync::{Arc, Mutex};

use raddle::RuntimeBuilder;
use raddle::wire::Envelope;
use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConsumerSettings, Limits, Membership, Publisher,
    Receiver, ReplayCommand, ReplayCommandError, ReplayTarget, Settlement, Topic,
    TopicReplayRequest, TopicSpec,
};
use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use rdkafka::config::ClientConfig;
use rdkafka::message::Message;
use uuid::Uuid;

use super::{Input, custody::committed, name, next, route, settings};

#[test]
fn replay_group_precedence_is_visible_in_the_native_configuration() {
    let mut native = ClientConfig::new();
    native
        .set("bootstrap.servers", "127.0.0.1:1")
        .set("security.protocol", "plaintext")
        .set("enable.auto.commit", "true")
        .set("enable.auto.offset.store", "true");
    let service_client = ClientSettings::try_new(native.clone(), Limits::default()).unwrap();
    native.set("group.id", "transport-acl");
    let transport_client = ClientSettings::try_new(native, Limits::default()).unwrap();
    let topic = Topic::try_new("events").unwrap();
    let ordinary = ConsumerSettings::try_new(
        "listener-acl",
        vec![Topic::try_new("second").unwrap(), topic.clone()],
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap();
    let tail =
        ConsumerSettings::tail_from_latest("service-acl", topic.clone(), Membership::Classic)
            .unwrap();
    let tail_config = tail.native_config(&transport_client).unwrap();
    let ephemeral = tail_config.get("group.id").unwrap();
    assert!(ephemeral.starts_with("service-acl-hot-tail-"));
    let request = TopicReplayRequest::new(topic);
    for (live, client, expected) in [
        (&ordinary, &transport_client, "listener-acl"),
        (&tail, &transport_client, "transport-acl"),
        (&tail, &service_client, "service-acl"),
    ] {
        let resolved = request.native_config(client, live).unwrap();
        let group = resolved.get("group.id").unwrap();
        let suffix = group
            .strip_prefix(expected)
            .unwrap()
            .strip_prefix("-replay-")
            .unwrap();
        assert!(Uuid::parse_str(suffix).is_ok());
        assert!(!group.contains(ephemeral));
        assert_ne!(
            request.native_config(client, live).unwrap().get("group.id"),
            Some(group)
        );
        assert_eq!(resolved.get("enable.auto.commit"), Some("false"));
        assert_eq!(resolved.get("enable.auto.offset.store"), Some("false"));
        assert_eq!(resolved.get("auto.offset.reset"), Some("error"));
        println!("prefix={expected} resolved={group} auto_commit=false auto_store=false");
    }
    let literal = request.with_group_id("literal-authorized-id").unwrap();
    let resolved = literal.native_config(&transport_client, &tail).unwrap();
    assert_eq!(resolved.get("group.id"), Some("literal-authorized-id"));
    assert_eq!(resolved.get("enable.auto.commit"), Some("false"));
    assert_eq!(resolved.get("enable.auto.offset.store"), Some("false"));
    println!("explicit=literal-authorized-id tail_group={ephemeral}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires owned Kafka 4 through RADDLE_KAFKA_TEST_BROKERS"]
async fn application_replay_command_dispatches_registered_window() {
    let topic = name("replay-command");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let client = settings();
    let admin = Admin::connect(&client).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    let mut originals = Vec::new();
    for value in [40, 51, 62, 73] {
        let envelope = Envelope::encode(&Input(value)).unwrap();
        let receipt = publisher
            .publish_keyed("input", &envelope, None)
            .await
            .unwrap();
        assert_eq!(receipt.partition, 0);
        assert_eq!(receipt.offset, i64::try_from(originals.len()).unwrap());
        originals.push((value, envelope.id(), envelope.to_vec().unwrap()));
    }

    let group = format!("raddle-command-live-{}", Uuid::new_v4());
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
    let record = next(&mut receiver).await;
    assert_eq!(record.message().offset(), 0);
    assert_eq!(
        receiver.complete(&record).await.unwrap(),
        Settlement::Committed
    );
    let before = committed(&group, &topic, 0).await;
    assert_eq!(before, Some(1));

    let handled = Arc::new(Mutex::new(Vec::new()));
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    bus.local("application-listener", queue).unwrap();
    bus.handle::<Input, _, _>("application-listener", {
        let handled = handled.clone();
        move |input, context| {
            let handled = handled.clone();
            async move {
                assert_eq!(context.origin().tenant(), "fixture-tenant");
                let envelope = context.envelope();
                handled
                    .lock()
                    .unwrap()
                    .push((input.0, envelope.id(), envelope.to_vec().unwrap()));
                Ok(())
            }
        }
    })
    .unwrap();
    let endpoint = bus
        .build()
        .receiving_endpoint(
            "application-listener",
            TrustedOrigin::authenticated("fixture-tenant", "application-listener", None).unwrap(),
        )
        .unwrap();
    let resolve = |broker: Option<&str>, requested: &Topic| {
        (matches!(broker, None | Some("archive")) && requested == &topic).then_some(ReplayTarget {
            client: &client,
            subscription: &live,
            endpoint: &endpoint,
        })
    };
    // This is the application's normal subcommand branch: parse args, resolve
    // its configured endpoint, and await the same registered dispatch.
    let command = ReplayCommand::parse([
        topic.as_str(),
        "--broker",
        "archive",
        "--partitions",
        "0",
        "--from-offset",
        "1",
        "--to-offset",
        "3",
        "--group-id",
        &group,
    ])
    .unwrap();
    let report = command.run(resolve).await.unwrap();
    assert_eq!(report.records_replayed, 2);
    let partition = &report.partitions[0];
    assert_eq!(
        (
            partition.partition,
            partition.start,
            partition.end,
            partition.records_replayed
        ),
        (0, 1, 3, 2)
    );
    assert_eq!(&*handled.lock().unwrap(), &originals[1..3]);

    let invalid = ReplayCommand::parse([topic.as_str(), "--from-offset", "3", "--to-offset", "1"])
        .unwrap_err();
    assert!(matches!(
        invalid,
        ReplayCommandError::Usage("invalid offset range")
    ));
    assert!(
        ReplayCommand::parse([
            topic.as_str(),
            "--from-offset",
            "0",
            "--from-timestamp",
            "2026-11-06T00:00:00Z",
        ])
        .is_err()
    );
    let unregistered = ReplayCommand::parse([topic.as_str(), "--broker", "unknown"])
        .unwrap()
        .run(resolve)
        .await
        .unwrap_err();
    assert!(matches!(
        unregistered,
        ReplayCommandError::UnregisteredTarget
    ));
    assert_eq!(&*handled.lock().unwrap(), &originals[1..3]);
    let after = committed(&group, &topic, 0).await;
    assert_eq!(after, before);
    println!(
        "command_broker=archive window=[1,3) admitted={} originals=[51,62] rejected_range={invalid} unknown_broker={unregistered} live_before={before:?} live_after={after:?}",
        report.records_replayed,
    );
    receiver.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}
