//! Broker-reported group type, not an inference from cooperative rebalance mode.

use std::process::Command;
use std::time::{Duration, Instant};

use raddle_kafka::{
    Admin, ClientSettings, CommitStrategy, ConfigurationWarning, ConsumerSettings, Error, Limits,
    Membership, Publisher, Receiver, Record, Settlement, TopicSpec, TopologyOutcome,
};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use uuid::Uuid;

use super::{config, custody::committed, name, next, route, settings};

async fn cli(script: &str, arguments: Vec<String>) -> String {
    let container = std::env::var("RADDLE_KAFKA_TEST_CONTAINER").unwrap();
    assert!(
        (12..=64).contains(&container.len())
            && container.bytes().all(|byte| byte.is_ascii_hexdigit())
    );
    let script = format!("/opt/kafka/bin/{script}");
    tokio::task::spawn_blocking(move || {
        // Bound the external diagnostic process, not the receiver's native Drop.
        let output = Command::new("timeout")
            .args([
                "60s",
                "docker",
                "exec",
                &container,
                &script,
                "--bootstrap-server",
                "localhost:9092",
            ])
            .args(arguments)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "Kafka CLI failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires owned Kafka 4 container via conformance/kafka/run.py"]
async fn classic_cooperative_and_kip848_join_with_broker_observed_group_types() {
    let topic = name("membership");
    let specs = [TopicSpec::managed(topic.clone(), 2, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let producer: FutureProducer = config().create().unwrap();
    for partition in 0..2 {
        producer
            .send(
                FutureRecord::<(), [u8]>::to(topic.as_str())
                    .partition(partition)
                    .payload(b"membership"),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    for (membership, group_type, assignor) in [
        (Membership::Classic, "Classic", "range"),
        (Membership::Cooperative, "Classic", "cooperative-sticky"),
        (Membership::Consumer, "Consumer", "uniform"),
    ] {
        let group = format!("raddle-membership-{}", Uuid::new_v4());
        let subscription = || {
            ConsumerSettings::try_new(
                &group,
                vec![topic.clone()],
                membership,
                None,
                CommitStrategy::PerMessage,
            )
            .unwrap()
            .from_beginning()
        };
        let mut first = Receiver::connect(settings(), subscription()).await.unwrap();
        let originals = [next(&mut first).await, next(&mut first).await];
        assert_ne!(
            originals[0].message().partition(),
            originals[1].message().partition()
        );
        let mut second = Receiver::connect(settings(), subscription()).await.unwrap();
        let mut newly_assigned = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(40);
        let moved = loop {
            if let Some(record) = first.receive().await.unwrap() {
                newly_assigned.push(record);
            }
            if let Some(record) = second.receive().await.unwrap() {
                break record;
            }
            assert!(
                Instant::now() < deadline,
                "second consumer never acquired a partition"
            );
        };
        assert_eq!(moved.message().payload(), Some(b"membership".as_slice()));
        // Harvest the first client's revoke before checking its old handles.
        if let Some(record) = first.receive().await.unwrap() {
            newly_assigned.push(record);
        }
        let revoked = originals
            .iter()
            .find(|record| record.message().partition() == moved.message().partition())
            .unwrap();
        let retained = originals
            .iter()
            .find(|record| record.message().partition() != moved.message().partition())
            .unwrap();
        assert_eq!(first.complete(revoked).await, Err(Error::Stale));
        match membership {
            Membership::Classic => {
                // Eager rebalancing revokes/reacquires every partition, including
                // one assigned back to the same client. Its old handle is stale.
                assert_eq!(first.complete(retained).await, Err(Error::Stale));
                let fresh = if let Some(record) = newly_assigned.pop() {
                    record
                } else {
                    next(&mut first).await
                };
                assert_eq!(fresh.message().partition(), retained.message().partition());
                assert_eq!(first.complete(&fresh).await.unwrap(), Settlement::Committed);
            }
            Membership::Cooperative | Membership::Consumer => {
                assert!(
                    newly_assigned.is_empty(),
                    "unaffected partition was unnecessarily replayed"
                );
                assert_eq!(
                    first.complete(retained).await.unwrap(),
                    Settlement::Committed
                );
            }
        }
        assert_eq!(
            second.complete(&moved).await.unwrap(),
            Settlement::Committed
        );
        let groups = cli("kafka-groups.sh", vec!["--list".into()]).await;
        println!("Kafka 4 group-type observation for {membership:?}:\n{groups}");
        let row = groups
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>())
            .find(|fields| fields.first() == Some(&group.as_str()))
            .unwrap();
        assert_eq!(row.get(1), Some(&group_type), "{groups}");
        let state = cli(
            "kafka-consumer-groups.sh",
            vec![
                "--describe".into(),
                "--group".into(),
                group,
                "--state".into(),
            ],
        )
        .await;
        println!("Kafka 4 assignor observation for {membership:?}:\n{state}");
        assert!(
            state.split_whitespace().any(|field| field == assignor),
            "{state}"
        );
        assert!(
            state.split_whitespace().any(|field| field == "Stable"),
            "{state}"
        );
        first.shutdown().await.unwrap();
        second.shutdown().await.unwrap();
    }
    tokio::task::spawn_blocking(move || drop(producer))
        .await
        .unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires owned Kafka 4 container via conformance/kafka/run.py"]
async fn duplicate_static_consumer_protocol_member_cannot_displace_the_incumbent() {
    let topic = name("consumer-static");
    let group = format!("raddle-consumer-static-{}", Uuid::new_v4());
    let instance = format!("raddle-instance-{}", Uuid::new_v4());
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&specs).await.unwrap();
    let producer: FutureProducer = config().create().unwrap();
    for payload in [b"held".as_slice(), b"following".as_slice()] {
        producer
            .send(
                FutureRecord::<(), [u8]>::to(topic.as_str())
                    .partition(0)
                    .payload(payload),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    let subscribe = || {
        ConsumerSettings::try_new(
            &group,
            vec![topic.clone()],
            Membership::Consumer,
            Some(instance.clone()),
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let mut incumbent = Receiver::connect(settings(), subscribe()).await.unwrap();
    let held = next(&mut incumbent).await;
    assert_eq!(held.message().payload(), Some(b"held".as_slice()));
    let mut duplicate = Receiver::connect(settings(), subscribe()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match duplicate.receive().await {
                Ok(None) => {}
                Err(Error::ReceiverFenced) => break,
                Ok(Some(_)) => panic!("duplicate acquired a record from the incumbent"),
                Err(error) => panic!("unexpected duplicate membership failure: {error:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        duplicate.receive().await,
        Err(Error::ReceiverFenced)
    ));
    assert_eq!(committed(&group, &topic, 0).await, None);
    let groups = cli("kafka-groups.sh", vec!["--list".into()]).await;
    assert!(groups.lines().any(|line| {
        let mut fields = line.split_whitespace();
        fields.next() == Some(group.as_str()) && fields.next() == Some("Consumer")
    }));

    assert_eq!(
        incumbent.complete(&held).await.unwrap(),
        Settlement::Committed
    );
    let following = next(&mut incumbent).await;
    assert_eq!(following.message().payload(), Some(b"following".as_slice()));
    assert_eq!(
        incumbent.complete(&following).await.unwrap(),
        Settlement::Committed
    );
    let close = duplicate.shutdown().await;
    assert!(
        matches!(
            close,
            Ok(()) | Err(Error::Native | Error::Uncertain | Error::ReceiverFenced)
        ),
        "{close:?}"
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(2));
    incumbent.shutdown().await.unwrap();
    let mut reopened = Receiver::connect(settings(), subscribe()).await.unwrap();
    producer
        .send(
            FutureRecord::<(), [u8]>::to(topic.as_str())
                .partition(0)
                .payload(b"new"),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    let new = next(&mut reopened).await;
    assert_eq!(new.message().offset(), 2);
    assert_eq!(new.message().payload(), Some(b"new".as_slice()));
    assert_eq!(
        reopened.complete(&new).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(3));
    reopened.shutdown().await.unwrap();
    tokio::task::spawn_blocking(move || drop(producer))
        .await
        .unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "Kafka reported Consumer group; duplicate static member was fenced; incumbent committed both originals and a clean reopen with the same instance resumed at offset 2"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires owned Kafka 4 container via conformance/kafka/run.py"]
async fn replacement_of_static_classic_member_preserves_its_uncommitted_original() {
    let topic = name("static-membership");
    let group = format!("raddle-static-{}", Uuid::new_v4());
    let instance = format!("raddle-instance-{}", Uuid::new_v4());
    let spec = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    admin.declare(&spec).await.unwrap();
    let producer: FutureProducer = config().create().unwrap();
    for payload in [b"stationary".as_slice(), b"follower".as_slice()] {
        producer
            .send(
                FutureRecord::<(), [u8]>::to(topic.as_str())
                    .partition(0)
                    .payload(payload),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    let subscribe = || {
        ConsumerSettings::try_new(
            &group,
            vec![topic.clone()],
            Membership::Classic,
            Some(instance.clone()),
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let mut original = Receiver::connect(settings(), subscribe()).await.unwrap();
    let old = next(&mut original).await;
    assert_eq!(old.message().payload(), Some(b"stationary".as_slice()));

    let mut replacement = Receiver::connect(settings(), subscribe()).await.unwrap();
    let new = next(&mut replacement).await;
    assert_eq!(new.message().offset(), old.message().offset());
    assert_eq!(new.message().payload(), old.message().payload());
    let stale = original.complete(&old).await;
    assert!(
        matches!(
            stale,
            Err(Error::Stale | Error::Uncertain | Error::ReceiverFenced)
        ),
        "{stale:?}"
    );
    assert_eq!(committed(&group, &topic, 0).await, None);

    let members = cli(
        "kafka-consumer-groups.sh",
        vec![
            "--describe".into(),
            "--group".into(),
            group.clone(),
            "--members".into(),
            "--verbose".into(),
        ],
    )
    .await;
    let matches = members
        .lines()
        .filter(|line| line.split_whitespace().any(|value| value == instance))
        .count();
    assert_eq!(matches, 1, "{members}");
    assert_eq!(
        replacement.complete(&new).await.unwrap(),
        Settlement::Committed
    );
    let follower = next(&mut replacement).await;
    assert_eq!(follower.message().payload(), Some(b"follower".as_slice()));
    assert_eq!(
        replacement.complete(&follower).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(2));
    let old_close = original.shutdown().await;
    // librdkafka may reject a graceful queue close on the already-fenced
    // client. shutdown still joins the native cleanup worker in that case.
    assert!(
        matches!(
            old_close,
            Ok(()) | Err(Error::Native | Error::Uncertain | Error::Stale | Error::ReceiverFenced)
        ),
        "{old_close:?}"
    );
    assert_eq!(committed(&group, &topic, 0).await, Some(2));
    replacement.shutdown().await.unwrap();
    tokio::task::spawn_blocking(move || drop(producer))
        .await
        .unwrap();
    admin.delete_managed(&spec).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "broker observed one static instance; old member settlement {stale:?}, shutdown {old_close:?}; offset stayed absent until replacement recovered both originals and committed 2"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires owned Kafka 4 container via conformance/kafka/run.py"]
async fn endpoint_settings_join_inherited_consumer_and_explicit_classic_groups() {
    let topic = name("endpoint-membership");
    let consumer_group = name("endpoint-consumer");
    let classic_group = name("endpoint-classic");
    let specs = [TopicSpec::managed(topic.clone(), 1, 1).unwrap()];
    let admin = Admin::connect(&settings()).await.unwrap();
    let outcomes = admin.declare(&specs).await.unwrap();
    let [outcome] = outcomes.as_slice() else {
        panic!("expected one topic outcome");
    };
    assert_eq!(outcome.topic, topic);
    assert_eq!(outcome.result, Ok(TopologyOutcome::Created));
    let publisher = Publisher::connect(settings(), route(&topic)).await.unwrap();
    let payload = b"endpoint membership";
    publisher
        .publish_record("input", Record::value(None, payload, &[]))
        .await
        .unwrap();

    let mut native = config();
    native
        .set("group.id", consumer_group.as_str())
        .set("group.protocol", "consumer")
        .set("partition.assignment.strategy", "range")
        .set("session.timeout.ms", "45000");
    let transport = ClientSettings::try_new(native, Limits::default()).unwrap();
    for (group_override, membership, group, group_type, warnings) in [
        (
            Some(classic_group.as_str()),
            Some(Membership::Classic),
            &classic_group,
            "Classic",
            &[][..],
        ),
        (
            None,
            None,
            &consumer_group,
            "Consumer",
            &[
                ConfigurationWarning::RemovedClassicSetting("partition.assignment.strategy"),
                ConfigurationWarning::RemovedClassicSetting("session.timeout.ms"),
            ][..],
        ),
    ] {
        // Resolving Classic first must not change what the next sibling inherits.
        let (client, subscription) = transport
            .consumer_endpoint(
                group_override,
                vec![topic.clone()],
                membership,
                None,
                CommitStrategy::PerMessage,
            )
            .unwrap();
        let mut receiver = Receiver::connect(client, subscription.from_beginning())
            .await
            .unwrap();
        assert_eq!(receiver.configuration_warnings(), warnings);
        let original = next(&mut receiver).await;
        assert_eq!(original.message().topic(), topic.as_str());
        assert_eq!(
            (original.message().partition(), original.message().offset()),
            (0, 0)
        );
        assert_eq!(original.message().payload(), Some(payload.as_slice()));
        assert_eq!(committed(group.as_str(), &topic, 0).await, None);
        assert_eq!(
            receiver.complete(&original).await.unwrap(),
            Settlement::Committed
        );
        let position = committed(group.as_str(), &topic, 0).await;
        assert_eq!(position, Some(1));
        let groups = cli("kafka-groups.sh", vec!["--list".into()]).await;
        assert!(
            groups.lines().any(|line| {
                let mut fields = line.split_whitespace();
                fields.next() == Some(group.as_str()) && fields.next() == Some(group_type)
            }),
            "{groups}"
        );
        println!(
            "group={} type={group_type} partition=0 offset=0 committed={position:?} warnings={warnings:?}",
            group.as_str()
        );
        receiver.shutdown().await.unwrap();
    }
    publisher.shutdown().await.unwrap();
    let outcomes = admin.delete_managed(&specs).await.unwrap();
    let [outcome] = outcomes.as_slice() else {
        panic!("expected one topic outcome");
    };
    assert_eq!(outcome.topic, topic);
    assert_eq!(outcome.result, Ok(TopologyOutcome::Deleted));
    admin.shutdown().await.unwrap();
    println!(
        "endpoint membership topic={} created deleted clients joined",
        topic.as_str()
    );
}
