//! Broker-level ACL refusal, independent committed offsets, and repaired handoff.

use std::process::Command;

use chrono::Utc;
use raddle_kafka::Failure;
use rdkafka::producer::{FutureProducer, FutureRecord};

use super::custody::committed_with;
use super::*;

fn authenticated(principal: &str) -> ClientConfig {
    let mut client = config();
    client
        .set("security.protocol", "sasl_plaintext")
        .set("sasl.mechanisms", "PLAIN")
        .set("sasl.username", principal)
        .set("sasl.password", format!("{principal}-fixture"))
        .set("enable.idempotence", "false");
    client
}

fn authenticated_settings(principal: &str) -> ClientSettings {
    ClientSettings::try_new(authenticated(principal), Limits::default()).unwrap()
}

async fn permit(resource: &str, name: &str, operation: &str) {
    let container = std::env::var("RADDLE_KAFKA_TEST_CONTAINER").unwrap();
    assert!(container.len() == 64 && container.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let args = [
        "docker",
        "exec",
        &container,
        "/opt/kafka/bin/kafka-acls.sh",
        "--bootstrap-server",
        "localhost:9092",
        "--add",
        "--allow-principal",
        "User:worker",
        resource,
        name,
        "--operation",
        operation,
    ]
    .map(str::to_owned);
    let output =
        tokio::task::spawn_blocking(move || Command::new("timeout").arg("45s").args(args).output())
            .await
            .unwrap()
            .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn output_end(topic: &Topic) -> i64 {
    let topic = topic.as_str().to_owned();
    tokio::task::spawn_blocking(move || {
        let observer: BaseConsumer = authenticated("admin").create().unwrap();
        observer
            .fetch_watermarks(&topic, 0, Duration::from_secs(10))
            .unwrap()
            .1
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated Kafka authorizer fixture and synthetic SASL credentials"]
async fn denied_dead_letter_does_not_advance_source_and_repaired_write_recovers() {
    let source = name("acl-source");
    let dead = name("acl-dead");
    let group = format!("raddle-acl-{}", Uuid::new_v4());
    let specs = [
        TopicSpec::managed(source.clone(), 2, 1).unwrap(),
        TopicSpec::managed(dead.clone(), 1, 1).unwrap(),
    ];
    let admin = Admin::connect(&authenticated_settings("admin"))
        .await
        .unwrap();
    admin.declare(&specs).await.unwrap();
    permit("--topic", source.as_str(), "Read").await;
    permit("--group", &group, "Read").await;
    permit("--topic", dead.as_str(), "Describe").await;

    let producer: FutureProducer = authenticated("admin").create().unwrap();
    for (partition, bytes) in [(0, b"original".as_slice()), (1, b"neighbor".as_slice())] {
        producer
            .send(
                FutureRecord::<_, _>::to(source.as_str())
                    .partition(partition)
                    .key(b"group")
                    .payload(bytes),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    let subscribe = || {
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
    let routes = || BTreeMap::from([("dead".into(), dead.clone())]);
    let cause = Failure {
        exception_type: "FixtureError",
        message: "the original requires a terminal copy",
        stack: "",
        failed_at: Utc::now(),
        attempts: 3,
    };
    let mut worker = Receiver::connect_with_failure_routes(
        authenticated_settings("worker"),
        subscribe(),
        routes(),
    )
    .await
    .unwrap();
    let [first, second] = [next(&mut worker).await, next(&mut worker).await];
    let (mut original, neighbor) = if first.message().partition() == 0 {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(original.message().payload(), Some(b"original".as_slice()));
    assert_eq!(neighbor.message().payload(), Some(b"neighbor".as_slice()));
    let refusal = worker.handoff_failure(&mut original, "dead", cause).await;
    assert!(
        matches!(refusal, Err(Error::Uncertain | Error::Rejected)),
        "{refusal:?}"
    );
    assert_eq!(output_end(&dead).await, 0);
    assert_eq!(
        committed_with(authenticated("admin"), &group, &source, 0).await,
        None
    );
    assert_eq!(
        worker.complete(&neighbor).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(
        committed_with(authenticated("admin"), &group, &source, 1).await,
        Some(1)
    );
    worker.shutdown().await.unwrap();

    permit("--topic", dead.as_str(), "Write").await;
    let mut recovered = Receiver::connect_with_failure_routes(
        authenticated_settings("worker"),
        subscribe(),
        routes(),
    )
    .await
    .unwrap();
    let mut exact = next(&mut recovered).await;
    assert_eq!(exact.message().partition(), 0);
    assert_eq!(exact.message().offset(), original.message().offset());
    assert_eq!(exact.message().payload(), original.message().payload());
    let copied = recovered
        .handoff_failure(&mut exact, "dead", cause)
        .await
        .unwrap();
    assert_eq!(copied.settlement, Ok(Settlement::Committed));
    assert_eq!(output_end(&dead).await, 1);
    assert_eq!(
        committed_with(authenticated("admin"), &group, &source, 0).await,
        Some(1)
    );
    assert_eq!(
        committed_with(authenticated("admin"), &group, &source, 1).await,
        Some(1)
    );
    recovered.shutdown().await.unwrap();
    tokio::task::spawn_blocking(move || drop(producer))
        .await
        .unwrap();
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "Kafka ACL denied DLQ write ({refusal:?}); no copy or commit on the failed partition; independent partition settled; repaired Write permission let fresh owner confirm one copy and commit"
    );
}
