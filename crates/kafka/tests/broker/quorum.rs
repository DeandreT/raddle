//! One real three-voter KRaft cluster, with RF3 source and RF2 DLQ.

use std::process::Command;

use raddle_kafka::Failure;
use rdkafka::producer::{FutureProducer, FutureRecord};

use super::custody::committed;
use super::*;

#[derive(Debug)]
struct Partition {
    leader: i32,
    replicas: Vec<i32>,
    isr: Vec<i32>,
}

fn surviving_settings(lost: i32) -> ClientSettings {
    let mut native = config();
    let addresses: Vec<_> = native
        .get("bootstrap.servers")
        .unwrap()
        .split(',')
        .collect();
    assert_eq!(addresses.len(), 3);
    // quorum.py advertises node IDs 1..=3 in this order. A fresh receiver
    // does not bootstrap through the endpoint we know we just killed.
    let survivors = addresses
        .into_iter()
        .zip(1..=3)
        .filter_map(|(address, node)| (node != lost).then_some(address))
        .collect::<Vec<_>>()
        .join(",");
    native.set("bootstrap.servers", survivors);
    ClientSettings::try_new(
        native,
        Limits {
            deadline: Duration::from_secs(20),
            ..Limits::default()
        },
    )
    .unwrap()
}

async fn wait_partition(
    topic: &Topic,
    partition: i32,
    replicas: usize,
    isr: usize,
    absent: Option<i32>,
) -> Partition {
    let topic = topic.as_str().to_owned();
    tokio::task::spawn_blocking(move || {
        let observer: BaseConsumer = config().create().unwrap();
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            if let Ok(metadata) = observer.fetch_metadata(Some(&topic), Duration::from_secs(3))
                && let Some(description) =
                    metadata.topics().iter().find(|item| item.name() == topic)
                && let Some(p) = description
                    .partitions()
                    .iter()
                    .find(|item| item.id() == partition)
            {
                let observed = Partition {
                    leader: p.leader(),
                    replicas: p.replicas().to_vec(),
                    isr: p.isr().to_vec(),
                };
                if observed.leader > 0
                    && observed.replicas.len() == replicas
                    && observed.isr.len() == isr
                    && observed.isr.contains(&observed.leader)
                    && absent.is_none_or(|broker| !observed.isr.contains(&broker))
                {
                    println!("{topic}[{partition}]: {observed:?}");
                    return observed;
                }
                assert!(
                    Instant::now() < deadline,
                    "{topic}[{partition}]: {observed:?}"
                );
            }
            assert!(
                Instant::now() < deadline,
                "{topic}[{partition}] unavailable"
            );
            std::thread::sleep(Duration::from_millis(250));
        }
    })
    .await
    .unwrap()
}

async fn wait_registered_brokers() {
    tokio::task::spawn_blocking(|| {
        let observer: BaseConsumer = config().create().unwrap();
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            if let Ok(metadata) = observer.fetch_metadata(None, Duration::from_secs(3))
                && metadata.brokers().len() == 3
            {
                let mut ids: Vec<_> = metadata
                    .brokers()
                    .iter()
                    .map(|broker| broker.id())
                    .collect();
                ids.sort_unstable();
                assert_eq!(ids, [1, 2, 3]);
                return;
            }
            assert!(Instant::now() < deadline, "three brokers did not register");
            std::thread::sleep(Duration::from_millis(250));
        }
    })
    .await
    .unwrap();
}

async fn docker(arguments: Vec<String>) -> String {
    let output = tokio::task::spawn_blocking(move || {
        Command::new("timeout")
            .args(["90s", "docker"])
            .args(arguments)
            .output()
    })
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

async fn owned_container(broker: i32) -> String {
    assert!((1..=3).contains(&broker));
    let run = std::env::var("RADDLE_KAFKA_QUORUM_RUN").unwrap();
    let container = std::env::var(format!("RADDLE_KAFKA_QUORUM_NODE_{broker}")).unwrap();
    assert!(run.len() == 32 && run.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert!(container.len() == 64 && container.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let identity = docker(vec![
        "inspect".into(),
        "--format".into(),
        "{{index .Config.Labels \"raddle.kafka.quorum\"}}/{{index .Config.Labels \"com.docker.compose.service\"}}".into(),
        container.clone(),
    ])
    .await;
    assert_eq!(identity, format!("{run}/node{broker}"));
    container
}

async fn quorum_status(node: i32) -> String {
    let container = owned_container(node).await;
    let status = docker(
        [
            "exec",
            &container,
            "/opt/kafka/bin/kafka-metadata-quorum.sh",
            "--bootstrap-server",
            "localhost:9092",
            "describe",
            "--status",
        ]
        .map(str::to_owned)
        .to_vec(),
    )
    .await;
    println!("{status}");
    status
}

fn status_value<'a>(status: &'a str, name: &str) -> &'a str {
    status
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find_map(|(key, value)| (key.trim() == name).then_some(value.trim()))
        .unwrap()
}

async fn watermark(topic: &Topic) -> i64 {
    let topic = topic.as_str().to_owned();
    tokio::task::spawn_blocking(move || {
        let observer: BaseConsumer = config().create().unwrap();
        observer
            .fetch_watermarks(&topic, 0, Duration::from_secs(10))
            .unwrap()
            .1
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the run-owned three-voter conformance/kafka/quorum.py fixture"]
async fn replica_loss_fences_dlq_publication_while_rf3_source_keeps_custody() {
    assert!(
        std::env::var("RADDLE_KAFKA_TEST_BROKERS")
            .unwrap()
            .split(',')
            .all(|entry| {
                entry
                    .strip_prefix("127.0.0.1:")
                    .is_some_and(|port| port.parse::<u16>().is_ok())
            })
    );
    wait_registered_brokers().await;
    let initial_quorum = quorum_status(1).await;
    let cluster_id = status_value(&initial_quorum, "ClusterId");
    let source = name("quorum-source");
    let dead = name("quorum-dead");
    let specs = [
        TopicSpec::managed(source.clone(), 2, 3)
            .unwrap()
            .option("min.insync.replicas", "2")
            .unwrap(),
        TopicSpec::managed(dead.clone(), 1, 2)
            .unwrap()
            .option("min.insync.replicas", "2")
            .unwrap(),
    ];
    let admin = Admin::connect(&settings()).await.unwrap();
    assert!(
        admin
            .declare(&specs)
            .await
            .unwrap()
            .iter()
            .all(|result| { result.result == Ok(TopologyOutcome::Created) })
    );
    let initial_dead = wait_partition(&dead, 0, 2, 2, None).await;
    let lost = initial_dead.leader;
    wait_partition(&source, 0, 3, 3, None).await;
    wait_partition(&source, 1, 3, 3, None).await;
    let native: FutureProducer = config().set("acks", "all").create().unwrap();
    for (partition, payload) in [(0, b"settled".as_slice()), (0, b"held"), (1, b"neighbor")] {
        native
            .send(
                FutureRecord::to(source.as_str())
                    .partition(partition)
                    .key(b"fixed")
                    .payload(payload),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    let group = format!("raddle-quorum-{}", Uuid::new_v4());
    let connect = |settings| {
        Receiver::connect_with_failure_routes(
            settings,
            ConsumerSettings::try_new(
                &group,
                vec![source.clone()],
                Membership::Classic,
                None,
                CommitStrategy::PerMessage,
            )
            .unwrap()
            .from_beginning(),
            BTreeMap::from([("dead".into(), dead.clone())]),
        )
    };
    let mut original = None;
    let mut neighbor = None;
    let mut receiver = connect(settings()).await.unwrap();
    for _ in 0..3 {
        let input = next(&mut receiver).await;
        match (input.message().partition(), input.message().offset()) {
            (0, 0) => assert_eq!(
                receiver.complete(&input).await.unwrap(),
                Settlement::Committed
            ),
            (0, 1) => original = Some(input),
            (1, 0) => neighbor = Some(input),
            location => panic!("unexpected source location {location:?}"),
        }
    }
    let original = original.unwrap();
    let neighbor = neighbor.unwrap();
    assert_eq!(committed(&group, &source, 0).await, Some(1));
    assert_eq!(committed(&group, &source, 1).await, None);
    assert_eq!(watermark(&dead).await, 0);

    let victim = owned_container(lost).await;
    docker(vec![
        "kill".into(),
        "--signal".into(),
        "KILL".into(),
        victim.clone(),
    ])
    .await;
    let status = docker(vec![
        "inspect".into(),
        "--format".into(),
        "{{.State.Running}}/{{.State.ExitCode}}".into(),
        victim.clone(),
    ])
    .await;
    assert_eq!(status, "false/137");
    println!("SIGKILL reaped broker/controller {lost}, exit={status}");
    let remaining = wait_partition(&dead, 0, 2, 1, Some(lost)).await;
    assert_ne!(remaining.leader, lost);
    wait_partition(&source, 0, 3, 2, Some(lost)).await;
    wait_partition(&source, 1, 3, 2, Some(lost)).await;
    let surviving_quorum = quorum_status(remaining.leader).await;
    assert_eq!(status_value(&surviving_quorum, "ClusterId"), cluster_id);
    let controller = status_value(&surviving_quorum, "LeaderId")
        .parse::<i32>()
        .unwrap();
    assert!(controller > 0 && controller != lost);

    // Rejoin with stable coordinator ownership before measuring the handoff;
    // the killed node could also have coordinated the original group. The
    // adapter can explicitly fence a poll error, so recover through the
    // surviving endpoints rather than treating every error as ignorable.
    let offsets = Topic::try_new("__consumer_offsets").unwrap();
    for partition in 0..3 {
        wait_partition(&offsets, partition, 3, 2, Some(lost)).await;
    }
    let _ = receiver.shutdown().await;
    let mut worker = connect(surviving_settings(lost)).await.unwrap();
    let [first, second] = [next(&mut worker).await, next(&mut worker).await];
    let (mut held, independent) = if first.message().partition() == 0 {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(held.message().offset(), original.message().offset());
    assert_eq!(held.message().payload(), original.message().payload());
    assert_eq!(independent.message().offset(), neighbor.message().offset());
    assert_eq!(
        independent.message().payload(),
        neighbor.message().payload()
    );
    println!(
        "reopened the same group on the two surviving bootstrap endpoints; fetched both uncommitted originals"
    );
    let cause = Failure {
        exception_type: "FixtureError",
        message: "held source record",
        stack: "",
        failed_at: chrono::Utc::now(),
        attempts: 3,
    };
    let refused = worker.handoff_failure(&mut held, "dead", cause).await;
    assert!(
        matches!(refused, Err(Error::Uncertain | Error::Rejected)),
        "{refused:?}"
    );
    assert_eq!(watermark(&dead).await, 0);
    assert_eq!(committed(&group, &source, 0).await, Some(1));
    assert_eq!(
        worker.complete(&independent).await.unwrap(),
        Settlement::Committed
    );
    assert_eq!(committed(&group, &source, 1).await, Some(1));
    println!("RF2 lost minimum ISR: refused {refused:?}, DLQ empty, RF3 neighbor committed");

    docker(vec!["start".into(), victim]).await;
    wait_partition(&source, 0, 3, 3, None).await;
    wait_partition(&dead, 0, 2, 2, None).await;
    let copied = worker
        .handoff_failure(&mut held, "dead", cause)
        .await
        .unwrap();
    assert_eq!(copied.publication.offset, 0);
    assert_eq!(copied.settlement, Ok(Settlement::Committed));
    assert_eq!(watermark(&dead).await, 1);
    assert_eq!(committed(&group, &source, 0).await, Some(2));
    assert_eq!(committed(&group, &source, 1).await, Some(1));
    println!("recovered ISR confirmed one copy and source offset 2; neighbor offset stayed 1");
    worker.shutdown().await.unwrap();
    tokio::task::spawn_blocking(move || drop(native))
        .await
        .unwrap();
    assert!(
        admin
            .delete_managed(&specs)
            .await
            .unwrap()
            .iter()
            .all(|result| { result.result == Ok(TopologyOutcome::Deleted) })
    );
    admin.shutdown().await.unwrap();
}
