use std::process::Stdio;
use std::time::Duration;

use raddle::transport::Transport;
use raddle::wire::Envelope;
use raddle_pulsar::{Connection, InitialPosition, Topic};
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::process::{ChildStdout, Command};
use tokio::time::timeout;
use uuid::Uuid;

use super::{Order, QUIET, SUBSCRIPTION, WAIT, snapshot, wait_for_backlog};

const CHILD: &str = "partition_loss::owned_active_receiver";

async fn observe(lines: &mut Lines<BufReader<ChildStdout>>, marker: &str) -> String {
    timeout(WAIT, async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if let Some((_, value)) = line.split_once(marker) {
                return value.to_owned();
            }
        }
        panic!("active client exited before {marker}");
    })
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "helper run only by the partitioned failover process loss selector"]
async fn owned_active_receiver() {
    let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    let topic =
        Topic::try_new(&std::env::var("RADDLE_PULSAR_ACTIVE_FIXTURE_TOPIC").unwrap()).unwrap();
    let connection = Connection::connect(&uri).await.unwrap();
    let mut receiver = connection
        .receiver_failover(&topic, SUBSCRIPTION, InitialPosition::Earliest)
        .await
        .unwrap();
    println!("partition_active_ready=true");
    let held = receiver
        .receive(Duration::from_secs(45))
        .await
        .unwrap()
        .unwrap();
    println!(
        "partition_active_held={} {} {:?}",
        held.topic(),
        held.decode().unwrap().id(),
        held.message_id()
    );
    std::future::pending::<()>().await;
}

#[tokio::test]
#[ignore = "requires disposable loopback Pulsar 4.2.4 with partitioned Failover"]
async fn partitioned_failover_recovers_the_original_after_active_process_loss() {
    let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    assert!(uri.starts_with("pulsar://127.0.0.1:"));
    let admin = std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap();
    assert!(admin.starts_with("http://127.0.0.1:"));
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    let name = format!("{namespace}/failover-{}", Uuid::new_v4().simple());
    let topic = Topic::try_new(&format!("persistent://{name}")).unwrap();
    reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap()
        .put(format!("{admin}/admin/v2/persistent/{name}/partitions"))
        .header("Content-Type", "application/json")
        .body("2")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let partitions = [0, 1]
        .map(|index| Topic::try_new(&format!("{}-partition-{index}", topic.as_str())).unwrap());

    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", "--ignored", "--nocapture", CHILD])
        .env("RADDLE_PULSAR_ACTIVE_FIXTURE_TOPIC", topic.as_str())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    let mut child = child.spawn().unwrap();
    let mut child_lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert_eq!(
        observe(&mut child_lines, "partition_active_ready=").await,
        "true"
    );
    let first = snapshot(&partitions[0]).await;
    let before = &first["subscriptions"][SUBSCRIPTION];
    assert_eq!(before["type"], "Failover");
    assert_eq!(before["consumers"].as_array().unwrap().len(), 1);
    let child_name = before["activeConsumerName"].as_str().unwrap();

    let connection = Connection::connect(&uri).await.unwrap();
    let mut survivor = connection
        .receiver_failover(&topic, SUBSCRIPTION, InitialPosition::Latest)
        .await
        .unwrap();
    let (left, right) = tokio::join!(snapshot(&partitions[0]), snapshot(&partitions[1]));
    let child_partition = [left, right].map(|stats| {
        let subscription = &stats["subscriptions"][SUBSCRIPTION];
        assert_eq!(subscription["type"], "Failover");
        assert_eq!(subscription["consumers"].as_array().unwrap().len(), 2);
        subscription["activeConsumerName"].as_str().unwrap() == child_name
    });
    let (held_partition, independent_partition) = match child_partition {
        [true, false] => (&partitions[0], &partitions[1]),
        [false, true] => (&partitions[1], &partitions[0]),
        _ => panic!("expected the broker to elect one active member per partition"),
    };
    let publisher = connection.publisher("held", held_partition).await.unwrap();
    let independent = connection
        .publisher("independent", independent_partition)
        .await
        .unwrap();
    let original = Envelope::encode(&Order(17)).unwrap();
    publisher.publish("held", &original).await.unwrap();
    let old = observe(&mut child_lines, "partition_active_held=").await;
    assert!(old.starts_with(&format!("{} {} ", held_partition.as_str(), original.id())));
    wait_for_backlog(held_partition, 1).await;

    let other = Envelope::encode(&Order(23)).unwrap();
    independent.publish("independent", &other).await.unwrap();
    let delivered = survivor.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(delivered.topic(), independent_partition.as_str());
    assert_eq!(delivered.decode().unwrap().id(), other.id());
    delivered.complete().await.unwrap();
    wait_for_backlog(independent_partition, 0).await;
    assert!(survivor.receive(QUIET).await.unwrap().is_none());

    assert!(child.try_wait().unwrap().is_none());
    child.kill().await.unwrap();
    assert!(!child.wait().await.unwrap().success());
    let recovered = survivor.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(
        old,
        format!(
            "{} {} {:?}",
            recovered.topic(),
            recovered.decode().unwrap().id(),
            recovered.message_id()
        ),
    );
    assert_eq!(
        recovered.native().unwrap().payload,
        original.to_vec().unwrap()
    );
    recovered.complete().await.unwrap();
    wait_for_backlog(held_partition, 0).await;
    assert!(survivor.receive(QUIET).await.unwrap().is_none());
    for partition in &partitions {
        assert_eq!(snapshot(partition).await["msgInCounter"].as_u64(), Some(1));
    }
    survivor.close().await.unwrap();
    publisher.close().await.unwrap();
    independent.close().await.unwrap();
    println!(
        "active_process_killed=true other_partition_confirmed_before_cut=true recovered_same_broker_and_envelope_ids=true physical_entries=2"
    );
}
