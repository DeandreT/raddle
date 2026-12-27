use std::sync::{Arc, Mutex};
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_kafka::{ClientSettings, Limits, ReplayError, ReplayRequest, replay};
use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use serde::{Deserialize, Serialize};

use super::{BTreeMap, ClientConfig, CommitStrategy, ConsumerSettings, Membership, MockCluster};
use super::{Publisher, Topic, settings};

#[derive(Deserialize, Serialize)]
struct Input(u32);

impl WireMessage for Input {
    const NAME: &'static str = "kafka.replay-input";
    const VERSION: u32 = 1;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_does_not_complete_at_a_preferred_replicas_early_eof() {
    let topic = Topic::try_new("lagged-replay").unwrap();
    let cluster = MockCluster::new(2).unwrap();
    cluster.create_topic(topic.as_str(), 1, 2).unwrap();
    cluster
        .partition_leader(topic.as_str(), 0, Some(1))
        .unwrap();
    cluster.broker_rack(1, "leader-rack").unwrap();
    cluster.broker_rack(2, "consumer-rack").unwrap();
    let servers = cluster.bootstrap_servers();
    let publisher = Publisher::connect(
        settings(&servers),
        BTreeMap::from([("input".into(), topic.clone())]),
    )
    .await
    .unwrap();
    for input in 0..4 {
        let receipt = publisher
            .publish_keyed("input", &Envelope::encode(&Input(input)).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(receipt.offset, i64::from(input));
    }
    cluster.partition_follower(topic.as_str(), 0, 2).unwrap();
    cluster
        .follower_watermarks(topic.as_str(), 0, Some(0), Some(2))
        .unwrap();

    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", &servers)
        .set("security.protocol", "plaintext")
        .set("client.rack", "consumer-rack")
        // Keep a retry after an out-of-range fetch outside this replay budget.
        .set("fetch.error.backoff.ms", "8000");
    let client = ClientSettings::try_new(
        config,
        Limits {
            deadline: Duration::from_secs(5),
            ..Limits::default()
        },
    )
    .unwrap();
    let live = ConsumerSettings::try_new(
        "live-replay",
        vec![topic.clone()],
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap();

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.local("listener", queue).unwrap();
    bus.handle::<Input, _, _>("listener", {
        let seen = seen.clone();
        move |input, _| {
            let seen = seen.clone();
            async move {
                seen.lock().unwrap().push(input.0);
                Ok(())
            }
        }
    })
    .unwrap();
    let endpoint = bus
        .build()
        .receiving_endpoint(
            "listener",
            TrustedOrigin::authenticated("fixture", "mock-kafka", None).unwrap(),
        )
        .unwrap();

    let request = ReplayRequest::new(topic.clone(), 0).unwrap();
    let incomplete = replay(&client, &live, &request, &endpoint).await;
    assert!(
        matches!(incomplete, Err(ReplayError::TimedOut)),
        "{incomplete:?}"
    );
    let prefix = seen.lock().unwrap().clone();
    // A later mock Fetch can expose the record at the advertised watermark.
    // Every observed record must form a prefix, and the captured end was 4.
    assert!((2..4).contains(&prefix.len()), "{prefix:?}");
    assert_eq!(prefix, [0, 1, 2, 3][..prefix.len()]);
    let next_offset = i64::try_from(prefix.len()).unwrap();

    cluster
        .follower_watermarks(topic.as_str(), 0, None, None)
        .unwrap();
    let tail = request.with_offsets(Some(next_offset), None).unwrap();
    let complete = replay(&client, &live, &tail, &endpoint).await.unwrap();
    assert_eq!(
        (complete.start, complete.end, complete.records_replayed),
        (next_offset, 4, u64::try_from(4 - next_offset).unwrap())
    );
    assert_eq!(&*seen.lock().unwrap(), &[0, 1, 2, 3]);
    println!(
        "mock_preferred_replica_end=2 captured_end=4 observed_prefix={prefix:?} result=TimedOut resumed_at={next_offset} completed_end={}",
        complete.end
    );
    publisher.shutdown().await.unwrap();
}
