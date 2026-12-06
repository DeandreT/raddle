//! Real hosted bus admissions and waiting-buffer observations.
#![allow(clippy::unwrap_used)]

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::WireMessage;
use raddle_host::Host;
use raddle_messaging::{
    BusBuilder, BusError, PartitionedQueue, PartitionedQueueSnapshot, QueueError, QueueMode,
    QueueSettings, TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc};

#[derive(Serialize, Deserialize)]
struct Item {
    group: Option<String>,
    id: u32,
}

impl WireMessage for Item {
    const NAME: &'static str = "test.partitioned.item";
    const VERSION: u32 = 1;
}

fn slot(group: &str) -> u64 {
    let mut hash = DefaultHasher::new();
    group.hash(&mut hash);
    hash.finish() % 2
}

#[tokio::test(start_paused = true)]
async fn hosted_partition_depth_separates_the_hot_lane_from_total_and_exempt_work() {
    let (queue, runner) = PartitionedQueue::new(
        2,
        4,
        Some(QueueSettings {
            mode: QueueMode::Buffered,
            capacity: 8,
            parallelism: 2,
        }),
        |context| {
            context
                .envelope()
                .decode::<Item>()
                .map(|item| item.group)
                .map_err(|_| QueueError::Handler)
        },
    )
    .unwrap();
    assert_eq!(queue.snapshot().exempt_depth, Some(0));
    let (without_exempt, _) = PartitionedQueue::new(1, 4, None, |_| Ok(None)).unwrap();
    assert_eq!(without_exempt.snapshot().exempt_depth, None);
    assert_eq!(without_exempt.snapshot().lane_count, 1);

    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "partitioned").unwrap();
    let shutdown = host.handle();
    let host_task = tokio::spawn(host.run());
    let (started, mut starts) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let handler_gate = Arc::clone(&gate);
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .partitioned_local("partitioned", queue.clone())
        .unwrap();
    builder
        .handle("partitioned", move |item: Item, _| {
            let started = started.clone();
            let gate = Arc::clone(&handler_gate);
            async move {
                started.send(item.id).unwrap();
                if item.id < 4 {
                    gate.acquire().await.unwrap().forget();
                }
                Ok(())
            }
        })
        .unwrap();
    builder.route::<Item>("partitioned").unwrap();
    let bus = builder.build();
    let send = |id, group: Option<&str>| {
        let bus = bus.clone();
        let item = Item {
            id,
            group: group.map(str::to_owned),
        };
        async move {
            let origin = TrustedOrigin::authenticated("tenant-a", "test", None).unwrap();
            bus.send(&item, origin).await
        }
    };
    let hot = "hot";
    let other = (0..100)
        .map(|i| format!("other-{i}"))
        .find(|key| slot(key) != slot(hot))
        .unwrap();
    send(0, Some(hot)).await.unwrap();
    send(1, Some(&other)).await.unwrap();
    send(2, None).await.unwrap();
    send(3, None).await.unwrap();
    let mut active = Vec::new();
    for _ in 0..4 {
        active.push(
            tokio::time::timeout(Duration::from_secs(1), starts.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    active.sort_unstable();
    assert_eq!(active, [0, 1, 2, 3]);

    for id in 4..8 {
        send(id, Some(hot)).await.unwrap();
    }
    for id in 8..10 {
        send(id, Some(&other)).await.unwrap();
    }
    for id in 10..17 {
        send(id, None).await.unwrap();
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(10), send(17, Some(hot)))
            .await
            .is_err()
    );
    assert_eq!(
        queue.snapshot(),
        PartitionedQueueSnapshot {
            buffered: 13,
            buffer_limit: 16,
            lane_count: 2,
            busiest_lane: 4,
            exempt_depth: Some(7),
        },
    );

    gate.add_permits(4);
    shutdown.shutdown();
    host_task.await.unwrap().unwrap();
    assert_eq!(queue.snapshot().buffered, 0);
    let mut joined = Vec::new();
    while let Ok(id) = starts.try_recv() {
        joined.push(id);
    }
    assert_eq!(
        joined
            .iter()
            .copied()
            .filter(|id| (4..8).contains(id))
            .collect::<Vec<_>>(),
        [4, 5, 6, 7]
    );
    joined.sort_unstable();
    assert_eq!(joined, (4..17).collect::<Vec<_>>());
    assert!(matches!(
        send(18, Some(hot)).await,
        Err(BusError::Queue(QueueError::Closed))
    ));
}
