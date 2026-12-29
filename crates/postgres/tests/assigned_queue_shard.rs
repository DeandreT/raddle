//! Provider-only fence proof, independent of Host placement.
#![allow(clippy::unwrap_used)]

#[path = "assigned_queue_shard/lifecycle.rs"]
mod lifecycle;

use chrono::Utc;
use raddle::grouping::GroupId;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Error, RetryPolicy, Store, Worker,
    cluster::{Cluster, ClusterError, ClusterOptions},
    native_queue::QueueShards,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Deserialize, Serialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.assigned-native-shard";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn reissued_assignment_cannot_take_a_live_provider_session(pool: PgPool) {
    let topology = QueueShards::new("shard_transport", "orders", 2).unwrap();
    topology.provision(&pool).await.unwrap();
    let envelope = Envelope::encode(&Order(1)).unwrap();
    let group = GroupId::new("same-group");
    let shard = &topology.shards()[topology.slot_for("tenant", Some(&group), &envelope)];
    let cluster = Cluster::connect(
        pool.clone(),
        ClusterOptions::new(
            "provider-shards",
            &["receiver"],
            vec![shard.agent_spec("receiver").unwrap()],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    let worker = || {
        let mut worker = Worker::new(store.clone(), RetryPolicy::default());
        worker
            .handle::<Order, _>(shard.name(), Codecs::default(), |_, _| {
                Box::pin(async { Ok(()) })
            })
            .unwrap();
        worker
    };
    let a = cluster.register("first", &["receiver"]).await.unwrap();
    let b = cluster.register("next", &["receiver"]).await.unwrap();
    let old_lease = cluster.acquire(&a, shard.agent()).await.unwrap().unwrap();
    let mut incumbent = shard
        .activate(worker(), "tenant", cluster.clone(), old_lease.clone())
        .await
        .unwrap()
        .unwrap();
    let sender = topology
        .assigned_publisher(&incumbent, move |_| Some(group.clone()))
        .unwrap();
    assert!(matches!(
        sender
            .publish_scoped("orders", Some("other"), &envelope)
            .await,
        Err(TransportError::Rejected)
    ));
    // Deliberately reissue the SQL assignment without closing its old
    // receiver. This is an exclusion control, not a graceful handoff.
    cluster.release(&old_lease).await.unwrap();
    let lease = cluster.acquire(&b, shard.agent()).await.unwrap().unwrap();
    // The old provider session still exists but its assignment is stale.
    sender
        .publish_scoped("orders", Some("tenant"), &envelope)
        .await
        .unwrap();
    assert!(
        shard
            .activate(worker(), "tenant", cluster.clone(), lease.clone())
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        incumbent.poll(Utc::now(), 8).await,
        Err(Error::Cluster(ClusterError::StaleLease))
    ));
    let before: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT envelope FROM shard_transport.raddle_native_ready")
            .fetch_all(&pool)
            .await
            .unwrap();
    let inbox: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(before, [envelope.to_vec().unwrap()]);
    assert_eq!(inbox, 0);

    incumbent.close().await.unwrap();
    let mut successor = shard
        .activate(worker(), "tenant", cluster.clone(), lease)
        .await
        .unwrap()
        .unwrap();
    let report = successor.poll(Utc::now(), 8).await.unwrap();
    assert_eq!((report.admitted, report.processed), (1, true));
    let row: (Vec<u8>, String) =
        sqlx::query_as("SELECT envelope,status FROM raddle_jobs WHERE message_id=$1")
            .bind(envelope.id())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row, (envelope.to_vec().unwrap(), "completed".into()));
    successor.close().await.unwrap();
    cluster.leave(&a).await.unwrap();
    cluster.leave(&b).await.unwrap();
}
