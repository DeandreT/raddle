use std::sync::Arc;
use std::time::Duration;

use raddle::grouping::GroupId;
use raddle::sequencing::SlotSet;
use raddle_host::{Host, HostError};
use raddle_redis::{Broker, Config, NativeDisposition, Route};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::timeout;

use super::{
    Order, PREFETCH, STREAM, TENANT, WAIT, binding, envelope, fixture, settings, wait_pending,
};

#[tokio::test]
#[ignore = "requires a disposable local Redis Streams broker with CLIENT KILL"]
async fn hosted_socket_loss_reclaims_running_and_queued_entries_without_republish() {
    let (publisher, replacement, observer) = fixture().await;
    let key = GroupId::new("same");
    let first = envelope(1, key.clone());
    let slots = SlotSet::new(STREAM, 2).unwrap();
    let hot = slots.slot(TENANT, Some(&key), first.id());
    let other = (0..128)
        .map(|value| GroupId::new(format!("different-{value}")))
        .find(|key| slots.slot(TENANT, Some(key), first.id()) != hot)
        .unwrap();
    let first_receipt = publisher.send(STREAM, &first).await.unwrap();
    let url = std::env::var("RADDLE_REDIS_TEST_URL").unwrap();
    assert!(url.starts_with("redis://127.0.0.1:"));
    let client = redis::Client::open(url).unwrap();
    let mut owned = client.get_multiplexed_async_connection().await.unwrap();
    let old_id: i64 = redis::cmd("CLIENT")
        .arg("ID")
        .query_async(&mut owned)
        .await
        .unwrap();
    let lost = Broker::from_connection(
        owned,
        Config {
            timeout: Duration::from_millis(500),
            prefetch: PREFETCH,
            ..Default::default()
        },
        vec![Route {
            alias: STREAM.into(),
            stream: first_receipt.stream.clone(),
        }],
    )
    .await
    .unwrap();
    let mut admin = client.get_multiplexed_async_connection().await.unwrap();
    let admin_id: i64 = redis::cmd("CLIENT")
        .arg("ID")
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_ne!(old_id, admin_id);

    let mut host = Host::new(WAIT).unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let (send, mut old_entries) = mpsc::channel(4);
    lost.native_ack(settings())
        .unwrap()
        .attach(&mut host, "old-socket", move |message| {
            let (gate, send) = (gate.clone(), send.clone());
            async move {
                assert_eq!(message.source, binding());
                assert_eq!(message.attempt, 1);
                let Order(value) = message.envelope.decode().unwrap();
                send.send((value, message.entry_id)).await.unwrap();
                if value == 1 {
                    gate.acquire().await.unwrap().forget();
                }
                NativeDisposition::Complete
            }
        })
        .unwrap();
    let old = tokio::spawn(host.run());
    assert_eq!(
        timeout(WAIT, old_entries.recv()).await.unwrap(),
        Some((1, first_receipt.id.clone()))
    );
    let follower = envelope(2, key);
    let follower_receipt = publisher.send(STREAM, &follower).await.unwrap();
    let neighbor = publisher.send(STREAM, &envelope(3, other)).await.unwrap();
    assert_eq!(
        timeout(WAIT, old_entries.recv()).await.unwrap(),
        Some((3, neighbor.id))
    );
    let pending = [first_receipt.id.clone(), follower_receipt.id.clone()];
    wait_pending(&observer, &pending).await;

    let cut: i64 = redis::cmd("CLIENT")
        .arg("KILL")
        .arg("ID")
        .arg(old_id)
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_eq!(cut, 1);
    assert!(matches!(
        timeout(WAIT, old).await.unwrap().unwrap(),
        Err(HostError::ServiceFailed { .. })
    ));
    assert!(
        old_entries.try_recv().is_err(),
        "the old queued handler entered"
    );
    wait_pending(&observer, &pending).await;

    let mut next = Host::new(WAIT).unwrap();
    let stop = next.handle();
    let (send, mut recovered) = mpsc::channel(4);
    replacement
        .native_ack(settings())
        .unwrap()
        .attach(&mut next, "replacement-socket", move |message| {
            let send = send.clone();
            async move {
                assert_eq!(message.source, binding());
                let Order(value) = message.envelope.decode().unwrap();
                send.send((
                    value,
                    message.envelope.id(),
                    message.entry_id,
                    message.attempt,
                ))
                .await
                .unwrap();
                NativeDisposition::Complete
            }
        })
        .unwrap();
    let next = tokio::spawn(next.run());
    let mut seen = [
        timeout(WAIT, recovered.recv()).await.unwrap().unwrap(),
        timeout(WAIT, recovered.recv()).await.unwrap().unwrap(),
    ];
    seen.sort_by_key(|record| record.0);
    assert_eq!(
        seen.each_ref()
            .map(|(value, id, entry, _)| (*value, *id, entry.as_str())),
        [
            (1, first.id(), first_receipt.id.as_str()),
            (2, follower.id(), follower_receipt.id.as_str()),
        ],
    );
    let attempts = seen.map(|(_, _, _, attempt)| attempt);
    assert!(attempts.iter().all(|&attempt| attempt >= 2));
    println!("redis_broker_delivery_counts_after_reclaim={attempts:?}");
    wait_pending(&observer, &[]).await;
    stop.shutdown();
    timeout(WAIT, next).await.unwrap().unwrap().unwrap();
    assert!(recovered.try_recv().is_err());
    let physical: i64 = redis::cmd("XLEN")
        .arg(&first_receipt.stream)
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_eq!(physical, 3);
    println!(
        "redis_owned_socket_killed=1 old_queued_never_invoked=true independent_settled=true recovered_originals=2 physical_xadd_count=3"
    );
}
