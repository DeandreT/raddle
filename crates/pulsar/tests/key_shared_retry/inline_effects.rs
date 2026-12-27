//! Stable membership only: each application awaits inline dispatch before ACK.

use std::sync::Arc;

use raddle::RuntimeBuilder;
use raddle_messaging::{
    BusBuilder, Cancellation, InlineIngress, LocalQueue, QueueMode, QueueSettings, TrustedOrigin,
};
use tokio::sync::{Notify, mpsc};

use super::*;

#[derive(Debug, PartialEq)]
enum Event {
    Enter(&'static str, u32, Uuid),
    Effect(&'static str, u32, Uuid),
}

fn application(
    node: &'static str,
    events: mpsc::UnboundedSender<Event>,
    release: Arc<Notify>,
) -> InlineIngress {
    let mut app = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    app.local("letters", queue).unwrap();
    app.handle::<Letter, _, _>("letters", move |Letter(n), ctx| {
        let events = events.clone();
        let release = release.clone();
        async move {
            let id = ctx.envelope().id();
            events.send(Event::Enter(node, n, id)).unwrap();
            if n == 1 {
                release.notified().await;
            }
            events.send(Event::Effect(node, n, id)).unwrap();
            Ok(())
        }
    })
    .unwrap();
    let origin = TrustedOrigin::authenticated("north", node, None).unwrap();
    app.build().bind_inline_ingress("letters", origin).unwrap()
}

async fn consume(
    receiver: &mut Receiver,
    app: InlineIngress,
    remaining: &AtomicUsize,
) -> Vec<(String, Uuid)> {
    let mut receipts = Vec::new();
    while remaining.load(Ordering::Acquire) != 0 {
        if let Some(held) = receiver.receive(Duration::from_millis(100)).await.unwrap() {
            let envelope = held.decode().unwrap();
            receipts.push((held.partition_key().unwrap().to_owned(), envelope.id()));
            app.dispatch(envelope, &Cancellation::new()).await.unwrap();
            held.complete().await.unwrap();
            assert!(remaining.fetch_sub(1, Ordering::AcqRel) > 0);
        }
    }
    receipts
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace"]
async fn held_inline_handler_allows_peer_progress_before_same_key_follower_enters() {
    use Event::{Effect, Enter};

    let (broker, topic, stats) = fixture("key-inline");
    let producer = Connection::connect(&broker).await.unwrap();
    let left = Connection::connect(&broker).await.unwrap();
    let right = Connection::connect(&broker).await.unwrap();
    let publisher = producer.publisher("letters", &topic).await.unwrap();
    let mut a = left
        .receiver_key_shared(&topic, "workers", InitialPosition::Earliest)
        .await
        .unwrap();
    let mut b = right
        .receiver_key_shared(&topic, "workers", InitialPosition::Earliest)
        .await
        .unwrap();
    let initial = broker_stats(&stats).await;
    let sub = &initial["subscriptions"]["workers"];
    assert_eq!(sub["type"], "Key_Shared");
    assert_eq!(sub["consumers"].as_array().unwrap().len(), 2);

    // Learn two actual assignments without assuming a broker hash or changing membership.
    let mut probes = BTreeSet::new();
    for n in 0..32 {
        let probe = Envelope::encode(&Letter(2 * n)).unwrap();
        let key = format!("group-{n}");
        publisher
            .publish_keyed("letters", &probe, &key)
            .await
            .unwrap();
        probes.insert((key, probe.id()));
    }
    let seen = AtomicUsize::new(0);
    let (first, second) = tokio::time::timeout(WAIT, async {
        tokio::join!(
            drain(&mut a, &topic, &seen, 32),
            drain(&mut b, &topic, &seen, 32)
        )
    })
    .await
    .unwrap();
    assert_eq!(first.len() + second.len(), 32);
    assert_eq!(
        first
            .iter()
            .chain(&second)
            .cloned()
            .collect::<BTreeSet<_>>(),
        probes
    );
    let Some((key, _)) = first.first() else {
        panic!("left consumer received none of the 32 assignment probes");
    };
    let Some((other, _)) = second.first() else {
        panic!("right consumer received none of the 32 assignment probes");
    };
    let (key, other) = (key.clone(), other.clone());
    assert_ne!(key, other);

    let [head, follower, peer] = [1, 2, 3].map(|n| Envelope::encode(&Letter(n)).unwrap());
    let (tx, mut events) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let one = application("left", tx.clone(), release.clone());
    let two = application("right", tx, release.clone());
    let remaining = AtomicUsize::new(3);
    let coordinate = async {
        publisher
            .publish_keyed("letters", &head, &key)
            .await
            .unwrap();
        assert_eq!(events.recv().await, Some(Enter("left", 1, head.id())));
        publisher
            .publish_keyed("letters", &follower, &key)
            .await
            .unwrap();
        publisher
            .publish_keyed("letters", &peer, &other)
            .await
            .unwrap();
        assert_eq!(events.recv().await, Some(Enter("right", 3, peer.id())));
        assert_eq!(events.recv().await, Some(Effect("right", 3, peer.id())));
        release.notify_one();
        assert_eq!(events.recv().await, Some(Effect("left", 1, head.id())));
        assert_eq!(events.recv().await, Some(Enter("left", 2, follower.id())));
        assert_eq!(events.recv().await, Some(Effect("left", 2, follower.id())));
    };
    let (a_ids, b_ids, ()) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            consume(&mut a, one, &remaining),
            consume(&mut b, two, &remaining),
            coordinate
        )
    })
    .await
    .unwrap();
    assert!(events.try_recv().is_err());
    assert_eq!(a_ids, [(key.clone(), head.id()), (key, follower.id())]);
    assert_eq!(b_ids, [(other, peer.id())]);
    a.close().await.unwrap();
    b.close().await.unwrap();
    publisher.close().await.unwrap();
    let final_stats = broker_stats(&stats).await;
    assert_eq!(final_stats["msgInCounter"], 35);
    assert_eq!(final_stats["subscriptions"]["workers"]["msgBacklog"], 0);
}
