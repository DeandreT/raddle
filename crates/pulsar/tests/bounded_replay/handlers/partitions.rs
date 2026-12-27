use std::{collections::BTreeMap, time::Duration};

use raddle_pulsar::Topic;

use super::{
    Arc, Cancellation, ENDPOINT, Envelope, Event, Fixture, InitialPosition, LIVE, Mutex, Notify,
    Transport, WAIT, assert_position, builder, origin, pin, timeout,
};

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn each_partition_replays_its_own_snapshot_without_advancing_the_durable_subscription() {
    let (fixture, connection) = Fixture::new().await;
    let root = &fixture.topic;
    fixture
        .admin
        .put(fixture.admin_topic.join("partitions").unwrap())
        .json(&3)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let partitions = [0, 1, 2].map(|partition| {
        let topic = format!("{}-partition-{partition}", root.as_str());
        let path = topic.strip_prefix("persistent://").unwrap();
        Fixture {
            topic: Topic::try_new(&topic).unwrap(),
            admin: fixture.admin.clone(),
            admin_topic: fixture
                .admin_topic
                .join(&format!("/admin/v2/persistent/{path}/"))
                .unwrap(),
        }
    });
    let [p0, p1, _empty] = &partitions;
    let mut live = connection
        .receiver(root, LIVE, InitialPosition::Earliest)
        .await
        .unwrap();
    let first = connection.publisher("orders", &p0.topic).await.unwrap();
    let second = connection.publisher("orders", &p1.topic).await.unwrap();
    let records = [1, 2, 3, 4, 5, 6].map(|value| {
        Envelope::encode(&Event(value))
            .unwrap()
            .with_header("partition".into(), "999".into())
            .unwrap()
    });
    let mut positions = BTreeMap::new();
    for (partition, history, publisher) in
        [(p0, &records[..3], &first), (p1, &records[3..5], &second)]
    {
        let mut partition_positions = Vec::new();
        for envelope in history {
            publisher.publish("orders", envelope).await.unwrap();
            partition_positions.push(partition.last_position().await);
            let held = live.receive(WAIT).await.unwrap().unwrap();
            assert_eq!(held.topic(), partition.topic.as_str());
            assert_eq!(held.decode().unwrap().id(), envelope.id());
            if envelope.id() != records[1].id() {
                held.complete().await.unwrap();
            }
        }
        positions.insert(partition.topic.as_str(), partition_positions);
    }
    p0.wait_for_subscriptions(|subs| subs[LIVE]["msgBacklog"] == 1)
        .await;
    p1.wait_for_subscriptions(|subs| subs[LIVE]["msgBacklog"] == 0)
        .await;
    let ack_states = [p0.live_ack_state().await, p1.live_ack_state().await];
    assert_ne!(ack_states[0].1, "[]");

    let mut raw = connection.replay(root).await.unwrap();
    assert!(raw.end_message_id().is_none());
    let raw_ends = raw.partition_end_message_ids().clone();
    assert_eq!(raw_ends.keys().copied().collect::<Vec<_>>(), [0, 1]);
    let mut delivered = BTreeMap::<u32, Vec<_>>::new();
    while let Some(message) = raw.read_next().await.unwrap() {
        let id = message.message_id();
        let partition = id.partition.unwrap();
        assert_eq!(
            message.topic(),
            partitions[partition as usize].topic.as_str()
        );
        delivered
            .entry(partition)
            .or_default()
            .push((id, message.decode().unwrap().id()));
    }
    for (index, physical, history) in [(0, p0, &records[..3]), (1, p1, &records[3..5])] {
        let messages = &delivered[&index];
        assert_eq!(messages.len(), history.len());
        for (offset, ((id, logical_id), envelope)) in messages.iter().zip(history).enumerate() {
            assert_position(*id, positions[physical.topic.as_str()][offset]);
            assert_eq!(*logical_id, envelope.id());
        }
        assert_eq!(raw_ends[&index], messages.last().unwrap().0);
    }
    println!("two independent inclusive broker boundaries: {raw_ends:?}; partition 2 empty");

    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let effects = Arc::new(Mutex::new(Vec::new()));
    let mut builder = builder();
    builder
        .handle::<Event, _, _>(ENDPOINT, {
            let (entered, resume, effects) = (entered.clone(), resume.clone(), effects.clone());
            move |event, context| {
                let (entered, resume, effects) = (entered.clone(), resume.clone(), effects.clone());
                async move {
                    assert_eq!(context.origin(), &origin());
                    if event.0 == 1 {
                        entered.notify_one();
                        resume.notified().await;
                    }
                    effects
                        .lock()
                        .unwrap()
                        .push((event.0, context.envelope().id()));
                    Ok(())
                }
            }
        })
        .unwrap();
    let ingress = builder
        .build()
        .bind_inline_ingress(ENDPOINT, origin())
        .unwrap();
    let cancellation = Cancellation::new();
    let mut replay = pin!(connection.replay_handlers(root, &ingress, &cancellation));
    tokio::select! {
        result = &mut replay => panic!("handler replay ended while partition 0 should be active: {result:?}"),
        signal = timeout(WAIT, entered.notified()) => signal.unwrap(),
    }
    assert!(effects.lock().unwrap().is_empty());
    let active = p1.subscriptions().await;
    assert!(active.values().any(|sub| sub["durable"] == false));
    second.publish("orders", &records[5]).await.unwrap();
    let later = p1.last_position().await;
    assert!(later > positions[p1.topic.as_str()][1]);
    resume.notify_one();
    let report = timeout(WAIT, replay).await.unwrap().unwrap();
    assert_eq!(report.messages_replayed, 5);
    assert_eq!(report.end_message_id, None);
    assert_eq!(report.partition_end_message_ids, raw_ends);
    let mut seen = effects.lock().unwrap().clone();
    seen.sort_unstable();
    assert_eq!(
        seen,
        (1..=5)
            .map(|value| (value, records[value as usize - 1].id()))
            .collect::<Vec<_>>()
    );

    for partition in [p0, p1] {
        partition
            .wait_for_subscriptions(|subs| subs.len() == 1 && subs[LIVE]["msgBacklog"] == 1)
            .await;
    }
    assert_eq!(
        [p0.live_ack_state().await, p1.live_ack_state().await],
        ack_states
    );
    live.close().await.unwrap();
    let mut live = connection
        .receiver(root, LIVE, InitialPosition::Latest)
        .await
        .unwrap();
    let mut pending = BTreeMap::from([
        (p0.topic.as_str(), records[1].id()),
        (p1.topic.as_str(), records[5].id()),
    ]);
    for _ in 0..2 {
        let held = live.receive(WAIT).await.unwrap().unwrap();
        assert_eq!(
            pending.remove(held.topic()),
            Some(held.decode().unwrap().id())
        );
        held.complete().await.unwrap();
    }
    assert!(pending.is_empty());
    for partition in [p0, p1] {
        partition
            .wait_for_subscriptions(|subs| {
                subs[LIVE]["msgBacklog"] == 0 && subs[LIVE]["unackedMessages"] == 0
            })
            .await;
    }
    assert!(
        live.receive(Duration::from_millis(200))
            .await
            .unwrap()
            .is_none()
    );
    live.close().await.unwrap();
    first.close().await.unwrap();
    second.close().await.unwrap();
    println!(
        "registered effects included both ends; late partition 1 ID {later:?} excluded while partition 0 was active; durable ACK state {ack_states:?} survived"
    );
}
