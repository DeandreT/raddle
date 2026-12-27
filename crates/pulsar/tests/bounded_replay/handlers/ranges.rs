use std::time::{Duration, SystemTime, UNIX_EPOCH};

use raddle_pulsar::{ReplayBound, ReplayRange};
use uuid::Uuid;

use super::{
    Arc, Cancellation, ENDPOINT, Envelope, Event, Fixture, InitialPosition, LIVE, Mutex, Notify,
    Transport, WAIT, assert_position, builder, expect_live, origin, pin, timeout,
};

fn between(from: ReplayBound, to: ReplayBound) -> ReplayRange {
    ReplayRange {
        from: Some(from),
        to: Some(to),
    }
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn broker_id_and_publish_time_ranges_reinvoke_only_members_and_keep_the_live_cursor() {
    let (fixture, connection) = Fixture::new().await;
    let topic = &fixture.topic;
    let publisher = connection.publisher("orders", topic).await.unwrap();
    let mut live = connection
        .receiver(topic, LIVE, InitialPosition::Earliest)
        .await
        .unwrap();
    let effects = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(Mutex::new(None::<(Arc<Notify>, Arc<Notify>)>));
    let mut builder = builder();
    builder
        .handle::<Event, _, _>(ENDPOINT, {
            let effects = effects.clone();
            let gate = gate.clone();
            move |event, context| {
                let effects = effects.clone();
                let gate = gate.lock().unwrap().take();
                async move {
                    assert_eq!(context.origin(), &origin());
                    if let Some((started, resume)) = gate {
                        started.notify_one();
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
    let empty = connection
        .replay_handlers_in_range(
            topic,
            between(
                ReplayBound::PublishTime(UNIX_EPOCH),
                ReplayBound::PublishTime(SystemTime::now()),
            ),
            &ingress,
            &cancellation,
        )
        .await
        .unwrap();
    assert_eq!((empty.end_message_id, empty.messages_replayed), (None, 0));

    let history = [1, 2, 3, 4, 5].map(|value| {
        let envelope_time = "2001-01-01T00:00:00Z".parse().unwrap();
        Envelope::with_identity(Uuid::new_v4(), envelope_time, &Event(value))
            .unwrap()
            .with_header("publish-time".into(), "0".into())
            .unwrap()
            .with_header("message-id".into(), "0:0".into())
            .unwrap()
    });
    let mut positions = Vec::new();
    for (index, envelope) in history.iter().enumerate() {
        publisher.publish("orders", envelope).await.unwrap();
        positions.push(fixture.last_position().await);
        expect_live(&mut live, envelope, index != 1).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    fixture
        .wait_for_subscriptions(|subs| subs.len() == 1 && subs[LIVE]["msgBacklog"] == 1)
        .await;
    let ack_state = fixture.live_ack_state().await;

    let mut defaults = connection.replay(topic).await.unwrap();
    let snapshot = defaults.end_message_id().unwrap();
    let mut ids = Vec::new();
    let mut times = Vec::new();
    for (envelope, position) in history.iter().zip(positions) {
        let message = defaults.read_next().await.unwrap().unwrap();
        assert_position(message.message_id(), position);
        assert_eq!(message.decode().unwrap().id(), envelope.id());
        ids.push(message.message_id());
        let publish_time = message.publish_time_millis();
        assert!(i128::from(publish_time) > i128::from(envelope.created_at().timestamp_millis()));
        times.push(UNIX_EPOCH + Duration::from_millis(publish_time));
    }
    assert!(defaults.read_next().await.unwrap().is_none());
    assert!(times.windows(2).all(|pair| pair[0] < pair[1]));
    let id = |index: usize| ReplayBound::MessageId(ids[index]);
    let at = |index: usize| ReplayBound::PublishTime(times[index]);
    println!("default replay returned all five retained IDs through {snapshot:?}; times={times:?}");

    let cases = [
        ("inclusive IDs", between(id(1), id(2)), &[2, 3][..]),
        (
            "inclusive publish times",
            between(at(1), at(2)),
            &[2, 3][..],
        ),
        ("time to ID", between(at(2), id(2)), &[3][..]),
        (
            "only upper ID",
            ReplayRange {
                from: None,
                to: Some(id(1)),
            },
            &[1, 2][..],
        ),
        (
            "only lower time",
            ReplayRange {
                from: Some(at(4)),
                to: None,
            },
            &[5][..],
        ),
        ("reversed IDs", between(id(3), id(1)), &[][..]),
        ("reversed times", between(at(3), at(1)), &[][..]),
        (
            "upper time before retained history",
            ReplayRange {
                from: None,
                to: Some(ReplayBound::PublishTime(UNIX_EPOCH)),
            },
            &[][..],
        ),
    ];
    for (label, range, expected) in cases {
        let report = connection
            .replay_handlers_in_range(topic, range, &ingress, &cancellation)
            .await
            .unwrap();
        assert_eq!(report.end_message_id, Some(snapshot), "{label}");
        assert_eq!(report.messages_replayed, expected.len() as u64, "{label}");
        let seen = std::mem::take(&mut *effects.lock().unwrap());
        let expected: Vec<_> = expected
            .iter()
            .map(|&value| (value, history[value as usize - 1].id()))
            .collect();
        assert_eq!(seen, expected, "{label}");
        println!("{label}: registered effects {seen:?}");
    }

    let later_than_snapshot = SystemTime::now() + Duration::from_secs(60);
    let (started, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    *gate.lock().unwrap() = Some((started.clone(), resume.clone()));
    let mut replay = pin!(connection.replay_handlers_in_range(
        topic,
        between(id(1), ReplayBound::PublishTime(later_than_snapshot)),
        &ingress,
        &cancellation,
    ));
    tokio::select! {
        result = &mut replay => panic!("replay returned before its first effect: {result:?}"),
        signal = timeout(WAIT, started.notified()) => signal.unwrap(),
    }
    let late = Envelope::encode(&Event(6)).unwrap();
    publisher.publish("orders", &late).await.unwrap();
    let late_position = fixture.last_position().await;
    assert!(late_position > (snapshot.ledger_id, snapshot.entry_id));
    resume.notify_one();
    let report = timeout(WAIT, replay).await.unwrap().unwrap();
    assert_eq!(report.end_message_id, Some(snapshot));
    assert_eq!(report.messages_replayed, 4);
    let expected: Vec<_> = (2..=5)
        .map(|value| (value, history[value as usize - 1].id()))
        .collect();
    assert_eq!(*effects.lock().unwrap(), expected);

    let mut through_late = connection
        .replay_range(
            topic,
            ReplayRange {
                from: Some(at(4)),
                to: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        through_late
            .read_next()
            .await
            .unwrap()
            .unwrap()
            .message_id(),
        snapshot
    );
    let late_message = through_late.read_next().await.unwrap().unwrap();
    assert_position(late_message.message_id(), late_position);
    assert!(
        UNIX_EPOCH + Duration::from_millis(late_message.publish_time_millis())
            <= later_than_snapshot
    );
    assert!(through_late.read_next().await.unwrap().is_none());

    fixture
        .wait_for_subscriptions(|subs| subs.len() == 1 && subs[LIVE]["msgBacklog"] == 2)
        .await;
    assert_eq!(fixture.live_ack_state().await, ack_state);
    live.close().await.unwrap();
    let mut live = connection
        .receiver(topic, LIVE, InitialPosition::Latest)
        .await
        .unwrap();
    expect_live(&mut live, &history[1], true).await;
    expect_live(&mut live, &late, true).await;
    fixture
        .wait_for_subscriptions(|subs| {
            subs[LIVE]["msgBacklog"] == 0 && subs[LIVE]["unackedMessages"] == 0
        })
        .await;
    live.close().await.unwrap();
    publisher.close().await.unwrap();
    println!(
        "mixed ID/time range excluded later in-range publish {late_position:?}; durable ACK state {ack_state:?} preserved"
    );
}
