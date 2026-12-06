use raddle::RuntimeBuilder;
use raddle_messaging::{
    BusBuilder, BusError, Cancellation, LocalQueue, QueueError, QueueMode, QueueSettings,
    TrustedOrigin,
};
use raddle_pulsar::{Connection, Tail, TailHandlerError};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::{
    Duration, Envelope, Event, Fixture, InitialPosition, LIVE, Transport, Uuid, WAIT, expect_live,
    timeout,
};

struct Listener {
    cancellation: Cancellation,
    task: JoinHandle<Result<(), TailHandlerError>>,
    effects: mpsc::Receiver<(u32, Uuid)>,
}

impl Listener {
    fn start(tail: Tail) -> Self {
        Self::start_failing_on(tail, None)
    }

    fn start_failing_on(tail: Tail, failure: Option<u32>) -> Self {
        let origin = TrustedOrigin::authenticated("fixture-tenant", "hot-tail", None).unwrap();
        let (queue, _runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 1,
            parallelism: 1,
        })
        .unwrap();
        let (send, effects) = mpsc::channel(8);
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.local("live-orders", queue).unwrap();
        builder
            .handle::<Event, _, _>("live-orders", {
                let origin = origin.clone();
                move |event, context| {
                    let send = send.clone();
                    let origin = origin.clone();
                    async move {
                        assert_eq!(context.origin(), &origin);
                        send.send((event.0, context.envelope().id()))
                            .await
                            .map_err(|_| QueueError::Handler)?;
                        if failure == Some(event.0) {
                            return Err(QueueError::Handler);
                        }
                        Ok(())
                    }
                }
            })
            .unwrap();
        let ingress = builder
            .build()
            .bind_inline_ingress("live-orders", origin)
            .unwrap();
        let cancellation = Cancellation::new();
        let signal = cancellation.clone();
        let task = tokio::spawn(async move { tail.listen(&ingress, &signal).await });
        Self {
            cancellation,
            task,
            effects,
        }
    }

    async fn expect(&mut self, value: u32, envelope: &Envelope) {
        assert_eq!(
            timeout(WAIT, self.effects.recv()).await.unwrap(),
            Some((value, envelope.id()))
        );
    }

    async fn stop(mut self) {
        self.cancellation.cancel();
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
        assert_eq!(self.effects.recv().await, None);
    }
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace"]
async fn hot_tail_handler_failure_detaches_without_native_requeue_or_dead_letter() {
    let (fixture, connection) = Fixture::new().await;
    let topic = &fixture.topic;
    let publisher = connection.publisher("orders", topic).await.unwrap();
    let mut durable = connection
        .receiver(topic, LIVE, InitialPosition::Earliest)
        .await
        .unwrap();
    let mut broken =
        Listener::start_failing_on(connection.tail_from_latest(topic).await.unwrap(), Some(1));
    let mut unaffected = Listener::start(connection.tail_from_latest(topic).await.unwrap());
    let initial = fixture.subscriptions().await;
    assert_eq!(initial.len(), 3);
    let first = Envelope::encode(&Event(1)).unwrap();
    publisher.publish("orders", &first).await.unwrap();
    broken.expect(1, &first).await;
    unaffected.expect(1, &first).await;
    assert!(matches!(
        timeout(WAIT, broken.task).await.unwrap().unwrap(),
        Err(TailHandlerError::Dispatch(BusError::Queue(
            QueueError::Handler
        )))
    ));
    assert_eq!(broken.effects.recv().await, None);
    fixture
        .wait_for_subscriptions(|subs| subs.len() == 2 && subs[LIVE]["msgBacklog"] == 1)
        .await;

    let mut reopened = connection.tail_from_latest(topic).await.unwrap();
    assert!(
        reopened
            .receive(Duration::from_millis(300))
            .await
            .unwrap()
            .is_none()
    );
    let mut reopened = Listener::start(reopened);
    let next = Envelope::encode(&Event(2)).unwrap();
    publisher.publish("orders", &next).await.unwrap();
    unaffected.expect(2, &next).await;
    reopened.expect(2, &next).await;
    unaffected.stop().await;
    reopened.stop().await;
    fixture
        .wait_for_subscriptions(|subs| subs.len() == 1 && subs[LIVE]["msgBacklog"] == 2)
        .await;
    assert_eq!(fixture.get("stats").await["msgInCounter"], 2);
    let topics = fixture.get("../").await;
    assert_eq!(topics, serde_json::json!([topic.as_str()]));
    expect_live(&mut durable, &first, true).await;
    expect_live(&mut durable, &next, true).await;
    fixture
        .wait_for_subscriptions(|subs| subs[LIVE]["msgBacklog"] == 0)
        .await;
    durable.close().await.unwrap();
    publisher.close().await.unwrap();
    println!(
        "one hot-tail handler failure detached its non-durable reader; independent and reopened handles processed fresh work, only two source publications existed, no DLQ topic was created"
    );
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn latest_readers_broadcast_live_work_and_fresh_attachment_skips_the_gap() {
    let (fixture, connection) = Fixture::new().await;
    let topic = &fixture.topic;
    let publisher = connection.publisher("orders", topic).await.unwrap();
    let mut durable = connection
        .receiver(topic, LIVE, InitialPosition::Earliest)
        .await
        .unwrap();
    let [first, pending, third, live_one, live_two, gap, after_reopen] =
        [1, 2, 3, 4, 5, 6, 7].map(|value| Envelope::encode(&Event(value)).unwrap());
    for envelope in [&first, &pending, &third] {
        publisher.publish("orders", envelope).await.unwrap();
    }
    expect_live(&mut durable, &first, true).await;
    expect_live(&mut durable, &pending, false).await;
    expect_live(&mut durable, &third, true).await;
    fixture
        .wait_for_subscriptions(|subs| subs[LIVE]["msgBacklog"] == 1)
        .await;
    let ack_state = fixture.live_ack_state().await;

    let peer = Connection::connect(&std::env::var("RADDLE_PULSAR_TEST_URI").unwrap())
        .await
        .unwrap();
    let mut tail_a = connection.tail_from_latest(topic).await.unwrap();
    let mut tail_b = peer.tail_from_latest(topic).await.unwrap();
    let active = fixture.subscriptions().await;
    assert_eq!(active.len(), 3);
    assert_eq!(active[LIVE]["durable"], true);
    assert!(active.iter().all(|(name, entry)| name == LIVE
        || (entry["durable"] == false && entry["consumers"].as_array().unwrap().len() == 1)));
    let idle = Duration::from_millis(200);
    assert!(tail_a.receive(idle).await.unwrap().is_none());
    assert!(tail_b.receive(idle).await.unwrap().is_none());
    let mut a = Listener::start(tail_a);
    let mut b = Listener::start(tail_b);
    for (value, envelope) in [(4, &live_one), (5, &live_two)] {
        publisher.publish("orders", envelope).await.unwrap();
        a.expect(value, envelope).await;
        b.expect(value, envelope).await;
    }
    println!(
        "both independently attached non-durable readers skipped retained 1–3 and handled live 4–5"
    );

    a.stop().await;
    fixture
        .wait_for_subscriptions(|subs| subs.len() == 2 && subs[LIVE]["durable"] == true)
        .await;
    let still_active = fixture.subscriptions().await;
    publisher.publish("orders", &gap).await.unwrap();
    b.expect(6, &gap).await;
    let mut tail_a = connection.tail_from_latest(topic).await.unwrap();
    assert!(tail_a.receive(idle).await.unwrap().is_none());
    let reopened = fixture.subscriptions().await;
    assert_eq!(reopened.len(), 3);
    let reopened_name = reopened
        .keys()
        .find(|name| !still_active.contains_key(*name))
        .unwrap();
    assert!(!active.contains_key(reopened_name));
    assert_eq!(reopened[reopened_name]["durable"], false);
    let mut a = Listener::start(tail_a);
    publisher.publish("orders", &after_reopen).await.unwrap();
    a.expect(7, &after_reopen).await;
    b.expect(7, &after_reopen).await;
    a.stop().await;
    b.stop().await;
    fixture
        .wait_for_subscriptions(|subs| subs.len() == 1 && subs[LIVE]["msgBacklog"] == 5)
        .await;
    assert_eq!(fixture.live_ack_state().await, ack_state);

    durable.close().await.unwrap();
    let mut durable = connection
        .receiver(topic, LIVE, InitialPosition::Latest)
        .await
        .unwrap();
    for envelope in [&pending, &live_one, &live_two, &gap, &after_reopen] {
        expect_live(&mut durable, envelope, true).await;
    }
    fixture
        .wait_for_subscriptions(|subs| {
            subs[LIVE]["msgBacklog"] == 0 && subs[LIVE]["unackedMessages"] == 0
        })
        .await;
    assert!(durable.receive(idle).await.unwrap().is_none());
    durable.close().await.unwrap();
    publisher.close().await.unwrap();
    println!(
        "fresh attachment {reopened_name} skipped the gap 6 and handled 7; the durable cursor \
         kept selective ACK state {ack_state:?} and consumed 2,4–7 on reopen"
    );
}
