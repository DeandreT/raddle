use std::future::pending;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use raddle::RuntimeBuilder;
use raddle_messaging::{
    BusBuilder, BusError, Cancellation, LocalQueue, QueueError, QueueMode, QueueSettings,
    TrustedOrigin,
};
use raddle_pulsar::HandlerReplayError;
use tokio::sync::Notify;

use super::{Envelope, InitialPosition, Map, Transport, timeout};
use super::{Event, Fixture, LIVE, WAIT, assert_position, expect_live};

#[path = "handlers/partitions.rs"]
mod partitions;
#[path = "handlers/ranges.rs"]
mod ranges;

const ENDPOINT: &str = "historical-orders";

fn local_queue(mode: QueueMode) -> LocalQueue {
    LocalQueue::new(QueueSettings {
        mode,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap()
    .0
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("tenant-a", "pulsar-orders", None).unwrap()
}

fn builder() -> BusBuilder {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .local(ENDPOINT, local_queue(QueueMode::Inline))
        .unwrap();
    builder
}

#[test]
fn replay_binding_requires_an_inline_endpoint() {
    let mut builder = builder();
    let (buffered, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    builder.local("buffered", buffered).unwrap();
    let bus = builder.build();
    assert!(bus.bind_inline_ingress(ENDPOINT, origin()).is_ok());
    for refused in ["buffered", "absent"] {
        assert!(matches!(
            bus.bind_inline_ingress(refused, origin()),
            Err(BusError::Invalid(_))
        ));
    }
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn reinvokes_registered_handlers_with_trusted_ingress_and_isolates_the_live_cursor() {
    let (fixture, connection) = Fixture::new().await;
    let topic = &fixture.topic;
    let publisher = connection.publisher("orders", topic).await.unwrap();
    let mut live = connection
        .receiver(topic, LIVE, InitialPosition::Earliest)
        .await
        .unwrap();
    let history = [1, 2, 3].map(|value| {
        Envelope::encode(&Event(value))
            .unwrap()
            .with_header("tenant".into(), "tenant-b".into())
            .unwrap()
            .with_header("source".into(), "untrusted-ingress".into())
            .unwrap()
            .with_header("destination".into(), "wrong-endpoint".into())
            .unwrap()
    });
    for envelope in &history {
        publisher.publish("orders", envelope).await.unwrap();
    }
    let boundary = fixture.last_position().await;
    expect_live(&mut live, &history[0], true).await;
    expect_live(&mut live, &history[1], false).await;
    expect_live(&mut live, &history[2], true).await;
    fixture
        .wait_for_subscriptions(|subs| subs[LIVE]["msgBacklog"] == 1)
        .await;
    let ack_state = fixture.live_ack_state().await;

    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let effects = Arc::new(Mutex::new(Vec::new()));
    let wrong_endpoint_called = Arc::new(AtomicBool::new(false));
    let mut builder = builder();
    builder
        .handle::<Event, _, _>(ENDPOINT, {
            let (entered, resume, effects) = (entered.clone(), resume.clone(), effects.clone());
            move |event, context| {
                let (entered, resume, effects) = (entered.clone(), resume.clone(), effects.clone());
                async move {
                    assert_eq!(context.origin(), &origin());
                    assert!(context.bus().is_some());
                    assert_eq!(context.header::<String>("tenant").unwrap(), "tenant-b");
                    assert_eq!(
                        context.header::<String>("source").unwrap(),
                        "untrusted-ingress"
                    );
                    assert_eq!(
                        context.header::<String>("destination").unwrap(),
                        "wrong-endpoint"
                    );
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
    builder
        .local("wrong-endpoint", local_queue(QueueMode::Inline))
        .unwrap();
    builder
        .handle::<Event, _, _>("wrong-endpoint", {
            let called = wrong_endpoint_called.clone();
            move |_, _| {
                called.store(true, Ordering::Relaxed);
                async { Ok(()) }
            }
        })
        .unwrap();
    builder.route::<Event>("wrong-endpoint").unwrap();
    let ingress = builder
        .build()
        .bind_inline_ingress(ENDPOINT, origin())
        .unwrap();
    let cancellation = Cancellation::new();
    let mut replay = pin!(connection.replay_handlers(topic, &ingress, &cancellation));
    tokio::select! {
        result = &mut replay => panic!("replay returned before the first handler completed: {result:?}"),
        signal = timeout(WAIT, entered.notified()) => signal.unwrap(),
    }
    let subscriptions = fixture.subscriptions().await;
    assert_eq!(subscriptions.len(), 2);
    assert_eq!(subscriptions[LIVE]["durable"], true);
    assert!(subscriptions.values().any(|sub| sub["durable"] == false));
    assert!(effects.lock().unwrap().is_empty());

    let late = Envelope::encode(&Event(4)).unwrap();
    publisher.publish("orders", &late).await.unwrap();
    let late_id = fixture.last_position().await;
    assert!(late_id > boundary);
    resume.notify_one();
    let report = timeout(WAIT, replay).await.unwrap().unwrap();
    assert_eq!(report.messages_replayed, 3);
    assert_position(report.end_message_id.unwrap(), boundary);
    assert_eq!(
        *effects.lock().unwrap(),
        [
            (1, history[0].id()),
            (2, history[1].id()),
            (3, history[2].id())
        ]
    );
    assert!(!wrong_endpoint_called.load(Ordering::Relaxed));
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
        "bound inline effects for history 1–3; report={report:?}; excluded {late_id:?}; \
         ignored forged tenant/source/destination and competing publication route; \
         original durable ACK state {ack_state:?} survived replay and reopen"
    );
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn registered_handler_failure_stops_replay_and_explicit_replay_starts_again() {
    let (fixture, connection) = Fixture::new().await;
    let topic = &fixture.topic;
    let publisher = connection.publisher("orders", topic).await.unwrap();
    let history = [1, 2, 3].map(|value| Envelope::encode(&Event(value)).unwrap());
    for envelope in &history[..2] {
        publisher.publish("orders", envelope).await.unwrap();
    }
    let failed_position = fixture.last_position().await;
    publisher.publish("orders", &history[2]).await.unwrap();
    let effects = Arc::new(Mutex::new(Vec::new()));
    let fail_once = AtomicBool::new(true);
    let mut builder = builder();
    builder
        .handle::<Event, _, _>(ENDPOINT, {
            let effects = effects.clone();
            move |event, _| {
                let effects = effects.clone();
                let fail = event.0 == 2 && fail_once.swap(false, Ordering::Relaxed);
                async move {
                    if fail {
                        return Err(QueueError::Handler);
                    }
                    effects.lock().unwrap().push(event.0);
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
    let Err(HandlerReplayError::Dispatch {
        message_id,
        source: BusError::Queue(QueueError::Handler),
    }) = connection
        .replay_handlers(topic, &ingress, &cancellation)
        .await
    else {
        panic!("expected registered handler failure");
    };
    assert_position(message_id, failed_position);
    assert_eq!(*effects.lock().unwrap(), [1]);
    assert!(!cancellation.is_cancelled());
    fixture.wait_for_subscriptions(Map::is_empty).await;

    let report = connection
        .replay_handlers(topic, &ingress, &cancellation)
        .await
        .unwrap();
    assert_eq!(report.messages_replayed, 3);
    assert_eq!(*effects.lock().unwrap(), [1, 1, 2, 3]);
    publisher.close().await.unwrap();
    println!(
        "failure at {message_id:?} stopped before 3; a new replay repeated the successful prefix"
    );
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn cancellation_drops_an_in_flight_inline_handler_and_preserves_prior_effects() {
    struct InFlight(Arc<AtomicBool>);
    impl Drop for InFlight {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let (fixture, connection) = Fixture::new().await;
    let topic = &fixture.topic;
    let publisher = connection.publisher("orders", topic).await.unwrap();
    for value in [1, 2, 3] {
        publisher
            .publish("orders", &Envelope::encode(&Event(value)).unwrap())
            .await
            .unwrap();
    }
    let effects = Arc::new(Mutex::new(Vec::new()));
    let entered = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let signal = Arc::new(Mutex::new(None));
    let mut builder = builder();
    builder
        .handle::<Event, _, _>(ENDPOINT, {
            let (effects, entered, dropped, signal) = (
                effects.clone(),
                entered.clone(),
                dropped.clone(),
                signal.clone(),
            );
            move |event, context| {
                let (effects, entered, dropped, signal) = (
                    effects.clone(),
                    entered.clone(),
                    dropped.clone(),
                    signal.clone(),
                );
                async move {
                    if event.0 == 2 {
                        let _in_flight = InFlight(dropped);
                        *signal.lock().unwrap() = Some(context.cancellation().clone());
                        entered.notify_one();
                        pending::<()>().await;
                    }
                    effects.lock().unwrap().push(event.0);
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
    let mut replay = pin!(connection.replay_handlers(topic, &ingress, &cancellation));
    tokio::select! {
        result = &mut replay => panic!("replay returned before cancellation: {result:?}"),
        signal = timeout(WAIT, entered.notified()) => signal.unwrap(),
    }
    cancellation.cancel();
    assert!(matches!(
        timeout(WAIT, replay).await.unwrap(),
        Err(HandlerReplayError::Cancelled)
    ));
    assert!(signal.lock().unwrap().as_ref().unwrap().is_cancelled());
    assert!(dropped.load(Ordering::Relaxed));
    assert_eq!(*effects.lock().unwrap(), [1]);
    fixture.wait_for_subscriptions(Map::is_empty).await;
    publisher.close().await.unwrap();
    println!(
        "cancelled inline item 2 while active; item 1 stayed applied, item 3 did not run, reader detached"
    );
}
