//! Tracked handler outcomes through the normal bus, including native loopback routing.
#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::routing::EndpointAlias;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::routing::{MessageDeclaration, MessageRole, MessageSelector, RoutingConfig};
use raddle_messaging::tracking::{ActivityKind, ExecuteError, TrackingOptions, WaitError};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageBus, MessageContext, QueueError, QueueMode,
    QueueSettings, TrustedOrigin,
};
use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Publisher, Receiver};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const BUDGET: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
struct Start(u32);

impl WireMessage for Start {
    const NAME: &'static str = "test.start";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Child(u32);

impl WireMessage for Child {
    const NAME: &'static str = "test.child";
    const VERSION: u32 = 2;
}

#[derive(Serialize, Deserialize)]
struct EarlierChild(u32);

impl WireMessage for EarlierChild {
    const NAME: &'static str = Child::NAME;
    const VERSION: u32 = 1;
}

fn origin(tenant: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated(tenant, "tracking-fixture", None).unwrap()
}

fn queue(mode: QueueMode) -> QueueSettings {
    QueueSettings {
        mode,
        capacity: 4,
        parallelism: 1,
    }
}

#[tokio::test(start_paused = true)]
async fn missing_local_handler_preserves_actual_destination_and_does_not_match_wait() {
    let (local, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("fixture", local).unwrap();
    builder
        .handle("fixture", |_: Child, _| async { Ok(()) })
        .unwrap();
    builder.route::<EarlierChild>("fixture").unwrap();
    let bus = builder.build();
    let session = bus
        .track_activity_with(
            TrackingOptions::default().ignore(|_, ctx| ctx.origin().tenant() == "ignored"),
        )
        .unwrap();
    assert!(matches!(
        bus.send_to("unknown", &EarlierChild(1), origin("seen"))
            .await,
        Err(BusError::Invalid("unknown endpoint"))
    ));
    let correlation = Uuid::new_v4();
    let causation = Uuid::new_v4();
    let earlier = Envelope::encode(&EarlierChild(1))
        .unwrap()
        .correlated(correlation, causation)
        .unwrap();
    for tenant in ["ignored", "seen"] {
        let input = MessageContext::new(origin(tenant), earlier.clone(), Utc::now());
        assert!(matches!(
            bus.dispatch(input, true).await,
            Err(BusError::Invalid("local route has no handler"))
        ));
    }
    let history = session.history();
    let [record] = history.records.as_slice() else {
        panic!("expected one missing-handler record: {history:?}");
    };
    assert_eq!(record.kind, ActivityKind::NoHandler);
    assert_eq!(record.endpoint, "fixture");
    assert_eq!(record.message_id, earlier.id());
    assert_eq!(record.delivery_id, None);
    assert_eq!(record.contract, EarlierChild::NAME);
    assert_eq!(record.version, EarlierChild::VERSION);
    assert_eq!(record.correlation_id, Some(correlation));
    assert_eq!(record.causation_id, Some(causation));
    assert!(matches!(
        session
            .wait_for_message::<EarlierChild>(Duration::from_millis(10))
            .await,
        Err(WaitError::TimedOut { .. })
    ));

    session
        .execute_and_wait(BUDGET, bus.send_to("fixture", &Child(2), origin("ignored")))
        .await
        .unwrap();
    let history = session.history();
    assert_eq!(history.records.len(), 2);
    assert_eq!(history.records[1].kind, ActivityKind::Dispatched);
    assert_eq!(history.records[1].endpoint, "fixture");

    bus.send_to("fixture", &Child(3), origin("seen"))
        .await
        .unwrap();
    let handled = session.wait_for_message::<Child>(BUDGET).await.unwrap();
    assert_eq!(handled.kind, ActivityKind::Succeeded);
    assert_eq!(handled.endpoint, "fixture");
}

#[tokio::test(start_paused = true)]
async fn local_routed_projection_tracks_the_transformed_contract_and_causation() {
    let (projection_queue, runner) = LocalQueue::new(queue(QueueMode::Buffered)).unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    let shutdown = host.handle();
    runner.attach(&mut host, "projection").unwrap();
    let host_task = tokio::spawn(host.run());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("projection", projection_queue).unwrap();
    builder
        .handle("projection", {
            let (entered, release) = (entered.clone(), release.clone());
            move |child: Child, context: MessageContext| {
                let (entered, release) = (entered.clone(), release.clone());
                async move {
                    assert_eq!(child.0, 8);
                    if context.origin().tenant() == "wanted" {
                        entered.notify_one();
                        release.notified().await;
                    }
                    Ok(())
                }
            }
        })
        .unwrap();
    let mut routes = RoutingConfig::default();
    routes
        .declare(MessageDeclaration::of::<Start>(MessageRole::Outgoing).unwrap())
        .unwrap();
    routes
        .declare(MessageDeclaration::of::<Child>(MessageRole::Outgoing).unwrap())
        .unwrap();
    routes
        .transform::<Start, Child>("project-child", 1, |start| Ok(Child(start.0 + 1)))
        .unwrap();
    routes
        .rule(
            "deliver-child",
            "Deliver only the projected contract",
            MessageSelector::exact::<Child>().unwrap(),
            vec![EndpointAlias::try_new("projection").unwrap()],
        )
        .unwrap();
    let bus = builder.build_routed(routes).unwrap();
    let session = bus
        .track_activity_with(
            raddle_messaging::tracking::TrackingOptions::default().ignore(|endpoint, context| {
                endpoint == "projection" && context.origin().tenant() == "other"
            }),
        )
        .unwrap();
    let correlation = uuid::Uuid::new_v4();
    let causation = uuid::Uuid::new_v4();
    let root = Envelope::encode(&Start(7))
        .unwrap()
        .correlated(correlation, causation)
        .unwrap();
    for tenant in ["other", "wanted"] {
        bus.dispatch(
            MessageContext::new(origin(tenant), root.clone(), Utc::now()),
            true,
        )
        .await
        .unwrap();
    }
    tokio::time::timeout(BUDGET, entered.notified())
        .await
        .unwrap();
    let history = session.history();
    let [received] = history.records.as_slice() else {
        panic!("only the wanted tenant should be observable: {history:?}");
    };
    assert_eq!(received.kind, ActivityKind::Received);
    assert_eq!(
        (received.contract.as_str(), received.version),
        (Child::NAME, Child::VERSION)
    );
    assert_ne!(received.message_id, root.id());
    assert_eq!(received.correlation_id, Some(correlation));
    assert_eq!(received.causation_id, Some(causation));
    assert!(matches!(
        session
            .wait_for_message::<Child>(Duration::from_millis(10))
            .await,
        Err(WaitError::TimedOut { .. })
    ));
    release.notify_one();
    let completed = session.wait_for_message::<Child>(BUDGET).await.unwrap();
    assert_eq!(completed.kind, ActivityKind::Succeeded);
    assert_eq!(completed.message_id, received.message_id);
    assert!(matches!(
        session.wait_for_message::<Start>(Duration::ZERO).await,
        Err(WaitError::TimedOut { .. })
    ));
    shutdown.shutdown();
    tokio::time::timeout(BUDGET, host_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn waits_for_registered_child_outcome_not_receipt_or_another_version() {
    let (root_queue, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    let (child_queue, child_runner) = LocalQueue::new(queue(QueueMode::Buffered)).unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut host = Host::new(BUDGET).unwrap();
    child_runner.attach(&mut host, "child").unwrap();
    let shutdown = host.handle();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("start", root_queue.clone()).unwrap();
    builder.local("earlier", root_queue).unwrap();
    builder.local("child", child_queue).unwrap();
    builder.route::<Start>("start").unwrap();
    builder.route::<EarlierChild>("earlier").unwrap();
    builder.route::<Child>("child").unwrap();
    builder
        .handle(
            "start",
            |start: Start, context: MessageContext| async move {
                let child = context
                    .outgoing(Envelope::encode(&Child(start.0)).unwrap(), &BTreeSet::new())
                    .unwrap();
                let output = MessageContext::new(context.origin().clone(), child, Utc::now());
                context
                    .bus()
                    .unwrap()
                    .dispatch(output, true)
                    .await
                    .map_err(|_| QueueError::Handler)
            },
        )
        .unwrap();
    builder
        .handle("earlier", |_: EarlierChild, _| async { Ok(()) })
        .unwrap();
    builder
        .handle("child", {
            let (entered, release) = (entered.clone(), release.clone());
            move |child: Child, _| {
                let (entered, release) = (entered.clone(), release.clone());
                async move {
                    assert_eq!(child.0, 7);
                    entered.notify_one();
                    release.notified().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let bus = builder.build();
    let host_task = tokio::spawn(host.run());
    let session = bus.track_activity().unwrap();

    bus.publish(&EarlierChild(7), origin("other-tenant"))
        .await
        .unwrap();
    assert_eq!(
        session
            .wait_for_message::<EarlierChild>(BUDGET)
            .await
            .unwrap()
            .kind,
        ActivityKind::Succeeded
    );
    bus.send(&Start(7), origin("tenant")).await.unwrap();
    tokio::time::timeout(BUDGET, entered.notified())
        .await
        .unwrap();
    assert!(matches!(
        session
            .wait_for_message::<Child>(Duration::from_millis(25))
            .await,
        Err(WaitError::TimedOut {
            contract: Child::NAME,
            version: Child::VERSION
        })
    ));
    let pending = session.history();
    let root = pending
        .records
        .iter()
        .find(|event| event.contract == Start::NAME && event.kind == ActivityKind::Succeeded)
        .unwrap();
    let child = pending
        .records
        .iter()
        .find(|event| event.contract == Child::NAME && event.version == Child::VERSION)
        .unwrap();
    assert_eq!(child.kind, ActivityKind::Received);
    assert_eq!(child.correlation_id, Some(root.message_id));
    assert_eq!(child.causation_id, Some(root.message_id));
    assert_ne!(child.message_id, root.message_id);

    let ((), completed) = tokio::join!(
        async { release.notify_one() },
        session.wait_for_message::<Child>(BUDGET)
    );
    let completed = completed.unwrap();
    assert_eq!(completed.kind, ActivityKind::Succeeded);
    assert_eq!(completed.message_id, child.message_id);
    assert_eq!(
        session
            .history()
            .records
            .into_iter()
            .filter(|event| event.message_id == child.message_id)
            .map(|event| event.kind)
            .collect::<Vec<_>>(),
        [ActivityKind::Received, ActivityKind::Succeeded]
    );
    shutdown.shutdown();
    tokio::time::timeout(BUDGET, host_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn failure_matches_only_on_the_selected_bus_and_history_is_session_local() {
    let build_bus = || {
        let (queue, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.local("child", queue).unwrap();
        builder.route::<Child>("child").unwrap();
        builder
            .handle("child", |_: Child, _| async { Err(QueueError::Handler) })
            .unwrap();
        builder.build()
    };
    let bus = build_bus();
    let other = build_bus();
    let session = bus.track_activity().unwrap();
    let clone = bus.clone();
    assert!(clone.track_activity().is_err());
    assert!(matches!(
        other.send(&Child(9), origin("another-tenant")).await,
        Err(BusError::Queue(QueueError::Handler))
    ));
    assert!(matches!(
        session.wait_for_message::<Child>(Duration::ZERO).await,
        Err(WaitError::TimedOut { .. })
    ));
    assert!(session.history().records.is_empty());
    assert!(matches!(
        clone.send(&Child(9), origin("another-tenant")).await,
        Err(BusError::Queue(QueueError::Handler))
    ));
    let result = session.wait_for_message::<Child>(BUDGET).await.unwrap();
    assert_eq!(result.kind, ActivityKind::Failed);
    assert_eq!(result.causation_id, None);
    assert_eq!(session.history().records.len(), 2);
    drop(session);
    let next = bus.track_activity().unwrap();
    assert!(next.history().records.is_empty());
}

#[tokio::test(start_paused = true)]
async fn action_and_automatic_drain_share_one_deadline() {
    let (queue, runner) = LocalQueue::new(queue(QueueMode::Buffered)).unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    runner.attach(&mut host, "children").unwrap();
    let shutdown = host.handle();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("children", queue).unwrap();
    builder.route::<Child>("children").unwrap();
    builder
        .handle("children", |_: Child, _| async { Ok(()) })
        .unwrap();
    let bus = builder.build();
    let session = bus.track_activity().unwrap();
    let action = async || {
        tokio::time::sleep(Duration::from_secs(3)).await;
        bus.send(&Child(1), origin("fixture")).await
    };
    let start = tokio::time::Instant::now();
    assert!(matches!(
        session
            .execute_and_wait_with_deadline(BUDGET, action())
            .await,
        Err(ExecuteError::ActivityTimedOut)
    ));
    assert_eq!(start.elapsed(), BUDGET);
    let admitted = session.history().records[0].clone();
    assert_eq!(admitted.kind, ActivityKind::Dispatched);
    let start = tokio::time::Instant::now();
    assert!(matches!(
        session.execute_and_wait(BUDGET, action()).await,
        Err(ExecuteError::ActivityTimedOut)
    ));
    assert_eq!(start.elapsed(), BUDGET + Duration::from_secs(3));
    let task = tokio::spawn(host.run());
    let done = session.wait_for_message::<Child>(BUDGET).await.unwrap();
    assert_eq!(done.message_id, admitted.message_id);
    assert_eq!(done.kind, ActivityKind::Succeeded);
    session
        .execute_and_wait_with_deadline(BUDGET, bus.send(&Child(2), origin("fixture")))
        .await
        .unwrap();
    shutdown.shutdown();
    tokio::time::timeout(BUDGET, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn execute_and_wait_includes_queued_and_running_children_after_action_returns() {
    let (root_queue, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    let (child_queue, runner) = LocalQueue::new(queue(QueueMode::Buffered)).unwrap();
    child_queue.pause().unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    runner.attach(&mut host, "children").unwrap();
    let shutdown = host.handle();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("root", root_queue).unwrap();
    builder.local("children", child_queue.clone()).unwrap();
    builder.route::<Start>("root").unwrap();
    builder.route::<Child>("children").unwrap();
    builder
        .handle("root", |start: Start, context: MessageContext| async move {
            let envelope = context
                .outgoing(Envelope::encode(&Child(start.0)).unwrap(), &BTreeSet::new())
                .unwrap();
            context
                .bus()
                .unwrap()
                .dispatch(
                    MessageContext::new(context.origin().clone(), envelope, Utc::now()),
                    true,
                )
                .await
                .map_err(|_| QueueError::Handler)
        })
        .unwrap();
    builder
        .handle("children", {
            let (entered, release) = (entered.clone(), release.clone());
            move |child: Child, _| {
                let (entered, release) = (entered.clone(), release.clone());
                async move {
                    entered.notify_one();
                    release.notified().await;
                    if child.0 == 2 {
                        return Err(QueueError::Handler);
                    }
                    Ok(())
                }
            }
        })
        .unwrap();
    let bus = builder.build();
    let host_task = tokio::spawn(host.run());
    let session = bus.track_activity().unwrap();

    let action_done = Notify::new();
    let completion = session.execute_and_wait(BUDGET, async {
        bus.send(&Start(1), origin("root-tenant")).await?;
        // This independent envelope is on the same bus, with no root/tenant match.
        bus.send(&Child(3), origin("other-tenant")).await?;
        action_done.notify_one();
        Ok::<_, BusError>("action value")
    });
    tokio::pin!(completion);
    assert!(futures_util::poll!(&mut completion).is_pending());
    tokio::time::timeout(BUDGET, action_done.notified())
        .await
        .unwrap();
    let queued = session.history();
    let children: Vec<_> = queued
        .records
        .iter()
        .filter(|r| r.contract == Child::NAME)
        .collect();
    assert_eq!(children.len(), 2);
    assert!(children.iter().all(|r| r.kind == ActivityKind::Dispatched));
    assert!(children[0].causation_id.is_some());
    assert_eq!(children[1].causation_id, None);
    println!("action returned with two tracked children queued; neither handler had entered");

    child_queue.resume();
    tokio::time::timeout(BUDGET, entered.notified())
        .await
        .unwrap();
    assert!(futures_util::poll!(&mut completion).is_pending());
    release.notify_one();
    tokio::time::timeout(BUDGET, entered.notified())
        .await
        .unwrap();
    assert!(futures_util::poll!(&mut completion).is_pending());
    release.notify_one();
    assert_eq!(completion.await.unwrap(), "action value");
    let finished = session.history();
    for child in children {
        assert!(
            finished
                .records
                .iter()
                .any(|r| { r.message_id == child.message_id && r.kind == ActivityKind::Succeeded })
        );
    }
    assert_eq!(
        session
            .wait_for_message::<Child>(BUDGET)
            .await
            .unwrap()
            .kind,
        ActivityKind::Succeeded
    );
    println!("completion waited for both handler outcomes, including the independent tenant");

    let short = Duration::from_millis(25);
    let action_delay = Duration::from_millis(20);
    let started = tokio::time::Instant::now();
    assert!(matches!(
        session
            .execute_and_wait(short, async {
                tokio::time::sleep(action_delay).await;
                bus.send(&Start(2), origin("root-tenant")).await
            })
            .await,
        Err(ExecuteError::ActivityTimedOut)
    ));
    assert!(started.elapsed() >= action_delay + short);
    let timed_out = session.history();
    let waiting = timed_out.records.last().unwrap();
    assert_eq!(
        (waiting.contract.as_str(), waiting.kind),
        (Child::NAME, ActivityKind::Received)
    );
    // Start a new operation while the old child is still active. Its late
    // failure must not be attributed to the new operation.
    tokio::time::timeout(BUDGET, entered.notified())
        .await
        .unwrap();
    let fresh = session.execute_and_wait(BUDGET, async {
        bus.send(&Start(4), origin("root-tenant")).await?;
        release.notify_one();
        tokio::time::timeout(BUDGET, entered.notified())
            .await
            .unwrap();
        release.notify_one();
        Ok::<_, BusError>(())
    });
    fresh.await.unwrap();
    assert!(
        session
            .history()
            .records
            .iter()
            .any(|r| r.message_id == waiting.message_id && r.kind == ActivityKind::Failed)
    );
    println!(
        "separate action and activity budgets; timeout retained history and late failure did not leak into the next operation"
    );

    let failed = session.execute_and_wait(BUDGET, async {
        bus.send(&Start(2), origin("root-tenant")).await?;
        release.notify_one();
        Ok::<_, BusError>(())
    });
    assert!(matches!(failed.await, Err(ExecuteError::DeliveryFailed)));
    assert!(matches!(
        session
            .execute_and_wait(short, std::future::pending::<Result<(), BusError>>())
            .await,
        Err(ExecuteError::ActionTimedOut)
    ));
    assert!(matches!(
        session
            .execute_and_wait(BUDGET, async { Err::<(), _>("fixture error") })
            .await,
        Err(ExecuteError::Action("fixture error"))
    ));
    shutdown.shutdown();
    tokio::time::timeout(BUDGET, host_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn execute_and_wait_keeps_returned_children_pending_through_admission() {
    struct GatedPublication {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl Transport for GatedPublication {
        async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }

    let (parent, parent_runner) = LocalQueue::new(queue(QueueMode::Buffered)).unwrap();
    let (child, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    parent_runner.attach(&mut host, "parent").unwrap();
    let shutdown = host.handle();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("parent", parent).unwrap();
    builder.local("child", child).unwrap();
    builder
        .remote(
            "publication",
            GatedPublication {
                entered: entered.clone(),
                release: release.clone(),
            },
        )
        .unwrap();
    builder.route::<Start>("parent").unwrap();
    builder.route::<EarlierChild>("publication").unwrap();
    builder.route::<Child>("child").unwrap();
    builder
        .handle_returning("parent", |Start(value), _| async move {
            Ok((EarlierChild(value), Child(value)))
        })
        .unwrap();
    builder
        .handle("child", |_: Child, _| async { Ok(()) })
        .unwrap();
    let bus = builder.build();
    let host_task = tokio::spawn(host.run());
    let session = bus.track_activity().unwrap();
    let completion = session.execute_and_wait(BUDGET, bus.send(&Start(1), origin("return-tenant")));
    tokio::pin!(completion);
    assert!(futures_util::poll!(&mut completion).is_pending());
    tokio::time::timeout(BUDGET, entered.notified())
        .await
        .unwrap();
    // The handler returned, but its first publication is awaiting confirmation.
    // The returned local child has not entered dispatch yet.
    assert!(futures_util::poll!(&mut completion).is_pending());
    assert!(
        session
            .history()
            .records
            .iter()
            .all(|record| record.contract != Child::NAME)
    );
    release.notify_one();
    completion.await.unwrap();
    let history = session.history();
    let parent = history
        .records
        .iter()
        .find(|record| record.contract == Start::NAME && record.kind == ActivityKind::Dispatched)
        .unwrap();
    assert!(history.records.iter().any(|record| {
        record.contract == Child::NAME
            && record.kind == ActivityKind::Succeeded
            && record.causation_id == Some(parent.message_id)
    }));
    shutdown.shutdown();
    tokio::time::timeout(BUDGET, host_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn execute_and_wait_reports_deliveries_lost_before_handler_entry() {
    #[derive(Serialize, Deserialize)]
    struct InvalidChild(String);

    impl WireMessage for InvalidChild {
        const NAME: &'static str = Child::NAME;
        const VERSION: u32 = Child::VERSION;
    }

    let (closed, runner) = LocalQueue::new(queue(QueueMode::Buffered)).unwrap();
    drop(runner);
    let (inline, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("closed", closed).unwrap();
    builder.local("inline", inline).unwrap();
    for endpoint in ["closed", "inline"] {
        builder
            .handle(endpoint, |_: Child, _| async { Ok(()) })
            .unwrap();
    }
    let bus = builder.build();
    let session = bus.track_activity().unwrap();

    assert!(matches!(
        session
            .execute_and_wait(BUDGET, async {
                assert!(matches!(
                    bus.send_to("closed", &Child(1), origin("tenant")).await,
                    Err(BusError::Queue(QueueError::Closed))
                ));
                assert!(matches!(
                    bus.send_to("inline", &InvalidChild("invalid".into()), origin("tenant"))
                        .await,
                    Err(BusError::Queue(QueueError::Handler))
                ));
                Ok::<_, BusError>(())
            })
            .await,
        Err(ExecuteError::DeliveryFailed)
    ));
    let history = session.history();
    let [queued, unqueued, undecoded, rejected] = history.records.as_slice() else {
        panic!("expected two dispatches and two abandoned deliveries");
    };
    for (dispatch, abandoned) in [(queued, unqueued), (undecoded, rejected)] {
        assert_eq!(dispatch.kind, ActivityKind::Dispatched);
        assert_eq!(abandoned.kind, ActivityKind::Abandoned);
        assert_eq!(dispatch.message_id, abandoned.message_id);
    }
    assert!(matches!(
        session.wait_for_message::<Child>(Duration::ZERO).await,
        Err(WaitError::TimedOut { .. })
    ));
    println!("closed admission and decode rejection both settled without a typed outcome");
}

#[tokio::test(start_paused = true)]
async fn execute_and_wait_reports_truncation_and_preserves_retained_typed_outcomes() {
    let (inline, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("child", inline).unwrap();
    builder.route::<Child>("child").unwrap();
    builder
        .handle("child", |_: Child, _| async { Ok(()) })
        .unwrap();
    let bus = builder.build();
    let session = bus.track_activity().unwrap();

    assert!(matches!(
        session
            .execute_and_wait(BUDGET, async {
                // Each inline delivery contributes dispatch, receipt, and success.
                for _ in 0..342 {
                    bus.send(&Child(1), origin("tenant")).await?;
                }
                Ok::<_, BusError>(())
            })
            .await,
        Err(ExecuteError::HistoryFull)
    ));
    let history = session.history();
    assert!(history.truncated);
    assert_eq!(history.records.len(), 1024);
    assert_eq!(history.records[1023].kind, ActivityKind::Dispatched);
    assert_eq!(
        session.wait_for_message::<Child>(BUDGET).await.unwrap(),
        history.records[2]
    );
    println!("history retained the first 1024 records and existing typed outcomes");
}

#[tokio::test(start_paused = true)]
async fn explicit_condition_uses_only_new_matches_and_shares_the_action_deadline() {
    let bus = inline_child_bus();
    let recipient = inline_child_bus();
    let mut session = bus.track_activity().unwrap();
    session.also_track(&recipient).unwrap();
    let correlation = Uuid::new_v4();
    async fn transmit(bus: &MessageBus, correlation: Uuid) -> Result<Uuid, BusError> {
        let message = Envelope::encode(&Child(42))?.correlated(correlation, correlation)?;
        let id = message.id();
        bus.dispatch(
            MessageContext::new(origin("fixture"), message, Utc::now()),
            true,
        )
        .await?;
        Ok(id)
    }
    let old = transmit(&recipient, correlation).await.unwrap();
    let ((other, actual), matched) = session
        .execute_with_condition(
            BUDGET,
            async {
                let other = transmit(&bus, correlation).await?;
                transmit(&recipient, Uuid::new_v4()).await?;
                Ok::<_, BusError>((other, transmit(&recipient, correlation).await?))
            },
            async |condition| {
                condition
                    .wait_for_at::<Child>(&recipient, correlation, ActivityKind::Succeeded)
                    .await
            },
        )
        .await
        .unwrap();
    assert_ne!(actual, old);
    assert_ne!(actual, other);
    assert_eq!(matched.message_id, actual);
    assert!(matched.was_observed_at(&recipient));

    let started = tokio::time::Instant::now();
    let result = session
        .execute_with_condition(
            BUDGET,
            async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                Ok::<_, BusError>(())
            },
            async |condition| {
                assert_eq!(condition.remaining(), Duration::from_secs(2));
                condition
                    .wait_for_at::<Child>(&recipient, correlation, ActivityKind::Succeeded)
                    .await
            },
        )
        .await;
    assert!(matches!(
        result,
        Err(ExecuteError::ActivityTimedOut
            | ExecuteError::Condition(WaitError::ActivityTimedOut { .. }))
    ));
    assert_eq!(started.elapsed(), BUDGET);
}

#[tokio::test(start_paused = true)]
async fn same_correlation_other_tenant_cannot_complete_selected_wait() {
    let bus = inline_child_bus();
    let correlation = Uuid::new_v4();
    let send = |tenant: &'static str| {
        let message = Envelope::encode(&Child(42))
            .unwrap()
            .correlated(correlation, correlation)
            .unwrap();
        let id = message.id();
        let dispatch = bus.dispatch(
            MessageContext::new(origin(tenant), message, Utc::now()),
            true,
        );
        async move { dispatch.await.map(|_| id) }
    };
    let session = bus
        .track_activity_with(TrackingOptions::default().completion_tenant("selected"))
        .unwrap();
    let ((peer, selected), matched) = session
        .execute_with_condition(
            BUDGET,
            async { Ok::<_, BusError>((send("peer").await?, send("selected").await?)) },
            async |condition| {
                condition
                    .wait_for_at::<Child>(&bus, correlation, ActivityKind::Succeeded)
                    .await
            },
        )
        .await
        .unwrap();
    assert_eq!(matched.message_id, selected);
    assert_eq!(
        session
            .wait_for_message::<Child>(BUDGET)
            .await
            .unwrap()
            .message_id,
        peer
    );
    let missing = session
        .execute_with_condition(BUDGET, send("peer"), async |condition| {
            condition
                .wait_for_at::<Child>(&bus, correlation, ActivityKind::Succeeded)
                .await
        })
        .await;
    assert!(matches!(
        missing,
        Err(ExecuteError::ActivityTimedOut
            | ExecuteError::Condition(WaitError::ActivityTimedOut { .. }))
    ));
    drop(session);
    let (peer, matched) = bus
        .track_activity()
        .unwrap()
        .execute_with_condition(BUDGET, send("peer"), async |condition| {
            condition
                .wait_for_at::<Child>(&bus, correlation, ActivityKind::Succeeded)
                .await
        })
        .await
        .unwrap();
    assert_eq!(matched.message_id, peer);
}

#[tokio::test(start_paused = true)]
async fn tenant_completion_keeps_peer_acknowledgements_in_history() {
    struct PublisherAck;
    impl Transport for PublisherAck {
        async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
            Ok(())
        }
    }
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("publisher", PublisherAck).unwrap();
    builder.route::<Child>("publisher").unwrap();
    let bus = builder.build();
    let session = bus
        .track_activity_with(
            TrackingOptions::default()
                .completion_tenant("selected")
                .ignore_message::<Child>(),
        )
        .unwrap();
    let correlation = Uuid::new_v4();
    let (_, matched) = session
        .execute_with_condition(
            BUDGET,
            async {
                for tenant in ["peer", "selected"] {
                    let message =
                        Envelope::encode(&Child(42))?.correlated(correlation, correlation)?;
                    bus.dispatch(
                        MessageContext::new(origin(tenant), message, Utc::now()),
                        true,
                    )
                    .await?;
                }
                Ok::<_, BusError>(())
            },
            async |condition| {
                condition
                    .wait_for_at::<Child>(&bus, correlation, ActivityKind::Acknowledged)
                    .await
            },
        )
        .await
        .unwrap();
    let history = session.history();
    assert_eq!(history.records.len(), 2);
    assert_eq!(history.records[0].kind, ActivityKind::Acknowledged);
    assert_ne!(history.records[0].message_id, matched.message_id);
    assert_eq!(history.records[1], matched);
}

fn inline_child_bus() -> MessageBus {
    let (inline, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("child", inline).unwrap();
    builder.route::<Child>("child").unwrap();
    builder
        .handle("child", |_: Child, _| async { Ok(()) })
        .unwrap();
    builder.build()
}

struct LoopbackIngress(MessageBus);

impl Consumer for LoopbackIngress {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        let context = MessageContext::new(origin("configured-peer"), envelope, Utc::now());
        match self.0.dispatch(context, true).await {
            Ok(()) => Delivery::Accepted,
            Err(_) => Delivery::Retry,
        }
    }
}

#[tokio::test]
async fn enrolled_runtime_waits_for_the_original_terminal_outcome_over_tcp() {
    let (buffered, runner) = LocalQueue::new(queue(QueueMode::Buffered)).unwrap();
    buffered.pause().unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    runner.attach(&mut host, "recipient").unwrap();
    let shutdown = host.handle();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut recipient = BusBuilder::new(RuntimeBuilder::default().build());
    let (inline, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    recipient.local("earlier", inline).unwrap();
    recipient.route::<EarlierChild>("earlier").unwrap();
    recipient
        .handle("earlier", |_: EarlierChild, _| async { Ok(()) })
        .unwrap();
    recipient.local("child", buffered.clone()).unwrap();
    recipient.route::<Child>("child").unwrap();
    recipient
        .handle("child", {
            let (entered, release) = (entered.clone(), release.clone());
            move |child: Child, _| {
                let (entered, release) = (entered.clone(), release.clone());
                async move {
                    assert_eq!(child.0, 42);
                    entered.notify_one();
                    release.notified().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let recipient = recipient.build();

    let listener = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let publisher = Publisher::try_new(
        BTreeMap::from([(
            "recipient".into(),
            Endpoint::try_new(address.ip().to_string(), address.port()).unwrap(),
        )]),
        Limits::default(),
    )
    .unwrap();
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    let (inline, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    sender.local("child", inline).unwrap();
    sender
        .handle("child", |_: Child, _| async { Ok(()) })
        .unwrap();
    sender.remote("recipient", publisher).unwrap();
    sender.route::<Child>("child").unwrap();
    sender.route::<Child>("recipient").unwrap();
    let sender = sender.build();
    let disjoint = inline_child_bus();

    let mut session = sender.track_activity().unwrap();
    let busy = recipient.track_activity().unwrap();
    assert!(session.also_track(&recipient).is_err());
    assert!(matches!(
        session
            .wait_for_message_at::<Child>(&recipient, Duration::ZERO)
            .await,
        Err(WaitError::BusNotTracked)
    ));
    drop(busy);
    session.also_track(&recipient).unwrap();
    session.also_track(&recipient.clone()).unwrap();
    assert!(recipient.track_activity().is_err());

    let stop = CancellationToken::new();
    let socket_task =
        tokio::spawn(listener.run(Arc::new(LoopbackIngress(recipient.clone())), stop.clone()));
    let host_task = tokio::spawn(host.run());

    let separate = disjoint.track_activity().unwrap();
    disjoint.send(&Child(99), origin("disjoint")).await.unwrap();
    let unrelated = separate
        .wait_for_message::<Child>(Duration::ZERO)
        .await
        .unwrap();
    assert!(unrelated.was_observed_at(&disjoint));
    assert_eq!(unrelated.kind, ActivityKind::Succeeded);
    recipient
        .send(&EarlierChild(41), origin("recipient"))
        .await
        .unwrap();
    let earlier = session
        .wait_for_message_at::<EarlierChild>(&recipient, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(earlier.kind, ActivityKind::Succeeded);
    assert!(matches!(
        session
            .wait_for_message::<EarlierChild>(Duration::ZERO)
            .await,
        Err(WaitError::TimedOut { .. })
    ));
    assert!(matches!(
        session
            .wait_for_message_at::<Child>(&disjoint, Duration::ZERO)
            .await,
        Err(WaitError::BusNotTracked)
    ));

    // Confirmed TCP publication returns on admission even while B's queue is paused.
    sender.publish(&Child(42), origin("sender")).await.unwrap();
    let queue = buffered.snapshot();
    assert!(queue.paused);
    assert_eq!(queue.buffered, 1);
    assert_eq!(queue.active, 0);
    let original = session
        .wait_for_message::<Child>(Duration::ZERO)
        .await
        .unwrap();
    assert!(original.was_observed_at(&sender));
    assert_eq!(original.kind, ActivityKind::Succeeded);
    let admitted = session.history();
    assert_eq!(admitted.records.len(), 4);
    assert!(!admitted.records.iter().any(|event| {
        event.message_id == original.message_id && event.was_observed_at(&recipient)
    }));
    assert!(matches!(
        session
            .wait_for_message_at::<Child>(&recipient, Duration::ZERO)
            .await,
        Err(WaitError::TimedOut {
            contract: Child::NAME,
            version: Child::VERSION,
        })
    ));

    buffered.resume();
    tokio::time::timeout(BUDGET, entered.notified())
        .await
        .unwrap();
    let received = session.history().records.pop().unwrap();
    assert!(received.was_observed_at(&recipient));
    assert_eq!(received.message_id, original.message_id);
    assert_eq!(received.kind, ActivityKind::Received);
    assert!(matches!(
        session
            .wait_for_message_at::<Child>(&recipient, Duration::from_millis(25))
            .await,
        Err(WaitError::TimedOut { .. })
    ));
    release.notify_one();
    let completed = session
        .wait_for_message_at::<Child>(&recipient, BUDGET)
        .await
        .unwrap();
    assert!(completed.was_observed_at(&recipient));
    assert!(!completed.was_observed_at(&sender));
    assert_eq!(completed.message_id, original.message_id);
    assert_eq!(completed.contract, Child::NAME);
    assert_eq!(completed.version, Child::VERSION);
    assert_eq!(completed.kind, ActivityKind::Succeeded);

    drop(session);
    for bus in [&sender, &recipient] {
        let next = bus.track_activity().unwrap();
        assert!(next.history().records.is_empty());
    }
    stop.cancel();
    shutdown.shutdown();
    tokio::time::timeout(BUDGET, async {
        socket_task.await.unwrap().unwrap();
        host_task.await.unwrap().unwrap();
    })
    .await
    .unwrap();
    println!(
        "B admitted, received, then handled original {} ({} v{}, {:?}); listener and queue joined",
        completed.message_id, completed.contract, completed.version, completed.kind
    );
}

#[tokio::test(start_paused = true)]
async fn enrolled_buses_share_one_bounded_history_without_losing_recorded_matches() {
    let primary = inline_child_bus();
    let other = inline_child_bus();
    let mut session = primary.track_activity().unwrap();
    session.also_track(&other).unwrap();

    for i in 0..256 {
        primary.send(&Child(i), origin("primary")).await.unwrap();
        other.send(&Child(i), origin("other")).await.unwrap();
    }
    let full = session.history();
    assert_eq!(full.records.len(), 1024);
    assert!(!full.truncated);
    assert!(matches!(
        session
            .wait_for_message::<EarlierChild>(Duration::ZERO)
            .await,
        Err(WaitError::TimedOut { .. })
    ));
    primary.send(&Child(256), origin("primary")).await.unwrap();
    let overflowed = session.history();
    assert_eq!(overflowed.records, full.records);
    assert!(overflowed.truncated);
    assert!(matches!(
        session
            .wait_for_message::<EarlierChild>(Duration::ZERO)
            .await,
        Err(WaitError::HistoryFull)
    ));
    assert!(
        session
            .wait_for_message_at::<Child>(&other, Duration::ZERO)
            .await
            .unwrap()
            .was_observed_at(&other)
    );
}

#[tokio::test]
async fn execute_and_wait_observes_pending_deliveries_at_an_enrolled_bus() {
    let primary = inline_child_bus();
    let (queue, runner) = LocalQueue::new(queue(QueueMode::Buffered)).unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    runner.attach(&mut host, "enrolled").unwrap();
    let shutdown = host.handle();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("enrolled", queue).unwrap();
    builder.route::<Child>("enrolled").unwrap();
    builder
        .handle("enrolled", |_: Child, _| async { Ok(()) })
        .unwrap();
    let enrolled = builder.build();
    let mut session = primary.track_activity().unwrap();
    session.also_track(&enrolled).unwrap();

    let completion = session.execute_and_wait(BUDGET, enrolled.send(&Child(1), origin("enrolled")));
    tokio::pin!(completion);
    assert!(futures_util::poll!(&mut completion).is_pending());
    let history = session.history();
    let [dispatch] = history.records.as_slice() else {
        panic!("expected only the enrolled delivery's dispatch before starting the host");
    };
    assert_eq!(dispatch.kind, ActivityKind::Dispatched);
    assert!(dispatch.was_observed_at(&enrolled));
    assert!(!dispatch.was_observed_at(&primary));

    let host_task = tokio::spawn(host.run());
    completion.await.unwrap();
    let outcome = session
        .wait_for_message_at::<Child>(&enrolled, BUDGET)
        .await
        .unwrap();
    assert_eq!(outcome.kind, ActivityKind::Succeeded);
    assert_eq!(outcome.message_id, dispatch.message_id);
    shutdown.shutdown();
    tokio::time::timeout(BUDGET, host_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn session_filters_use_endpoint_type_and_context_without_skipping_handlers() {
    let bus = inline_child_bus();
    let (inline, _) = LocalQueue::new(queue(QueueMode::Inline)).unwrap();
    let mut recipient = BusBuilder::new(RuntimeBuilder::default().build());
    recipient.local("quiet", inline.clone()).unwrap();
    recipient.local("child", inline).unwrap();
    recipient.route::<Child>("child").unwrap();
    recipient.route::<EarlierChild>("child").unwrap();
    recipient.ignore_tracking(|endpoint, _| endpoint == "quiet");
    recipient
        .handle("quiet", |_: Child, _| async { Ok(()) })
        .unwrap();
    recipient
        .handle("child", |child: Child, _| async move {
            if child.0 == 0 {
                Err(QueueError::Handler)
            } else {
                Ok(())
            }
        })
        .unwrap();
    recipient
        .handle("child", |_: EarlierChild, _| async { Ok(()) })
        .unwrap();
    let recipient = recipient.build();
    let ignored_conversation = Uuid::new_v4();
    let options = || {
        TrackingOptions::default()
            .ignore_message::<EarlierChild>()
            .ignore(move |_, context| {
                context.origin().tenant() == "noise"
                    || context.envelope().correlation_id() == Some(ignored_conversation)
            })
    };
    let mut session = bus.track_activity_with(options()).unwrap();
    session.also_track(&recipient).unwrap();

    recipient
        .send_to("quiet", &Child(1), origin("tenant"))
        .await
        .unwrap();
    recipient
        .send(&EarlierChild(1), origin("tenant"))
        .await
        .unwrap();
    assert!(matches!(
        recipient.send(&Child(0), origin("noise")).await,
        Err(BusError::Queue(QueueError::Handler))
    ));
    let ignored = Envelope::encode(&Child(1))
        .unwrap()
        .correlated(ignored_conversation, ignored_conversation)
        .unwrap();
    recipient
        .dispatch(
            MessageContext::new(origin("tenant"), ignored, Utc::now()),
            true,
        )
        .await
        .unwrap();
    assert!(session.history().records.is_empty());
    assert!(matches!(
        session
            .wait_for_message_at::<Child>(&recipient, Duration::from_millis(10))
            .await,
        Err(WaitError::TimedOut { .. })
    ));
    recipient.send(&Child(1), origin("tenant")).await.unwrap();
    assert_eq!(
        session
            .wait_for_message_at::<Child>(&recipient, BUDGET)
            .await
            .unwrap()
            .kind,
        ActivityKind::Succeeded
    );
    assert_eq!(session.history().records.len(), 2);
    drop(session);

    let mut session = bus
        .track_activity_with(options().include_bus_ignored())
        .unwrap();
    session.also_track(&recipient).unwrap();
    recipient
        .send_to("quiet", &Child(1), origin("noise"))
        .await
        .unwrap();
    recipient
        .send(&EarlierChild(1), origin("tenant"))
        .await
        .unwrap();
    assert!(session.history().records.is_empty());
    recipient
        .send_to("quiet", &Child(1), origin("tenant"))
        .await
        .unwrap();
    assert_eq!(
        session
            .wait_for_message_at::<Child>(&recipient, BUDGET)
            .await
            .unwrap()
            .kind,
        ActivityKind::Succeeded
    );
    assert_eq!(session.history().records.len(), 2);

    let completion = session
        .execute_and_wait(BUDGET, async {
            assert!(matches!(
                recipient.send(&Child(0), origin("noise")).await,
                Err(BusError::Queue(QueueError::Handler))
            ));
            Ok::<(), BusError>(())
        })
        .await;
    assert!(matches!(completion, Err(ExecuteError::DeliveryFailed)));
    assert_eq!(session.history().records.len(), 3);
    assert_eq!(session.history().records[2].kind, ActivityKind::Dispatched);
}
