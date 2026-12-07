//! Tracked handler outcomes through the normal bus and managed local queues.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::tracking::{ActivityKind, WaitError};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageContext, QueueError, QueueMode, QueueSettings,
    TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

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
