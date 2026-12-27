//! Independent messaging callers of the reusable Testkit fixtures.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::tracking::ActivityKind;
use raddle_messaging::{
    BusBuilder, BusError, EndpointPolicies, LocalQueue, MessageContext, PolicyQueueBuilder,
    QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_policies::{
    Action, ErrorFilter, Jitter, Plan, PolicySet, ReplaySafety, Rule, Step, Tail,
};
use raddle_testkit::fixture::{HandlerSelection, child_message};
use raddle_testkit::{AttemptScript, AttemptSummary};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Stock(u32);

impl WireMessage for Stock {
    const NAME: &'static str = "fixture.stock";
    const VERSION: u32 = 2;
}

#[derive(Serialize, Deserialize)]
struct EarlierStock(u32);

impl WireMessage for EarlierStock {
    const NAME: &'static str = Stock::NAME;
    const VERSION: u32 = 1;
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("fixture-tenant", "stock-fixture", None).unwrap()
}

#[tokio::test]
async fn typed_selection_controls_real_dispatch_for_two_versions_of_a_contract() {
    let selection = HandlerSelection::none()
        .include::<Stock>()
        .include::<EarlierStock>()
        .exclude::<EarlierStock>();
    let (local, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("stock", local).unwrap();
    if selection.includes::<Stock>() {
        builder
            .handle("stock", |stock: Stock, _| async move {
                assert_eq!(stock.0, 9);
                Ok(())
            })
            .unwrap();
    }
    if selection.includes::<EarlierStock>() {
        builder
            .handle("stock", |_: EarlierStock, _| async {
                panic!("excluded native handler executed");
            })
            .unwrap();
    }
    builder.route::<Stock>("stock").unwrap();
    builder.route::<EarlierStock>("stock").unwrap();
    let bus = builder.build();
    let session = bus.track_activity().unwrap();
    let root = Envelope::encode(&EarlierStock(1)).unwrap();
    let child = child_message(&root, &Stock(9)).unwrap();
    let disabled = child_message(&child, &EarlierStock(8)).unwrap();
    assert!(matches!(
        bus.dispatch(
            MessageContext::new(origin(), disabled.clone(), Utc::now()),
            true
        )
        .await,
        Err(BusError::Invalid("local route has no handler"))
    ));
    bus.dispatch(
        MessageContext::new(origin(), child.clone(), Utc::now()),
        true,
    )
    .await
    .unwrap();
    let handled = session
        .wait_for_message::<Stock>(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(handled.kind, ActivityKind::Succeeded);
    assert_eq!(handled.message_id, child.id());
    assert_eq!(handled.correlation_id, Some(root.id()));
    assert_eq!(handled.causation_id, Some(root.id()));
    let history = session.history();
    let missing = history
        .records
        .iter()
        .find(|entry| entry.kind == ActivityKind::NoHandler)
        .unwrap();
    assert_eq!(missing.message_id, disabled.id());
    assert_eq!(missing.version, EarlierStock::VERSION);
    assert_eq!(missing.correlation_id, Some(root.id()));
    assert_eq!(missing.causation_id, Some(child.id()));
}

#[derive(Debug, thiserror::Error)]
#[error("test inventory refusal")]
struct Refusal;

#[tokio::test]
async fn scripted_attempts_agree_with_actual_volatile_policy_tracking() {
    let budget = Duration::from_secs(5);
    let root = Envelope::encode(&EarlierStock(2)).unwrap();
    let work = child_message(&root, &Stock(7)).unwrap();
    let script = Arc::new(AttemptScript::new([(work.id(), [Err(Refusal), Err(Refusal)])]).unwrap());
    let mut policies = PolicySet::default();
    policies.global(Rule {
        filter: ErrorFilter::typed::<Refusal>(),
        plan: Plan::new(
            vec![Step::new(Action::Requeue)],
            Tail::Terminal(Action::Discard),
            Jitter::None,
        )
        .unwrap(),
    });
    let mut policy =
        PolicyQueueBuilder::new("stock", 4, budget, EndpointPolicies::new(policies)).unwrap();
    policy
        .handle::<Stock, Refusal, _, _>(
            {
                let script = Arc::clone(&script);
                move |_, context| {
                    let script = Arc::clone(&script);
                    async move { script.attempt(&context.envelope().id()).unwrap() }
                }
            },
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let (queue, runner) = policy.build().unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.policy_queue(queue).unwrap();
    builder.route::<Stock>("stock").unwrap();
    let bus = builder.build();
    let session = bus.track_activity().unwrap();
    bus.dispatch(
        MessageContext::new(origin(), work.clone(), Utc::now()),
        true,
    )
    .await
    .unwrap();
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    let shutdown = host.handle();
    runner.attach(&mut host, "stock").unwrap();
    let task = tokio::spawn(host.run());
    let terminal = session.wait_for_message::<Stock>(budget).await;
    shutdown.shutdown();
    task.await.unwrap().unwrap();
    let terminal = terminal.unwrap();
    assert_eq!(terminal.kind, ActivityKind::Failed);
    assert_eq!(terminal.message_id, work.id());
    assert_eq!(terminal.correlation_id, Some(root.id()));
    assert_eq!(terminal.causation_id, Some(root.id()));
    let history = session.history();
    assert!(!history.truncated);
    assert!(
        history
            .records
            .iter()
            .all(|entry| entry.message_id == work.id() && entry.endpoint == "stock")
    );
    let stages: Vec<_> = history.records.iter().map(|entry| entry.kind).collect();
    assert_eq!(
        stages,
        [
            ActivityKind::Received,
            ActivityKind::RetryScheduled,
            ActivityKind::Received,
            ActivityKind::Failed
        ]
    );
    assert_eq!(
        script.summary(&work.id()).unwrap(),
        AttemptSummary {
            attempted: 2,
            remaining: 0
        }
    );
}
