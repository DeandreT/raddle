//! The scheduled copy and the next typed invocation retain the same trace.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::{EndpointPolicies, MessageContext, PolicyQueueBuilder, TrustedOrigin};
use raddle_policies::{
    Action, ErrorFilter, Jitter, MemoryStatus, Plan, PolicySet, ReplaySafety, Rule, Step, Tail,
};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Work(bool);
impl WireMessage for Work {
    const NAME: &'static str = "test.scheduled-trace";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("unavailable")]
struct Unavailable;

fn traced(retry: bool) -> Envelope {
    let trace = format!("00-{}-1234567890abcdef-01", Uuid::new_v4().simple());
    Envelope::encode(&Work(retry))
        .unwrap()
        .correlated(Uuid::new_v4(), Uuid::new_v4())
        .unwrap()
        .with_header("traceparent".into(), trace)
        .unwrap()
        .with_header("tracestate".into(), "orders=sampled".into())
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn scheduled_finite_and_repeat_slots_preserve_trace_and_causation() {
    let first = Duration::from_millis(40);
    let second = Duration::from_millis(90);
    let repeat = Duration::from_millis(180);
    let slots = [first, second, repeat, repeat];
    let mut policies = PolicySet::default();
    policies.message(
        Work::NAME,
        Rule {
            filter: ErrorFilter::typed::<Unavailable>(),
            plan: Plan::new(
                vec![
                    Step::new(Action::Schedule(first)),
                    Step::new(Action::Schedule(second)),
                ],
                Tail::Repeat(Step::new(Action::Schedule(repeat))),
                Jitter::BoundedPercent(25),
            )
            .unwrap(),
        },
    );
    let mut builder = PolicyQueueBuilder::new(
        "orders",
        2,
        Duration::from_secs(1),
        EndpointPolicies::new(policies),
    )
    .unwrap();
    let attempts = AtomicUsize::new(0);
    let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
    let start = Instant::now();
    builder
        .handle::<Work, Unavailable, _, _>(
            move |Work(retry), context| {
                tx.send((context.envelope().to_vec().unwrap(), start.elapsed()))
                    .unwrap();
                let fail = retry && attempts.fetch_add(1, Ordering::SeqCst) < slots.len();
                async move { if fail { Err(Unavailable) } else { Ok(()) } }
            },
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let (queue, runner) = builder.build().unwrap();
    let original = traced(true);
    let peer = traced(false);
    for envelope in [&original, &peer] {
        let origin = TrustedOrigin::authenticated("tenant", "source", None).unwrap();
        queue
            .submit(MessageContext::new(origin, envelope.clone(), Utc::now()))
            .await
            .unwrap();
    }
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "orders").unwrap();
    let stop = host.handle();
    let exercise = async {
        let bytes = original.to_vec().unwrap();
        let mut due = Duration::ZERO;
        for (index, base) in slots.into_iter().enumerate() {
            let (invoked, at) = events.recv().await.unwrap();
            assert_eq!(invoked, bytes);
            assert!(at >= due);
            let states = queue.deliveries().unwrap();
            let queued = states
                .iter()
                .find(|s| s.envelope.id() == original.id())
                .unwrap();
            assert_eq!(queued.status, MemoryStatus::Ready);
            assert_eq!(queued.attempts.handling, index as u64 + 1);
            assert_eq!(queued.envelope.to_vec().unwrap(), bytes);
            due = queued.due;
            assert!((base..=base + base / 4).contains(&(due - at)));
            if index == 0 {
                let (other, when) = events.recv().await.unwrap();
                assert_eq!(other, peer.to_vec().unwrap());
                assert!(when < due);
            }
        }
        let (success, at) = events.recv().await.unwrap();
        assert_eq!(success, bytes);
        assert!(at >= due);
        stop.shutdown();
    };
    let (joined, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(host.run(), exercise)
    })
    .await
    .unwrap();
    joined.unwrap();
    assert!(events.try_recv().is_err());
    let states = queue.deliveries().unwrap();
    assert_eq!(states.len(), 2);
    for (envelope, count) in [(&original, 5), (&peer, 1)] {
        let state = states
            .iter()
            .find(|s| s.envelope.id() == envelope.id())
            .unwrap();
        assert_eq!(state.status, MemoryStatus::Completed);
        assert_eq!(state.envelope.to_vec().unwrap(), envelope.to_vec().unwrap());
        assert_eq!(
            (state.attempts.handling, state.attempts.sending),
            (count, 0)
        );
    }
}
