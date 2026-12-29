//! Registration order within each policy scope decides an overlapping match.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::{EndpointPolicies, MessageContext, PolicyQueueBuilder, TrustedOrigin};
use raddle_policies::{
    Action, ErrorFilter, Jitter, MemoryStatus, Plan, PolicySet, ReplaySafety, Rule, Tail,
};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Work(bool);
impl WireMessage for Work {
    const NAME: &'static str = "test.overlap";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("refused")]
struct Refused;

#[derive(Clone, Copy, Debug)]
enum Scope {
    Message,
    Endpoint,
    Global,
}

#[tokio::test(start_paused = true)]
async fn first_overlapping_filter_alone_settles_failure_and_peer_completes() {
    for scope in [Scope::Message, Scope::Endpoint, Scope::Global] {
        for typed_first in [false, true] {
            let mut policies = PolicySet::default();
            let inspected = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
            for typed in [typed_first, !typed_first] {
                let (filter, action) = if typed {
                    (ErrorFilter::typed::<Refused>(), Action::DeadLetter)
                } else {
                    (ErrorFilter::any(), Action::Discard)
                };
                // Both match. Record which predicates actually ran, including
                // any unwanted second evaluation after the chosen settlement.
                let seen = inspected.clone();
                let rule = Rule {
                    filter: filter.and(ErrorFilter::predicate(move |_| {
                        seen[usize::from(typed)].fetch_add(1, Ordering::SeqCst);
                        true
                    })),
                    plan: Plan::new(vec![], Tail::Terminal(action), Jitter::None).unwrap(),
                };
                match scope {
                    Scope::Message => policies.message(Work::NAME, rule),
                    Scope::Endpoint => policies.endpoint("orders", rule),
                    Scope::Global => policies.global(rule),
                }
            }
            let mut builder = PolicyQueueBuilder::new(
                "orders",
                2,
                Duration::from_secs(1),
                EndpointPolicies::new(policies),
            )
            .unwrap();
            let (tx, mut observed) = tokio::sync::mpsc::unbounded_channel();
            builder
                .handle::<Work, Refused, _, _>(
                    move |Work(fail), context| {
                        tx.send(context.envelope().id()).unwrap();
                        async move { if fail { Err(Refused) } else { Ok(()) } }
                    },
                    ReplaySafety::Idempotent,
                )
                .unwrap();
            let (queue, runner) = builder.build().unwrap();
            let failed = Envelope::encode(&Work(true)).unwrap();
            let peer = Envelope::encode(&Work(false)).unwrap();
            for envelope in [&failed, &peer] {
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
                assert_eq!(observed.recv().await, Some(failed.id()));
                assert_eq!(observed.recv().await, Some(peer.id()));
                stop.shutdown();
            };
            let (joined, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(host.run(), exercise)
            })
            .await
            .unwrap();
            joined.unwrap();
            assert!(observed.try_recv().is_err());
            assert_eq!(
                inspected[usize::from(typed_first)].load(Ordering::SeqCst),
                1,
                "{scope:?}"
            );
            assert_eq!(
                inspected[usize::from(!typed_first)].load(Ordering::SeqCst),
                0,
                "{scope:?}"
            );
            let states = queue.deliveries().unwrap();
            assert_eq!(states.len(), 2);
            let selected = if typed_first {
                MemoryStatus::DeadLetter {
                    replay_denied: false,
                }
            } else {
                MemoryStatus::Discarded
            };
            for (id, status) in [
                (failed.id(), selected),
                (peer.id(), MemoryStatus::Completed),
            ] {
                let state = states.iter().find(|s| s.envelope.id() == id).unwrap();
                assert_eq!(
                    state.status, status,
                    "{scope:?}, typed first: {typed_first}"
                );
                assert_eq!((state.attempts.handling, state.attempts.sending), (1, 0));
            }
        }
    }
}
