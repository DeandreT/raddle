//! Actual Host-owned bus queue policy execution and failed-only recovery.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::tracking::{ActivityKind, WaitError};
use raddle_messaging::{
    BusBuilder, EndpointPolicies, MessageContext, PolicyQueue, PolicyQueueBuilder, TrustedOrigin,
};
use raddle_policies::{
    Action, ErrorFilter, Jitter, MemoryDelivery, MemoryStatus, Plan, PolicySet, Quota, QuotaKind,
    ReplaySafety, Rule, ScopedQuotas, Step, Tail,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, mpsc};

#[path = "policy_execution/filter_order.rs"]
mod filter_order;
#[path = "policy_execution/inline_invoke.rs"]
mod inline_invoke;
#[path = "policy_execution/no_handlers.rs"]
mod no_handlers;
#[path = "policy_execution/scheduled_trace.rs"]
mod scheduled_trace;

#[derive(Serialize, Deserialize)]
struct Work(u32);
impl WireMessage for Work {
    const NAME: &'static str = "test.policy-work";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Unmetered;
impl WireMessage for Unmetered {
    const NAME: &'static str = "test.policy-unmetered";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("scripted typed failure")]
struct TypedFailure;

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("trusted-tenant", "trusted-source", None).unwrap()
}
fn rule(steps: Vec<Step>, tail: Action) -> Rule {
    Rule {
        filter: ErrorFilter::typed::<TypedFailure>(),
        plan: Plan::new(steps, Tail::Terminal(tail), Jitter::None).unwrap(),
    }
}
#[tokio::test]
async fn plan_description_keeps_declarative_json_and_opaque_callback_identity() {
    let builtin = Plan::new(
        vec![Step::new(Action::Immediate)],
        Tail::Terminal(Action::DeadLetter),
        Jitter::None,
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let make_plan = || {
        let calls = calls.clone();
        let captured = String::from("private-recovery-capture");
        builtin
            .clone()
            .with_recovery(
                1,
                move |_| {
                    assert!(!captured.is_empty());
                    calls.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(()) })
                },
                None,
            )
            .unwrap()
    };
    let callback = make_plan();
    assert_eq!(callback, callback.clone());
    assert_ne!(callback, make_plan());
    assert_ne!(callback, builtin);
    assert!(!format!("{callback:?}").contains("private-recovery-capture"));
    let expected = serde_json::json!({
        "steps": [{"action": "immediate", "pause": null}],
        "tail": {"terminal": "dead_letter"},
        "jitter": "none"
    });
    assert_eq!(serde_json::to_value(&builtin).unwrap(), expected);

    let mut policies = PolicySet::default();
    policies.global(Rule {
        filter: ErrorFilter::typed::<TypedFailure>(),
        plan: callback,
    });
    let mut queue = PolicyQueueBuilder::new(
        "orders",
        4,
        Duration::from_secs(1),
        EndpointPolicies::new(policies),
    )
    .unwrap();
    queue
        .handle::<Work, TypedFailure, _, _>(|_, _| async { Ok(()) }, ReplaySafety::Idempotent)
        .unwrap();
    let (queue, _runner) = queue.build().unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.policy_queue(queue).unwrap();
    let description = builder.build().describe();
    assert!(!format!("{description:?}").contains("private-recovery-capture"));
    let json = serde_json::to_value(description).unwrap();
    assert_eq!(
        json["endpoints"][0]["policy"]["handlers"][0]["rules"][0]["plan"],
        expected
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

async fn wait(
    queue: &PolicyQueue,
    condition: impl Fn(&[MemoryDelivery]) -> bool,
) -> Vec<MemoryDelivery> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let states = queue.deliveries().unwrap();
            if condition(&states) {
                return states;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn host_bus_queue_requeues_only_failed_delivery_at_first_middle_and_last() {
    for failed in 0..3 {
        let mut policies = PolicySet::default();
        policies.global(rule(vec![Step::new(Action::Requeue)], Action::DeadLetter));
        let mut builder = PolicyQueueBuilder::new(
            "orders",
            8,
            Duration::from_secs(1),
            EndpointPolicies::new(policies),
        )
        .unwrap();
        let corrected = Arc::new(AtomicBool::new(false));
        let executions = Arc::new(Mutex::new(Vec::new()));
        let fixed = Arc::clone(&corrected);
        let calls = Arc::clone(&executions);
        builder
            .handle::<Work, TypedFailure, _, _>(
                move |work, context| {
                    let fixed = Arc::clone(&fixed);
                    let calls = Arc::clone(&calls);
                    async move {
                        assert_eq!(context.origin().tenant(), "trusted-tenant");
                        assert_eq!(context.origin().source(), "trusted-source");
                        assert!(context.bus().is_some());
                        calls.lock().await.push(work.0);
                        if work.0 == failed && !fixed.load(Ordering::SeqCst) {
                            Err(TypedFailure)
                        } else {
                            Ok(())
                        }
                    }
                },
                ReplaySafety::Idempotent,
            )
            .unwrap();
        let (queue, runner) = builder.build().unwrap();
        let mut bus = BusBuilder::new(RuntimeBuilder::try_new(1).unwrap().build());
        bus.policy_queue(queue.clone()).unwrap();
        bus.route::<Work>("orders").unwrap();
        let bus = bus.build();
        for value in 0..3 {
            bus.send(&Work(value), origin()).await.unwrap();
        }
        let mut host = Host::new(Duration::from_secs(2)).unwrap();
        runner.attach(&mut host, "orders").unwrap();
        let handle = host.handle();
        let task = tokio::spawn(host.run());
        let states = wait(&queue, |states| {
            states.len() == 3
                && states.iter().all(|d| {
                    matches!(
                        d.status,
                        MemoryStatus::Completed | MemoryStatus::DeadLetter { .. }
                    )
                })
        })
        .await;
        assert_eq!(*executions.lock().await, vec![0, 1, 2, failed]);
        let dead = &states[failed as usize];
        assert_eq!(dead.attempts.handling, 2);
        corrected.store(true, Ordering::SeqCst);
        queue.retry_dead_letter(dead.envelope.id()).await.unwrap();
        let states = wait(&queue, |states| {
            states.iter().all(|d| d.status == MemoryStatus::Completed)
        })
        .await;
        for (index, state) in states.iter().enumerate() {
            assert_eq!(
                state.attempts.handling,
                if index == failed as usize { 3 } else { 1 }
            );
        }
        assert_eq!(*executions.lock().await, vec![0, 1, 2, failed, failed]);
        handle.shutdown();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn message_rule_precedes_endpoint_and_global_and_scheduled_counter_survives() {
    let mut policies = PolicySet::default();
    policies.global(rule(vec![], Action::Discard));
    policies.endpoint("orders", rule(vec![], Action::DeadLetter));
    policies.message(
        Work::NAME,
        rule(
            vec![
                Step::new(Action::Schedule(Duration::from_secs(20)))
                    .pausing(Duration::from_secs(10)),
            ],
            Action::Discard,
        ),
    );
    let mut builder = PolicyQueueBuilder::new(
        "orders",
        4,
        Duration::from_secs(1),
        EndpointPolicies::new(policies),
    )
    .unwrap();
    builder
        .handle::<Work, TypedFailure, _, _>(
            |work, _| async move {
                if work.0 == 0 {
                    Err(TypedFailure)
                } else {
                    Ok(())
                }
            },
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let (queue, runner) = builder.build().unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.policy_queue(queue.clone()).unwrap();
    bus.route::<Work>("orders").unwrap();
    let bus = bus.build();
    let session = bus.track_activity().unwrap();
    bus.send(&Work(0), origin()).await.unwrap();
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "orders").unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    let states = wait(&queue, |s| s.len() == 1 && s[0].attempts.handling == 1).await;
    assert_eq!(states[0].status, MemoryStatus::Ready);
    let id = states[0].envelope.id();
    let retry_history = session.history();
    assert_eq!(retry_history.records.len(), 2);
    assert_eq!(retry_history.records[0].kind, ActivityKind::Received);
    let retry = &retry_history.records[1];
    assert_eq!(retry.kind, ActivityKind::RetryScheduled);
    assert_eq!(retry.message_id, id);
    assert_eq!(retry.delivery_id, None);
    assert!(matches!(
        session
            .wait_for_message::<Work>(Duration::from_millis(10))
            .await,
        Err(WaitError::TimedOut { .. })
    ));
    tokio::time::advance(Duration::from_secs(19)).await;
    assert_eq!(queue.deliveries().unwrap()[0].attempts.handling, 1);
    tokio::time::advance(Duration::from_secs(2)).await;
    let states = wait(&queue, |s| s[0].status == MemoryStatus::Discarded).await;
    assert_eq!(states[0].attempts.handling, 2);
    let failure = session
        .wait_for_message::<Work>(Duration::from_millis(10))
        .await
        .unwrap();
    assert_eq!(failure.kind, ActivityKind::Failed);
    assert_eq!(failure.message_id, id);
    drop(session);

    let session = bus.track_activity().unwrap();
    bus.send(&Work(1), origin()).await.unwrap();
    let success = session
        .wait_for_message::<Work>(Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(success.kind, ActivityKind::Succeeded);
    let states = queue.deliveries().unwrap();
    assert_eq!(states[1].status, MemoryStatus::Completed);
    assert_eq!(success.message_id, states[1].envelope.id());
    assert_eq!(success.delivery_id, None);
    drop(session);

    let session = bus.track_activity().unwrap();
    let invalid = Envelope::from_parts(
        Envelope::encode(&Work(2)).unwrap().metadata(),
        serde_json::json!("not a number"),
        Default::default(),
    )
    .unwrap();
    let invalid_id = invalid.id();
    bus.receiving_endpoint("orders", origin())
        .unwrap()
        .dispatch(invalid)
        .await
        .unwrap();
    let states = wait(&queue, |states| {
        states.iter().any(|state| {
            state.envelope.id() == invalid_id
                && matches!(state.status, MemoryStatus::DeadLetter { .. })
        })
    })
    .await;
    assert_eq!(states[2].attempts.handling, 0);
    assert!(session.history().records.is_empty());

    handle.shutdown();
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn hosted_schedule_and_listener_pause_share_one_additive_jitter_sample() {
    let base = Duration::from_millis(500);
    let pause = Duration::from_millis(50);
    let slack = Duration::from_millis(5);
    let (observed, mut events) = mpsc::unbounded_channel();
    for (jitter, maximum) in [
        (Jitter::Full, Duration::from_millis(1000)),
        (Jitter::BoundedPercent(25), Duration::from_millis(625)),
        (Jitter::Exponential, Duration::from_millis(1500)),
    ] {
        let mut policies = PolicySet::default();
        policies.global(Rule {
            filter: ErrorFilter::typed::<TypedFailure>(),
            plan: Plan::new(
                vec![Step::new(Action::Schedule(base)).pausing(pause)],
                Tail::Terminal(Action::DeadLetter),
                jitter,
            )
            .unwrap(),
        });
        let mut builder = PolicyQueueBuilder::new(
            "orders",
            4,
            Duration::from_secs(1),
            EndpointPolicies::new(policies),
        )
        .unwrap();
        let started = tokio::time::Instant::now();
        let observed = observed.clone();
        let failed_attempts = Arc::new(AtomicUsize::new(0));
        builder
            .handle::<Work, TypedFailure, _, _>(
                move |Work(value), context| {
                    let first_failure =
                        value == 0 && failed_attempts.fetch_add(1, Ordering::SeqCst) == 0;
                    observed
                        .send((value, context.envelope().id(), started.elapsed()))
                        .unwrap();
                    async move {
                        if first_failure {
                            return Err(TypedFailure);
                        }
                        Ok(())
                    }
                },
                ReplaySafety::Idempotent,
            )
            .unwrap();
        let (queue, runner) = builder.build().unwrap();
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.policy_queue(queue.clone()).unwrap();
        bus.route::<Work>("orders").unwrap();
        let bus = bus.build();
        bus.send(&Work(0), origin()).await.unwrap();
        bus.send(&Work(1), origin()).await.unwrap();
        let mut host = Host::new(Duration::from_secs(2)).unwrap();
        runner.attach(&mut host, "orders").unwrap();
        let handle = host.handle();
        let run = tokio::spawn(host.run());
        let states = wait(&queue, |states| {
            states.iter().any(|delivery| {
                delivery.attempts.handling == 1
                    && delivery.status == MemoryStatus::Ready
                    && !delivery.due.is_zero()
            })
        })
        .await;
        let (_, failed_id, failed_at) = events.try_recv().unwrap();
        let original = states
            .iter()
            .find(|delivery| delivery.envelope.id() == failed_id)
            .unwrap();
        let delay = original.due - failed_at;
        assert!((base..=maximum).contains(&delay), "{jitter:?}: {delay:?}");
        let (healthy, _, healthy_at) = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(healthy, 1);
        let expected_pause = delay / 10;
        assert!((expected_pause..=expected_pause + slack).contains(&(healthy_at - failed_at)));
        let (retried, retry_id, retry_at) =
            tokio::time::timeout(Duration::from_secs(2), events.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!((retried, retry_id), (0, failed_id));
        assert!((original.due..=original.due + slack).contains(&retry_at));
        let done = wait(&queue, |states| {
            states
                .iter()
                .all(|delivery| delivery.status == MemoryStatus::Completed)
        })
        .await;
        assert_eq!(
            done.iter()
                .map(|delivery| delivery.attempts.handling)
                .sum::<u64>(),
            3
        );
        handle.shutdown();
        run.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn default_replay_refusal_and_cancellation_retain_distinct_outcomes() {
    let mut policies = PolicySet::default();
    policies.global(rule(vec![Step::new(Action::Immediate)], Action::DeadLetter));
    let mut builder = PolicyQueueBuilder::new(
        "orders",
        4,
        Duration::from_secs(1),
        EndpointPolicies::new(policies),
    )
    .unwrap();
    builder
        .handle::<Work, TypedFailure, _, _>(|_, _| async { Err(TypedFailure) }, ReplaySafety::Never)
        .unwrap();
    let (queue, runner) = builder.build().unwrap();
    let envelope = Envelope::encode(&Work(0)).unwrap();
    queue
        .submit(MessageContext::new(origin(), envelope.clone(), Utc::now()))
        .await
        .unwrap();
    // Same identity cannot be silently moved to a different trusted tenant.
    assert!(
        queue
            .submit(MessageContext::new(
                TrustedOrigin::authenticated("other", "trusted-source", None).unwrap(),
                envelope,
                Utc::now()
            ))
            .await
            .is_err()
    );
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "orders").unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    let states = wait(&queue, |s| {
        s.len() == 1
            && matches!(
                s[0].status,
                MemoryStatus::DeadLetter {
                    replay_denied: true
                }
            )
    })
    .await;
    assert_eq!(states[0].attempts.handling, 1);
    handle.shutdown();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn host_stop_interrupts_policy_cooldown_without_another_attempt() {
    let mut policies = PolicySet::default();
    policies.global(rule(
        vec![Step::new(Action::Cooldown(Duration::from_secs(60)))],
        Action::DeadLetter,
    ));
    let mut builder = PolicyQueueBuilder::new(
        "cooldown",
        4,
        Duration::from_secs(1),
        EndpointPolicies::new(policies),
    )
    .unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let notify = Arc::clone(&entered);
    builder
        .handle::<Work, TypedFailure, _, _>(
            move |_, _| {
                let notify = Arc::clone(&notify);
                async move {
                    notify.notify_one();
                    Err(TypedFailure)
                }
            },
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let (queue, runner) = builder.build().unwrap();
    queue
        .submit(MessageContext::new(
            origin(),
            Envelope::encode(&Work(0)).unwrap(),
            Utc::now(),
        ))
        .await
        .unwrap();
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "cooldown").unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    entered.notified().await;
    handle.shutdown();
    task.await.unwrap().unwrap();
    let states = queue.deliveries().unwrap();
    assert_eq!(states[0].attempts.handling, 1);
    assert_eq!(states[0].status, MemoryStatus::Interrupted);
}

#[tokio::test]
async fn actual_unknown_queue_runs_all_observers_and_bypasses_handler_attempts() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut unknown = raddle_policies::UnknownMessageHandler::new(
        raddle_policies::UnknownMessageOptions {
            disposition: raddle_policies::FailureDisposition::DeadLetter,
            tracking_capacity: 4,
        },
        Default::default(),
    )
    .unwrap();
    for fail in [true, false] {
        let calls = Arc::clone(&calls);
        unknown
            .observe(move |_| {
                let calls = Arc::clone(&calls);
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    if fail {
                        Err(raddle_policies::PolicyErrorCode)
                    } else {
                        Ok(())
                    }
                })
            })
            .unwrap();
    }
    let mut builder = PolicyQueueBuilder::new(
        "unknown",
        4,
        Duration::from_secs(1),
        EndpointPolicies::new(PolicySet::default()),
    )
    .unwrap();
    builder.unknown_messages(unknown);
    let (queue, runner) = builder.build().unwrap();
    queue
        .submit(MessageContext::new(
            origin(),
            Envelope::encode(&Work(0)).unwrap(),
            Utc::now(),
        ))
        .await
        .unwrap();
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "unknown").unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    let states = wait(&queue, |s| {
        s.len() == 1 && matches!(s[0].status, MemoryStatus::DeadLetter { .. })
    })
    .await;
    assert_eq!(states[0].attempts.handling, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    handle.shutdown();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn unsupported_handling_authorization_and_parallel_circuit_are_rejected_at_startup() {
    let mut queue = PolicyQueueBuilder::new(
        "startup",
        4,
        Duration::from_secs(1),
        EndpointPolicies::new(PolicySet::default()),
    )
    .unwrap();
    assert!(
        queue
            .handle::<Work, TypedFailure, _, _>(
                |_, _| async { Ok(()) },
                ReplaySafety::AtLeastOnceSend
            )
            .is_err()
    );
    queue
        .handle::<Work, TypedFailure, _, _>(|_, _| async { Ok(()) }, ReplaySafety::Never)
        .unwrap();
    // Lazy pool proves this refusal is startup validation, not a database probe.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://localhost/unused")
        .unwrap();
    let mut endpoint = raddle_messaging::DurableEndpoint::new(
        raddle_postgres::Store::new(pool),
        "startup",
        2,
        raddle_postgres::RetryPolicy::default(),
    )
    .unwrap();
    let circuit = raddle_policies::CircuitBreaker::new(Default::default()).unwrap();
    assert!(
        endpoint
            .policies(EndpointPolicies::new(PolicySet::default()).with_circuit(circuit))
            .is_err()
    );
    endpoint
        .policies(EndpointPolicies::new(PolicySet::default()))
        .unwrap();
}

#[tokio::test]
async fn typed_handler_panic_is_quarantined_without_stopping_healthy_siblings() {
    let mut builder = PolicyQueueBuilder::new(
        "panic-isolation",
        8,
        Duration::from_secs(1),
        EndpointPolicies::new(PolicySet::default()),
    )
    .unwrap();
    builder
        .handle::<Work, TypedFailure, _, _>(
            |work, _| async move {
                if work.0 == 1 {
                    panic!("scripted handler panic");
                }
                Ok(())
            },
            ReplaySafety::Never,
        )
        .unwrap();
    let (queue, runner) = builder.build().unwrap();
    for value in 0..3 {
        queue
            .submit(MessageContext::new(
                origin(),
                Envelope::encode(&Work(value)).unwrap(),
                Utc::now(),
            ))
            .await
            .unwrap();
    }
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "panic-isolation").unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    let states = wait(&queue, |s| {
        s.len() == 3
            && s.iter().all(|d| {
                matches!(
                    d.status,
                    MemoryStatus::Completed | MemoryStatus::DeadLetter { .. }
                )
            })
    })
    .await;
    assert_eq!(states[0].status, MemoryStatus::Completed);
    assert!(matches!(states[1].status, MemoryStatus::DeadLetter { .. }));
    assert_eq!(states[2].status, MemoryStatus::Completed);
    assert!(states.iter().all(|d| d.attempts.handling == 1));
    handle.shutdown();
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn endpoint_rate_overrides_message_default_in_host_owned_dispatch() {
    let endpoint_window = Duration::from_secs(10);
    let message_window = Duration::from_secs(20);
    let mut quotas = ScopedQuotas::default();
    quotas
        .endpoint(
            "override".into(),
            Quota::new(QuotaKind::FixedWindow {
                permits: 2,
                window: endpoint_window,
            })
            .unwrap(),
        )
        .unwrap();
    quotas
        .message(
            Work::NAME.into(),
            Quota::new(QuotaKind::FixedWindow {
                permits: 1,
                window: message_window,
            })
            .unwrap(),
        )
        .unwrap();
    let quotas = Arc::new(quotas);
    let handled = Arc::new(Mutex::new(Vec::new()));
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    let mut queues = Vec::new();
    for name in ["override", "default"] {
        let mut builder = PolicyQueueBuilder::new(
            name,
            4,
            Duration::from_secs(1),
            EndpointPolicies::new(PolicySet::default()).with_quotas(Arc::clone(&quotas)),
        )
        .unwrap();
        let seen = Arc::clone(&handled);
        builder
            .handle::<Work, TypedFailure, _, _>(
                move |work, context| {
                    let seen = Arc::clone(&seen);
                    async move {
                        assert!(context.bus().is_some());
                        seen.lock().await.push((name, work.0));
                        Ok(())
                    }
                },
                ReplaySafety::Never,
            )
            .unwrap();
        if name == "default" {
            let seen = Arc::clone(&handled);
            builder
                .handle::<Unmetered, TypedFailure, _, _>(
                    move |_, _| {
                        let seen = Arc::clone(&seen);
                        async move {
                            seen.lock().await.push((name, 0));
                            Ok(())
                        }
                    },
                    ReplaySafety::Never,
                )
                .unwrap();
        }
        let (queue, runner) = builder.build().unwrap();
        runner.attach(&mut host, name).unwrap();
        bus.policy_queue(queue.clone()).unwrap();
        bus.route::<Work>(name).unwrap();
        queues.push(queue);
    }
    let [overridden, fallback] = queues.as_slice() else {
        unreachable!()
    };
    let bus = bus.build();
    let stop = host.handle();
    let task = tokio::spawn(host.run());

    bus.send(&Work(1), origin()).await.unwrap();
    for queue in &queues {
        wait(queue, |s| {
            s.len() == 1 && s[0].status == MemoryStatus::Completed
        })
        .await;
    }
    bus.send(&Work(2), origin()).await.unwrap();
    wait(overridden, |s| {
        s.len() == 2 && s[1].status == MemoryStatus::Completed
    })
    .await;
    let states = wait(fallback, |s| s.len() == 2 && s[1].due == message_window).await;
    let default_deferred = states[1].envelope.id();
    assert_eq!(states[1].status, MemoryStatus::Ready);
    assert_eq!(states[1].attempts.handling, 0);

    bus.send_to("override", &Work(3), origin()).await.unwrap();
    let states = wait(overridden, |s| s.len() == 3 && s[2].due == endpoint_window).await;
    let override_deferred = states[2].envelope.id();
    assert_eq!(states[2].status, MemoryStatus::Ready);
    assert_eq!(states[2].attempts.handling, 0);

    // This contract has no quota, but this endpoint's pause also defers it.
    bus.send_to("default", &Unmetered, origin()).await.unwrap();
    let states = wait(fallback, |s| s.len() == 3).await;
    assert_eq!(states[2].due, Duration::ZERO);
    assert_eq!(states[2].status, MemoryStatus::Ready);

    tokio::time::advance(endpoint_window - Duration::from_secs(1)).await;
    assert_eq!(overridden.deliveries().unwrap()[2].attempts.handling, 0);
    tokio::time::advance(Duration::from_secs(1)).await;
    let states = wait(overridden, |s| s[2].status == MemoryStatus::Completed).await;
    assert_eq!(states[2].envelope.id(), override_deferred);
    assert_eq!(states[2].attempts.handling, 1);
    let states = fallback.deliveries().unwrap();
    assert_eq!(states[1].attempts.handling, 0);
    assert_eq!(states[2].attempts.handling, 0);

    tokio::time::advance(message_window - endpoint_window).await;
    let states = wait(fallback, |s| s[1].status == MemoryStatus::Completed).await;
    assert_eq!(states[1].envelope.id(), default_deferred);
    assert_eq!(states[1].attempts.handling, 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    wait(fallback, |s| s[2].status == MemoryStatus::Completed).await;

    let mut calls = handled.lock().await.clone();
    calls.sort_unstable();
    assert_eq!(
        calls,
        [
            ("default", 0),
            ("default", 1),
            ("default", 2),
            ("override", 1),
            ("override", 2),
            ("override", 3)
        ]
    );
    stop.shutdown();
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn separate_policy_clients_resume_at_the_same_utc_window_boundary() {
    // 2026-01-01T00:00:00Z is four seconds into a seven-second window
    // measured from 0001-01-01, but exactly on a Unix-epoch boundary.
    let midnight = UNIX_EPOCH + Duration::from_secs(1_767_225_600);
    let started = tokio::time::Instant::now();
    let boundary = Duration::from_secs(3);
    let mut clients = Vec::new();
    for offset in [Duration::ZERO, Duration::from_secs(2)] {
        tokio::time::advance(offset).await;
        let mut quotas = ScopedQuotas::default();
        quotas
            .message(
                Work::NAME.into(),
                Quota::fixed_window_utc_with_clock(1, Duration::from_secs(7), move || {
                    midnight + started.elapsed()
                })
                .unwrap(),
            )
            .unwrap();
        let mut builder = PolicyQueueBuilder::new(
            "orders",
            4,
            Duration::from_secs(1),
            EndpointPolicies::new(PolicySet::default()).with_quotas(Arc::new(quotas)),
        )
        .unwrap();
        let handled = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&handled);
        builder
            .handle::<Work, TypedFailure, _, _>(
                move |work, _| {
                    let seen = Arc::clone(&seen);
                    async move {
                        seen.lock().await.push(work.0);
                        Ok(())
                    }
                },
                ReplaySafety::Never,
            )
            .unwrap();
        let (queue, runner) = builder.build().unwrap();
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.policy_queue(queue.clone()).unwrap();
        bus.route::<Work>("orders").unwrap();
        let bus = bus.build();
        let mut host = Host::new(Duration::from_secs(2)).unwrap();
        runner.attach(&mut host, "orders").unwrap();
        let stop = host.handle();
        let task = tokio::spawn(host.run());

        bus.send(&Work(1), origin()).await.unwrap();
        wait(&queue, |s| {
            s.len() == 1 && s[0].status == MemoryStatus::Completed
        })
        .await;
        bus.send(&Work(2), origin()).await.unwrap();
        let due = boundary - offset;
        let states = wait(&queue, |s| s.len() == 2 && s[1].due == due).await;
        assert_eq!(states[1].status, MemoryStatus::Ready);
        assert_eq!(states[1].attempts.handling, 0);
        assert_eq!(*handled.lock().await, [1]);
        clients.push((queue, handled, states[1].envelope.id(), stop, task));
    }

    tokio::time::advance(boundary - started.elapsed() - Duration::from_millis(1)).await;
    for (queue, handled, _, _, _) in &clients {
        assert_eq!(queue.deliveries().unwrap()[1].attempts.handling, 0);
        assert_eq!(*handled.lock().await, [1]);
    }
    tokio::time::advance(Duration::from_millis(1)).await;
    for (queue, handled, deferred, stop, task) in clients {
        let states = wait(&queue, |s| s[1].status == MemoryStatus::Completed).await;
        assert_eq!(states[1].envelope.id(), deferred);
        assert_eq!(states[1].attempts.handling, 1);
        assert_eq!(*handled.lock().await, [1, 2]);
        stop.shutdown();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn separately_configured_buses_share_one_quota_but_not_another_rule() {
    let window = Duration::from_secs(10);
    let shared = Quota::new(QuotaKind::FixedWindow { permits: 2, window }).unwrap();
    let mut clients = Vec::new();
    for name in ["first", "second"] {
        let mut quotas = ScopedQuotas::default();
        quotas.message(Work::NAME.into(), shared.clone()).unwrap();
        quotas
            .message(
                Unmetered::NAME.into(),
                Quota::new(QuotaKind::FixedWindow { permits: 1, window }).unwrap(),
            )
            .unwrap();
        let mut builder = PolicyQueueBuilder::new(
            name,
            4,
            Duration::from_secs(1),
            EndpointPolicies::new(PolicySet::default()).with_quotas(Arc::new(quotas)),
        )
        .unwrap();
        let handled = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&handled);
        builder
            .handle::<Work, TypedFailure, _, _>(
                move |work, _| {
                    let seen = Arc::clone(&seen);
                    async move {
                        seen.lock().await.push(work.0);
                        Ok(())
                    }
                },
                ReplaySafety::Never,
            )
            .unwrap();
        let seen = Arc::clone(&handled);
        builder
            .handle::<Unmetered, TypedFailure, _, _>(
                move |_, _| {
                    let seen = Arc::clone(&seen);
                    async move {
                        seen.lock().await.push(0);
                        Ok(())
                    }
                },
                ReplaySafety::Never,
            )
            .unwrap();
        let (queue, runner) = builder.build().unwrap();
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.policy_queue(queue.clone()).unwrap();
        bus.route::<Work>(name).unwrap();
        bus.route::<Unmetered>(name).unwrap();
        let mut host = Host::new(Duration::from_secs(2)).unwrap();
        runner.attach(&mut host, name).unwrap();
        let stop = host.handle();
        clients.push((bus.build(), queue, handled, stop, tokio::spawn(host.run())));
    }
    let [
        (first, first_queue, first_seen, ..),
        (second, second_queue, second_seen, ..),
    ] = clients.as_slice()
    else {
        unreachable!()
    };

    first.send(&Work(1), origin()).await.unwrap();
    wait(first_queue, |s| {
        s.len() == 1 && s[0].status == MemoryStatus::Completed
    })
    .await;
    second.send(&Work(2), origin()).await.unwrap();
    wait(second_queue, |s| {
        s.len() == 1 && s[0].status == MemoryStatus::Completed
    })
    .await;
    second.send(&Work(3), origin()).await.unwrap();
    let states = wait(second_queue, |s| s.len() == 2 && s[1].due == window).await;
    let deferred = states[1].envelope.id();
    assert_eq!(states[1].status, MemoryStatus::Ready);
    assert_eq!(states[1].attempts.handling, 0);
    assert_eq!(*first_seen.lock().await, [1]);
    assert_eq!(*second_seen.lock().await, [2]);

    // The denying endpoint is paused, but a different rule key on the first
    // endpoint still has its full allowance before the shared window resets.
    first.send(&Unmetered, origin()).await.unwrap();
    wait(first_queue, |s| {
        s.len() == 2 && s[1].status == MemoryStatus::Completed
    })
    .await;
    assert_eq!(*first_seen.lock().await, [1, 0]);

    tokio::time::advance(window - Duration::from_millis(1)).await;
    assert_eq!(second_queue.deliveries().unwrap()[1].attempts.handling, 0);
    tokio::time::advance(Duration::from_millis(1)).await;
    let states = wait(second_queue, |s| s[1].status == MemoryStatus::Completed).await;
    assert_eq!(states[1].envelope.id(), deferred);
    assert_eq!(states[1].attempts.handling, 1);
    assert_eq!(*second_seen.lock().await, [2, 3]);
    for (_, _, _, stop, task) in clients {
        stop.shutdown();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn shared_quota_uses_one_clock_across_queues_started_at_different_times() {
    let quota = raddle_policies::Quota::new(raddle_policies::QuotaKind::FixedWindow {
        permits: 1,
        window: Duration::from_secs(60),
    })
    .unwrap();
    let mut scopes = raddle_policies::ScopedQuotas::default();
    scopes.message(Work::NAME.to_owned(), quota).unwrap();
    let scopes = Arc::new(scopes);
    let mut first = PolicyQueueBuilder::new(
        "first",
        4,
        Duration::from_secs(1),
        EndpointPolicies::new(PolicySet::default()).with_quotas(Arc::clone(&scopes)),
    )
    .unwrap();
    first
        .handle::<Work, TypedFailure, _, _>(|_, _| async { Ok(()) }, ReplaySafety::Never)
        .unwrap();
    let (first, runner) = first.build().unwrap();
    first
        .submit(MessageContext::new(
            origin(),
            Envelope::encode(&Work(1)).unwrap(),
            Utc::now(),
        ))
        .await
        .unwrap();
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "first").unwrap();
    let stop_first = host.handle();
    let task_first = tokio::spawn(host.run());
    wait(&first, |s| {
        s.len() == 1 && s[0].status == MemoryStatus::Completed
    })
    .await;
    tokio::time::advance(Duration::from_secs(10)).await;
    let mut second = PolicyQueueBuilder::new(
        "second",
        4,
        Duration::from_secs(1),
        EndpointPolicies::new(PolicySet::default()).with_quotas(scopes),
    )
    .unwrap();
    second
        .handle::<Work, TypedFailure, _, _>(|_, _| async { Ok(()) }, ReplaySafety::Never)
        .unwrap();
    let (second, runner) = second.build().unwrap();
    second
        .submit(MessageContext::new(
            origin(),
            Envelope::encode(&Work(2)).unwrap(),
            Utc::now(),
        ))
        .await
        .unwrap();
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "second").unwrap();
    let stop_second = host.handle();
    let task_second = tokio::spawn(host.run());
    let states = wait(&second, |s| {
        s.len() == 1 && s[0].due >= Duration::from_secs(49)
    })
    .await;
    assert_eq!(states[0].attempts.handling, 0);
    tokio::time::advance(Duration::from_secs(49)).await;
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
    assert_eq!(second.deliveries().unwrap()[0].attempts.handling, 0);
    tokio::time::advance(Duration::from_secs(2)).await;
    for _ in 0..128 {
        tokio::task::yield_now().await;
    }
    let states = second.deliveries().unwrap();
    assert_eq!(states[0].status, MemoryStatus::Completed);
    assert_eq!(states[0].attempts.handling, 1);
    stop_first.shutdown();
    stop_second.shutdown();
    task_first.await.unwrap().unwrap();
    task_second.await.unwrap().unwrap();
}

#[tokio::test]
async fn requeue_tail_includes_custody_accepted_while_the_failed_handler_was_running() {
    let mut policies = PolicySet::default();
    policies.global(rule(vec![Step::new(Action::Requeue)], Action::DeadLetter));
    let mut builder = PolicyQueueBuilder::new(
        "live-tail",
        8,
        Duration::from_secs(5),
        EndpointPolicies::new(policies),
    )
    .unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let executions = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (signal, gate, calls) = (
        Arc::clone(&entered),
        Arc::clone(&release),
        Arc::clone(&executions),
    );
    builder
        .handle::<Work, TypedFailure, _, _>(
            move |work, _| {
                let signal = Arc::clone(&signal);
                let gate = Arc::clone(&gate);
                let calls = Arc::clone(&calls);
                let attempts = Arc::clone(&attempts);
                async move {
                    calls.lock().await.push(work.0);
                    if work.0 == 0 {
                        if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                            signal.notify_one();
                            gate.acquire().await.unwrap().forget();
                        }
                        Err(TypedFailure)
                    } else {
                        Ok(())
                    }
                }
            },
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let (queue, runner) = builder.build().unwrap();
    queue
        .submit(MessageContext::new(
            origin(),
            Envelope::encode(&Work(0)).unwrap(),
            Utc::now(),
        ))
        .await
        .unwrap();
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "live-tail").unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    entered.notified().await;
    queue
        .submit(MessageContext::new(
            origin(),
            Envelope::encode(&Work(1)).unwrap(),
            Utc::now(),
        ))
        .await
        .unwrap();
    release.add_permits(1);
    wait(&queue, |s| {
        s.len() == 2
            && s.iter().all(|d| {
                matches!(
                    d.status,
                    MemoryStatus::Completed | MemoryStatus::DeadLetter { .. }
                )
            })
    })
    .await;
    assert_eq!(*executions.lock().await, vec![0, 1, 0]);
    stop.shutdown();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn oversized_canonical_input_is_refused_before_custody_without_faulting_the_receiver() {
    let mut builder = PolicyQueueBuilder::new(
        "bounded-input",
        4,
        Duration::from_secs(1),
        EndpointPolicies::new(PolicySet::default()),
    )
    .unwrap();
    builder
        .handle::<Work, TypedFailure, _, _>(|_, _| async { Ok(()) }, ReplaySafety::Never)
        .unwrap();
    let (queue, runner) = builder.build().unwrap();
    let mut raw: serde_json::Value =
        serde_json::from_slice(&Envelope::encode(&Work(0)).unwrap().to_vec().unwrap()).unwrap();
    raw["payload"] = serde_json::Value::String("x".repeat(1_100_000));
    let oversized = Envelope::from_slice(
        &serde_json::to_vec(&raw).unwrap(),
        raddle::wire::EnvelopeLimits {
            max_bytes: 2_000_000,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(
        queue
            .submit(MessageContext::new(origin(), oversized, Utc::now()))
            .await
            .is_err()
    );
    queue
        .submit(MessageContext::new(
            origin(),
            Envelope::encode(&Work(1)).unwrap(),
            Utc::now(),
        ))
        .await
        .unwrap();
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    runner.attach(&mut host, "bounded-input").unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    wait(&queue, |s| {
        s.len() == 1 && s[0].status == MemoryStatus::Completed
    })
    .await;
    stop.shutdown();
    task.await.unwrap().unwrap();
}
