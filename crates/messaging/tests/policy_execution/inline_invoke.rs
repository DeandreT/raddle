use std::sync::atomic::AtomicUsize;

use raddle::{ExecutionError, Request};
use raddle_messaging::{InvokeError, InvokeOptions};
use raddle_policies::{InlineRecovery, RecoveryFuture};

use super::*;

#[derive(Debug, thiserror::Error)]
#[error("failed work {0}")]
pub(super) struct FailedWork(u32);

impl Request for Work {
    type Reply = Work;
    type Error = FailedWork;
}

#[tokio::test(start_paused = true)]
async fn cooldown_at_invocation_deadline_does_not_start_a_second_attempt() {
    let timeout = Duration::from_secs(1);
    let mut policies = PolicySet::default();
    policies.global(Rule {
        filter: ErrorFilter::typed::<FailedWork>(),
        plan: Plan::new(
            vec![Step::new(Action::Cooldown(timeout))],
            Tail::Terminal(Action::DeadLetter),
            Jitter::None,
        )
        .unwrap(),
    });
    let attempts = Arc::new(AtomicUsize::new(0));
    let calls = attempts.clone();
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(move |work: Work| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Err(FailedWork(work.0)) }
        })
        .unwrap();
    let mut builder = BusBuilder::new(runtime.build());
    builder
        .local_invoke_policy::<Work>(policies, ReplaySafety::Idempotent)
        .unwrap();
    let options = InvokeOptions {
        timeout: Some(timeout),
        ..Default::default()
    };
    let bus = builder.build();
    assert!(matches!(
        bus.invoke_with(Work(0), origin(), options).await,
        Err(InvokeError::TimedOut)
    ));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn handler_failure_at_invocation_deadline_does_not_start_recovery() {
    recovery_deadline_tie(true).await;
}

#[tokio::test(start_paused = true)]
async fn pending_recovery_does_not_resume_at_invocation_deadline() {
    recovery_deadline_tie(false).await;
}

async fn recovery_deadline_tie(hold_handler: bool) {
    use std::task::{Context, Poll, Waker};

    let gate = Arc::new(tokio::sync::Notify::new());
    let failures = Arc::new(AtomicUsize::new(0));
    let starts = Arc::new(AtomicUsize::new(0));
    let effects = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::default();
    let handler_gate = gate.clone();
    let failed = failures.clone();
    runtime
        .handle(move |work: Work| {
            let gate = handler_gate.clone();
            let failed = failed.clone();
            async move {
                if hold_handler {
                    gate.notified().await;
                }
                failed.fetch_add(1, Ordering::SeqCst);
                Err(FailedWork(work.0))
            }
        })
        .unwrap();
    let repair_gate = gate.clone();
    let started = starts.clone();
    let applied = effects.clone();
    let mut policies = PolicySet::default();
    policies.global(Rule {
        filter: ErrorFilter::typed::<FailedWork>(),
        plan: Plan::do_then_retry(2, move |_| {
            started.fetch_add(1, Ordering::SeqCst);
            let gate = repair_gate.clone();
            let applied = applied.clone();
            Box::pin(async move {
                if !hold_handler {
                    gate.notified().await;
                }
                applied.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        })
        .unwrap(),
    });
    let mut builder = BusBuilder::new(runtime.build());
    builder
        .local_invoke_policy::<Work>(policies, ReplaySafety::Idempotent)
        .unwrap();
    let bus = builder.build();
    let timeout = Duration::from_secs(1);
    let options = InvokeOptions {
        timeout: Some(timeout),
        ..Default::default()
    };
    // Keep the invocation off the executor until both the timeout and the
    // gated future are ready, then poll them together at the exact tie.
    let mut call = std::pin::pin!(bus.invoke_with(Work(0), origin(), options));
    assert!(
        call.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    let before = usize::from(!hold_handler);
    assert_eq!(failures.load(Ordering::SeqCst), before);
    assert_eq!(starts.load(Ordering::SeqCst), before);
    tokio::time::advance(timeout).await;
    gate.notify_one();
    assert!(matches!(
        call.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(InvokeError::TimedOut))
    ));
    assert_eq!(failures.load(Ordering::SeqCst), 1);
    assert_eq!(starts.load(Ordering::SeqCst), before);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn same_recovery_rule_retries_inline_and_in_host_queue_with_distinct_terminal_outcomes() {
    let plan = |actions: &[Action]| {
        Plan::new(
            actions.iter().copied().map(Step::new).collect(),
            Tail::Terminal(Action::DeadLetter),
            Jitter::None,
        )
        .unwrap()
    };
    let mut policies = PolicySet::default();
    policies.message(
        Work::NAME,
        Rule {
            filter: ErrorFilter::predicate(|error| {
                error
                    .downcast_ref::<FailedWork>()
                    .is_some_and(|error| error.0 == 2)
            }),
            plan: plan(&[Action::Requeue]),
        },
    );
    policies.message(
        Work::NAME,
        Rule {
            filter: ErrorFilter::predicate(|error| {
                error
                    .downcast_ref::<FailedWork>()
                    .is_some_and(|error| error.0 == 3)
            }),
            plan: plan(&[Action::Cooldown(Duration::from_secs(5))]),
        },
    );
    policies.global(Rule {
        filter: ErrorFilter::typed::<FailedWork>(),
        plan: plan(&[
            Action::Immediate,
            Action::Cooldown(Duration::from_millis(15)),
        ]),
    });

    let inline_counts = Arc::new(std::array::from_fn::<_, 4, _>(|_| AtomicUsize::new(0)));
    let queued_counts = Arc::new(std::array::from_fn::<_, 4, _>(|_| AtomicUsize::new(0)));
    let mut runtime = RuntimeBuilder::default();
    let calls = inline_counts.clone();
    runtime
        .handle(move |work: Work| {
            let attempt = calls[work.0 as usize].fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                if work.0 == 0 && attempt == 3 {
                    Ok(work)
                } else {
                    Err(FailedWork(work.0))
                }
            }
        })
        .unwrap();
    let mut queue_builder = PolicyQueueBuilder::new(
        "orders",
        8,
        Duration::from_secs(1),
        EndpointPolicies::new(policies.clone()),
    )
    .unwrap();
    let calls = queued_counts.clone();
    queue_builder
        .handle::<Work, FailedWork, _, _>(
            move |work, _| {
                let attempt = calls[work.0 as usize].fetch_add(1, Ordering::SeqCst) + 1;
                async move {
                    if (work.0 == 0 && attempt == 3) || (work.0 == 2 && attempt == 2) {
                        Ok(())
                    } else {
                        Err(FailedWork(work.0))
                    }
                }
            },
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let (queue, runner) = queue_builder.build().unwrap();
    let mut builder = BusBuilder::new(runtime.build());
    assert!(
        builder
            .local_invoke_policy::<Work>(policies.clone(), ReplaySafety::Never)
            .is_err()
    );
    builder
        .local_invoke_policy::<Work>(policies, ReplaySafety::Idempotent)
        .unwrap();
    builder.policy_queue(queue.clone()).unwrap();
    builder.route::<Work>("orders").unwrap();
    let bus = builder.build();
    let grace = Duration::from_secs(8);
    let mut host = Host::new(grace).unwrap();
    runner.attach(&mut host, "orders").unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    for work in 0..3 {
        bus.send(&Work(work), origin()).await.unwrap();
    }

    assert_eq!(bus.invoke(Work(0), origin()).await.unwrap().0, 0);
    for work in 1..=2 {
        assert!(matches!(
            bus.invoke(Work(work), origin()).await,
            Err(InvokeError::Local(ExecutionError::Handler(FailedWork(failed)))) if failed == work
        ));
    }
    let timeout = InvokeOptions {
        timeout: Some(Duration::from_millis(300)),
        ..Default::default()
    };
    assert!(matches!(
        bus.invoke_with(Work(3), origin(), timeout).await,
        Err(InvokeError::TimedOut)
    ));
    assert_eq!(
        inline_counts
            .each_ref()
            .map(|count| count.load(Ordering::SeqCst)),
        [3, 3, 1, 1]
    );

    let states = wait(&queue, |states| {
        states.len() == 3
            && states.iter().all(|row| {
                matches!(
                    row.status,
                    MemoryStatus::Completed | MemoryStatus::DeadLetter { .. }
                )
            })
    })
    .await;
    for row in states {
        match row.envelope.decode::<Work>().unwrap().0 {
            0 => assert_eq!(
                (row.status, row.attempts.handling),
                (MemoryStatus::Completed, 3)
            ),
            1 => assert_eq!(
                (row.status, row.attempts.handling),
                (
                    MemoryStatus::DeadLetter {
                        replay_denied: false
                    },
                    3
                )
            ),
            2 => assert_eq!(
                (row.status, row.attempts.handling),
                (MemoryStatus::Completed, 2)
            ),
            other => panic!("unexpected queued message: {other}"),
        }
    }
    assert_eq!(
        queued_counts
            .each_ref()
            .map(|count| count.load(Ordering::SeqCst)),
        [3, 3, 2, 0]
    );
    stop.shutdown();
    tokio::time::timeout(grace, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

type RecoveryTrace = Arc<Mutex<Vec<(u32, &'static str)>>>;

fn trace_recovery(
    trace: &RecoveryTrace,
) -> impl for<'a> Fn(&'a (dyn std::error::Error + Send + Sync + 'static)) -> RecoveryFuture<'a>
+ Send
+ Sync
+ 'static {
    let trace = trace.clone();
    move |error| {
        let FailedWork(value) = *error.downcast_ref::<FailedWork>().unwrap();
        let trace = trace.clone();
        Box::pin(async move {
            trace.lock().await.push((value, "recovery"));
            Ok(())
        })
    }
}

fn custom_rules(trace: &RecoveryTrace) -> PolicySet {
    let mut policies = PolicySet::default();
    for (work, usage) in [
        (0, None),
        (1, None),
        (2, Some(InlineRecovery::Stop)),
        (3, Some(InlineRecovery::TryAgain)),
    ] {
        let plan = if work == 0 {
            Plan::do_then_retry(3, trace_recovery(trace)).unwrap()
        } else {
            Plan::new(
                vec![Step::new(Action::Immediate)],
                Tail::Terminal(Action::DeadLetter),
                Jitter::None,
            )
            .unwrap()
            .with_recovery(1, trace_recovery(trace), usage)
            .unwrap()
        };
        policies.message(
            Work::NAME,
            Rule {
                filter: ErrorFilter::predicate(move |error| {
                    error
                        .downcast_ref::<FailedWork>()
                        .is_some_and(|error| error.0 == work)
                }),
                plan,
            },
        );
    }
    policies
}

async fn record_handler(work: Work, trace: RecoveryTrace) -> Result<Work, FailedWork> {
    let mut trace = trace.lock().await;
    let recovered = trace.contains(&(work.0, "recovery"));
    trace.push((work.0, "handler"));
    if work.0 != 0 && recovered {
        return Ok(work);
    }
    Err(FailedWork(work.0))
}

#[tokio::test]
async fn custom_actions_require_inline_opt_in_and_do_then_retry_is_bounded_on_both_paths() {
    let inline = RecoveryTrace::default();
    let queued = RecoveryTrace::default();
    let mut runtime = RuntimeBuilder::default();
    let trace = inline.clone();
    runtime
        .handle(move |work| record_handler(work, trace.clone()))
        .unwrap();
    let mut receiver = PolicyQueueBuilder::new(
        "orders",
        8,
        Duration::from_secs(1),
        EndpointPolicies::new(custom_rules(&queued)),
    )
    .unwrap();
    let trace = queued.clone();
    receiver
        .handle(
            move |work, _| {
                let trace = trace.clone();
                async move { record_handler(work, trace).await.map(|_| ()) }
            },
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let (queue, runner) = receiver.build().unwrap();
    let mut builder = BusBuilder::new(runtime.build());
    builder
        .local_invoke_policy::<Work>(custom_rules(&inline), ReplaySafety::Idempotent)
        .unwrap();
    builder.policy_queue(queue.clone()).unwrap();
    builder.route::<Work>("orders").unwrap();
    let bus = builder.build();

    let grace = Duration::from_secs(8);
    let mut host = Host::new(grace).unwrap();
    runner.attach(&mut host, "orders").unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    for value in 0..=3 {
        bus.send(&Work(value), origin()).await.unwrap();
        if value == 3 {
            assert_eq!(bus.invoke(Work(value), origin()).await.unwrap().0, value);
        } else {
            assert!(matches!(
                bus.invoke(Work(value), origin()).await,
                Err(InvokeError::Local(ExecutionError::Handler(FailedWork(failed)))) if failed == value
            ));
        }
    }
    let states = wait(&queue, |states| {
        states.len() == 4
            && states.iter().all(|row| {
                matches!(
                    row.status,
                    MemoryStatus::Completed | MemoryStatus::DeadLetter { .. }
                )
            })
    })
    .await;
    stop.shutdown();
    tokio::time::timeout(grace, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let inline = inline.lock().await;
    let queued = queued.lock().await;
    let transcript = |trace: &[(u32, &'static str)], work| {
        trace
            .iter()
            .filter_map(|(value, event)| (*value == work).then_some(*event))
            .collect::<Vec<_>>()
    };
    let exhausted = ["handler", "recovery", "handler", "recovery", "handler"];
    let repaired = ["handler", "recovery", "handler"];
    assert_eq!(transcript(&inline, 0), exhausted);
    assert_eq!(transcript(&inline, 1), ["handler"]);
    assert_eq!(transcript(&inline, 2), ["handler", "recovery"]);
    assert_eq!(transcript(&inline, 3), repaired);
    for state in states {
        let work = state.envelope.decode::<Work>().unwrap().0;
        if work == 0 {
            assert_eq!(transcript(&queued, work), exhausted);
            assert_eq!(
                (state.status, state.attempts.handling),
                (
                    MemoryStatus::DeadLetter {
                        replay_denied: false
                    },
                    3
                )
            );
        } else {
            assert_eq!(transcript(&queued, work), repaired);
            assert_eq!(
                (state.status, state.attempts.handling),
                (MemoryStatus::Completed, 2)
            );
        }
    }
}
