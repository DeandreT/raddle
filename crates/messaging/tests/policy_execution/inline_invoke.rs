use std::sync::atomic::AtomicUsize;

use raddle::{ExecutionError, Request};
use raddle_messaging::{InvokeError, InvokeOptions};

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
