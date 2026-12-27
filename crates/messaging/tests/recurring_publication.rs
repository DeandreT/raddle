//! Storeless timer publication through ordinary application routes.
#![allow(clippy::unwrap_used)]

use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::{DateTime, Utc};
use raddle::{Request, RuntimeBuilder, wire::WireMessage};
use raddle_host::{Host, LocalCronTriggerError};
use raddle_messaging::{BusBuilder, BusError, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use raddle_postgres::{CronExecutionOptions, CronExecutionPath, CronSchedule};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};

#[derive(Serialize, Deserialize)]
struct Tick(DateTime<Utc>);

impl WireMessage for Tick {
    const NAME: &'static str = "test.recurring-publication";
    const VERSION: u32 = 1;
}

const PUBLICATION_SCHEDULE: &str = "publication-ticks";

#[derive(Default)]
struct OccurrenceFields {
    schedule: String,
    due: String,
}

impl Visit for OccurrenceFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "schedule.name" => self.schedule = format!("{value:?}"),
            "schedule.occurrence" => self.due = format!("{value:?}"),
            _ => (),
        }
    }
}

#[derive(Clone, Default)]
struct OccurrenceRoots(Arc<Mutex<Vec<(OccurrenceFields, bool)>>>);

impl Subscriber for OccurrenceRoots {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.name() == "raddle.recurring.occurrence"
    }

    fn new_span(&self, attributes: &Attributes<'_>) -> Id {
        let mut fields = OccurrenceFields::default();
        attributes.record(&mut fields);
        let mut roots = self.0.lock().unwrap();
        roots.push((fields, attributes.is_root()));
        Id::from_u64(roots.len() as u64)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

#[tokio::test(flavor = "current_thread")]
async fn configured_local_timer_publishes_on_the_grid_despite_failure_and_a_blocked_handler() {
    let traces = OccurrenceRoots::default();
    let _subscriber = tracing::subscriber::set_default(traces.clone());
    let schedule = CronSchedule::new("* * * * * *", Some("America/Chicago")).unwrap();
    let options = CronExecutionOptions {
        timer_threshold: Duration::ZERO,
        ..Default::default()
    };
    assert_eq!(
        schedule.execution_path(options).unwrap(),
        CronExecutionPath::Timer
    );

    let grace = Duration::from_secs(8);
    let mut host = Host::new(grace).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (effect, mut effects) = mpsc::unbounded_channel();
    let through_first = Arc::new(Notify::new());
    for name in ["slow", "neighbor"] {
        let (queue, runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Buffered,
            capacity: 8,
            parallelism: 2,
        })
        .unwrap();
        runner.attach(&mut host, name).unwrap();
        builder.local(name, queue).unwrap();
        builder.route::<Tick>(name).unwrap();
        let sent = effect.clone();
        let gate = through_first.clone();
        let first = AtomicBool::new(true);
        builder
            .handle(name, move |Tick(due): Tick, _| {
                let sent = sent.clone();
                let gate = gate.clone();
                let wait = name == "slow" && first.swap(false, Ordering::SeqCst);
                async move {
                    sent.send((name, due)).unwrap();
                    if wait {
                        gate.notified().await;
                    }
                    Ok(())
                }
            })
            .unwrap();
    }
    let bus = builder.build();
    let unrouted = BusBuilder::new(RuntimeBuilder::default().build()).build();
    let (attempt, mut attempts) = mpsc::unbounded_channel();
    let first_call = AtomicBool::new(true);
    host.cron_timer_publish(PUBLICATION_SCHEDULE, schedule.clone(), move |due| {
        let bus = bus.clone();
        let unrouted = unrouted.clone();
        let attempt = attempt.clone();
        let miss = first_call.swap(false, Ordering::SeqCst);
        async move {
            let origin = TrustedOrigin::authenticated("tenant", "cron", None).unwrap();
            let result = if miss {
                unrouted.send(&Tick(due), origin).await
            } else {
                bus.publish(&Tick(due), origin).await
            };
            if miss {
                assert!(matches!(result, Err(BusError::NoRoute)));
            }
            attempt.send((due, result.is_ok())).unwrap();
            result
        }
    })
    .unwrap();

    let before_start = Utc::now();
    assert!(attempts.try_recv().is_err());
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let failed = timeout(grace, attempts.recv()).await.unwrap().unwrap();
    assert!(!failed.1);
    assert!(failed.0 > before_start);
    let first = timeout(grace, attempts.recv()).await.unwrap().unwrap();
    let second = timeout(grace, attempts.recv()).await.unwrap().unwrap();
    assert!(first.1 && second.1);
    assert!(failed.0 < first.0 && first.0 < second.0);
    for due in [failed.0, first.0, second.0] {
        assert_eq!(due.timestamp_subsec_nanos(), 0);
    }
    // The first slow subscriber is still blocked. Both occurrences were
    // nevertheless admitted and delivered to each subscriber on its own queue.
    let mut delivered = Vec::new();
    for _ in 0..4 {
        delivered.push(timeout(grace, effects.recv()).await.unwrap().unwrap());
    }
    delivered.sort_unstable();
    assert_eq!(
        delivered,
        [
            ("neighbor", first.0),
            ("neighbor", second.0),
            ("slow", first.0),
            ("slow", second.0),
        ]
    );
    stop.shutdown();
    through_first.notify_one();
    timeout(grace, task).await.unwrap().unwrap().unwrap();
    let roots = traces.0.lock().unwrap();
    for due in [failed.0, first.0, second.0].map(|due| due.to_string()) {
        let matching_roots: Vec<_> = roots
            .iter()
            .filter_map(|(fields, root)| {
                (fields.schedule == PUBLICATION_SCHEDULE && fields.due == due).then_some(*root)
            })
            .collect();
        assert_eq!(matching_roots, [true], "publication due at {due}");
    }
}

struct InvokeTick(DateTime<Utc>);

impl Request for InvokeTick {
    type Reply = ();
    type Error = Infallible;
}

#[tokio::test(flavor = "current_thread")]
async fn manual_trigger_publishes_while_timed_invocation_is_blocked_and_refuses_pause() {
    // Both tests use the same tracing callsite. A first hit on a thread without
    // a subscriber can cache it as disabled while the other test is observing it.
    let _subscriber = tracing::subscriber::set_default(tracing_subscriber::Registry::default());
    let grace = Duration::from_secs(8);
    let mut host = Host::new(grace).unwrap();
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    runner.attach(&mut host, "subscriber").unwrap();
    let (delivered, mut publications) = mpsc::unbounded_channel();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("subscriber", queue).unwrap();
    builder.route::<Tick>("subscriber").unwrap();
    builder
        .handle("subscriber", move |Tick(due): Tick, _| {
            let delivered = delivered.clone();
            async move {
                delivered.send(due).unwrap();
                Ok(())
            }
        })
        .unwrap();
    let bus = builder.build();

    let (entered, mut invocations) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let gate = release.clone();
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(move |InvokeTick(due): InvokeTick| {
            let (entered, gate) = (entered.clone(), gate.clone());
            async move {
                entered.send(due).unwrap();
                gate.notified().await;
                Ok(())
            }
        })
        .unwrap();
    let runtime = runtime.build();
    let control = host
        .cron_timer_with_control(
            "ticks",
            CronSchedule::new("* * * * * *", None).unwrap(),
            move |due| {
                let runtime = runtime.clone();
                async move { runtime.invoke(InvokeTick(due)).await.unwrap() }
            },
            move |due| {
                let bus = bus.clone();
                async move {
                    let origin = TrustedOrigin::authenticated("tenant", "cron", None).unwrap();
                    bus.publish(&Tick(due), origin).await
                }
            },
        )
        .unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let first = timeout(grace, invocations.recv()).await.unwrap().unwrap();
    assert!(publications.try_recv().is_err());
    let requested = Utc::now();
    timeout(grace, control.trigger()).await.unwrap().unwrap();
    let manual = timeout(grace, publications.recv()).await.unwrap().unwrap();
    assert!(requested <= manual && manual <= Utc::now());
    assert!(invocations.try_recv().is_err());

    control.pause();
    assert!(matches!(
        control.trigger().await,
        Err(LocalCronTriggerError::Paused)
    ));
    release.notify_one();
    assert!(
        timeout(Duration::from_millis(1500), invocations.recv())
            .await
            .is_err()
    );
    let resumed = Utc::now();
    control.resume();
    let next = timeout(grace, invocations.recv()).await.unwrap().unwrap();
    assert!(next > resumed && next > first);
    assert_eq!(next.timestamp_subsec_nanos(), 0);
    assert!(publications.try_recv().is_err());

    stop.shutdown();
    release.notify_one();
    timeout(grace, task).await.unwrap().unwrap().unwrap();
}
