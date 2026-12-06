//! Storeless timer publication through ordinary application routes.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::{DateTime, Utc};
use raddle::{RuntimeBuilder, wire::WireMessage};
use raddle_host::Host;
use raddle_messaging::{BusBuilder, BusError, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use raddle_postgres::{CronExecutionOptions, CronExecutionPath, CronSchedule};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};
use tracing::{
    Event, Metadata, Subscriber,
    span::{Attributes, Id, Record},
};

#[derive(Serialize, Deserialize)]
struct Tick(DateTime<Utc>);

impl WireMessage for Tick {
    const NAME: &'static str = "test.recurring-publication";
    const VERSION: u32 = 1;
}

#[derive(Clone, Default)]
struct OccurrenceRoots(Arc<Mutex<Vec<bool>>>);

impl Subscriber for OccurrenceRoots {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.name() == "raddle.recurring.occurrence"
    }

    fn new_span(&self, attributes: &Attributes<'_>) -> Id {
        let mut roots = self.0.lock().unwrap();
        roots.push(attributes.is_root());
        Id::from_u64(roots.len() as u64)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

#[tokio::test]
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
    host.cron_timer_publish("ticks", schedule.clone(), move |due| {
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
    assert!(roots.len() >= 3 && roots.iter().all(|root| *root));
}
