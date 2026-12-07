//! Node-local broadcast uses only the receiver paths appropriate to its mode.
#![allow(clippy::unwrap_used)]

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use raddle::{
    Event, EventDelivery, Runtime, RuntimeBuilder, SubscriptionName,
    transport::{Transport, TransportError},
    wire::{Envelope, WireMessage},
};
use raddle_host::Host;
use raddle_messaging::{
    BusBuilder, BusError, LocalBroadcast, LocalQueue, QueueMode, QueueSettings, TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use tokio::{sync::mpsc, time::timeout};

const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Invalidate(u32);
impl WireMessage for Invalidate {
    const NAME: &'static str = "fixture.invalidate";
    const VERSION: u32 = 1;
}
impl Event for Invalidate {
    type Error = Infallible;
}

struct NeverPublished;
impl Transport for NeverPublished {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("node-local broadcast must not use a normal remote route");
    }
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("catalog", "fixture", None).unwrap()
}

fn runtime(count: Arc<AtomicUsize>) -> Runtime {
    let mut runtime = RuntimeBuilder::default();
    runtime
        .subscribe(
            SubscriptionName::try_new("inline").unwrap(),
            move |_: EventDelivery<Invalidate>| {
                count.fetch_add(1, Ordering::SeqCst);
                async { Ok(()) }
            },
        )
        .unwrap();
    runtime.build()
}

#[tokio::test]
async fn managed_local_routes_admit_independent_handlers_and_skip_the_normal_remote_route() {
    let count = Arc::new(AtomicUsize::new(0));
    let mut builder = BusBuilder::new(runtime(count.clone()));
    let mut host = Host::new(WAIT).unwrap();
    let (observed, mut events) = mpsc::unbounded_channel();
    for destination in ["cache", "audit"] {
        let (queue, runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Buffered,
            capacity: 4,
            parallelism: 1,
        })
        .unwrap();
        runner.attach(&mut host, destination).unwrap();
        builder.local(destination, queue).unwrap();
        let observed = observed.clone();
        builder
            .handle(
                destination,
                move |Invalidate(value): Invalidate, context| {
                    let observed = observed.clone();
                    async move {
                        assert_eq!(context.origin().tenant(), "catalog");
                        observed
                            .send((destination, value, context.envelope().id()))
                            .unwrap();
                        Ok(())
                    }
                },
            )
            .unwrap();
        builder.route::<Invalidate>(destination).unwrap();
    }
    builder.remote("external", NeverPublished).unwrap();
    builder.route::<Invalidate>("external").unwrap();
    let bus = builder.build();
    let handle = host.handle();
    let run = tokio::spawn(host.run());
    assert!(matches!(
        bus.broadcast_local(Invalidate(5), origin()).await.unwrap(),
        LocalBroadcast::Admitted
    ));
    let first = timeout(WAIT, events.recv()).await.unwrap().unwrap();
    let second = timeout(WAIT, events.recv()).await.unwrap().unwrap();
    let mut lanes = [first.0, second.0];
    lanes.sort_unstable();
    assert_eq!(lanes, ["audit", "cache"]);
    assert_eq!((first.1, second.1, first.2), (5, 5, second.2));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    handle.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn serverless_and_unrouted_managed_buses_invoke_local_subscribers_mediator_refuses() {
    let count = Arc::new(AtomicUsize::new(0));
    let local = runtime(count.clone());
    for mut builder in [
        BusBuilder::new(local.clone()),
        BusBuilder::serverless(local.clone()),
    ] {
        builder.remote("external", NeverPublished).unwrap();
        builder.route::<Invalidate>("external").unwrap();
        let result = builder
            .build()
            .broadcast_local(Invalidate(1), origin())
            .await
            .unwrap();
        let LocalBroadcast::Invoked(report) = result else {
            panic!("expected inline delivery")
        };
        assert!(report.is_success());
        assert_eq!(report.outcomes().len(), 1);
    }
    let disabled = BusBuilder::mediator_only(local).build();
    assert!(matches!(
        disabled.broadcast_local(Invalidate(2), origin()).await,
        Err(BusError::MessagingDisabled)
    ));
    assert_eq!(count.load(Ordering::SeqCst), 2);
}
