//! Application policies are frozen over the actual bus registrations.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use raddle::{
    RuntimeBuilder,
    transport::{Transport, TransportError},
    wire::{Envelope, WireMessage},
};
use raddle_host::Host;
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, MessageContext, TrustedOrigin,
    composition::Group,
    effects::HandlerOutput,
    endpoint_policy::{EndpointDeadline, EndpointKind, EndpointSelection},
    handler_routing::HandlerSet,
    routing::RoutingConfig,
    scoped::{LocalOnlyFlush, ScopedHandler},
};
use raddle_postgres::{Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::Notify;

#[derive(Deserialize, Serialize)]
struct Message;

impl WireMessage for Message {
    const NAME: &'static str = "test.endpoint-bootstrap-policy";
    const VERSION: u32 = 1;
}

struct Handler(Arc<Notify>);

impl ScopedHandler<Message> for Handler {
    type Resources = ();
    type Reply = ();
    type Error = std::convert::Infallible;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        _: &'a Message,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, Self::Error>> {
        Box::pin(async {
            Ok(HandlerOutput {
                reply: (),
                effects: Default::default(),
            })
        })
    }

    fn after_commit<'a>(
        &'a self,
        _: &'a mut (),
        _: &'a raddle_messaging::scoped::CommitReceipt,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async {
            self.0.notify_one();
            Ok(())
        })
    }
}

struct SlowSender;

impl Transport for SlowSender {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        tokio::time::sleep(Duration::from_millis(40)).await;
        Ok(())
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn bootstrap_applies_endpoint_defaults_once_including_late_convention_but_skips_system(
    pool: PgPool,
) {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    let quick = EndpointDeadline::new(Duration::from_millis(1)).unwrap();
    let ordinary = EndpointDeadline::new(Duration::from_secs(5)).unwrap();
    for (label, selection, limit) in [
        ("all", EndpointSelection::All, ordinary),
        (
            "sender",
            EndpointSelection::Kind(EndpointKind::Sender),
            quick,
        ),
        (
            "listener",
            EndpointSelection::Kind(EndpointKind::Listener),
            ordinary,
        ),
        (
            "local",
            EndpointSelection::Kind(EndpointKind::Local),
            ordinary,
        ),
        ("convention", EndpointSelection::Convention, ordinary),
    ] {
        let trace = trace.clone();
        bus.endpoint_policy(selection, move |endpoint| {
            trace
                .lock()
                .unwrap()
                .push((endpoint.name.to_owned(), label));
            Some(limit)
        })
        .unwrap();
    }
    bus.remote("sender", SlowSender).unwrap();
    bus.remote("explicit", SlowSender).unwrap();
    bus.remote("control", SlowSender).unwrap();
    bus.system_endpoint("control").unwrap();
    bus.endpoint_deadline("explicit", ordinary).unwrap();
    let store = Store::new(pool.clone());
    bus.durable("listener", store.clone()).unwrap();
    let completed = Arc::new(Notify::new());
    let mut routing = RoutingConfig::default();
    let registration =
        HandlerSet::<Message, _>::new(Group::new("handler", Arc::new(Handler(completed.clone()))))
            .register_routed(
                &mut bus,
                &mut routing,
                "late",
                store,
                Arc::new(LocalOnlyFlush),
            )
            .unwrap();
    assert!(trace.lock().unwrap().is_empty());
    let mut host = Host::new(Duration::from_secs(10)).unwrap();
    for (name, _, runner) in registration.owners.local {
        runner.attach(&mut host, &name).unwrap();
    }
    let stop = host.handle();
    let owned = tokio::spawn(host.run());
    let bus = bus.build_routed(routing).unwrap();
    let expected = [
        ("explicit", "all"),
        ("explicit", "sender"),
        ("late", "all"),
        ("late", "local"),
        ("late", "convention"),
        ("listener", "all"),
        ("listener", "listener"),
        ("sender", "all"),
        ("sender", "sender"),
    ]
    .map(|(name, label)| (name.to_owned(), label));
    assert_eq!(*trace.lock().unwrap(), expected);

    let origin = || TrustedOrigin::authenticated("tenant", "source", None).unwrap();
    for _ in 0..2 {
        assert!(matches!(
            bus.send_to("sender", &Message, origin()).await,
            Err(BusError::EndpointTimedOut)
        ));
        bus.send_to("explicit", &Message, origin()).await.unwrap();
        bus.send_to("control", &Message, origin()).await.unwrap();
        bus.send_to("listener", &Message, origin()).await.unwrap();
        bus.send(&Message, origin()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), completed.notified())
            .await
            .unwrap();
    }
    let custody: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raddle_jobs WHERE destination='listener' AND status='ready'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(custody, 2);
    assert_eq!(*trace.lock().unwrap(), expected);
    stop.shutdown();
    owned.await.unwrap().unwrap();
    println!(
        "each matching policy ran once at bootstrap; late convention executed through owned Host, explicit sender deadline won, listener retained custody and system sender bypassed defaults"
    );
}
