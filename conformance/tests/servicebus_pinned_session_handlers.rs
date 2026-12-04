//! Caller-driven pinned session listeners with configured inline handlers.

use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, ServiceFailure, ServiceState};
use raddle_messaging::{
    BusBuilder, JsonIngress, LocalQueue, MessageBus, QueueError, QueueMode, QueueSettings,
    TrustedOrigin,
};
use raddle_servicebus::{Connection, PinnedSubscription, SessionRenewal, Source};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc, watch};
use tracing::field::{Field, Visit};
use tracing_subscriber::{Layer, layer::SubscriberExt};
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
const TOPIC: &str = "session-orders";
const SUBSCRIPTION: &str = "fulfillment";
const WAIT: Duration = Duration::from_secs(6);

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.pinned-order";
    const VERSION: u32 = 1;
}

#[derive(Debug, Eq, PartialEq)]
enum Event {
    Grant(&'static str),
    Started(&'static str, Uuid, u32),
    Effect(&'static str, Uuid, u32),
    Settled(&'static str, Uuid),
}

#[derive(Clone, Copy)]
struct Lane {
    session: &'static str,
    endpoint: &'static str,
    tenant: &'static str,
}

const RED: Lane = Lane {
    session: "red",
    endpoint: "red-orders",
    tenant: "red-tenant",
};
const BLUE: Lane = Lane {
    session: "blue",
    endpoint: "blue-orders",
    tenant: "blue-tenant",
};

impl Lane {
    fn bus(
        self,
        events: mpsc::UnboundedSender<Event>,
        release_red: Arc<Notify>,
    ) -> TestResult<MessageBus> {
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        let (queue, _) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 1,
            parallelism: 1,
        })?;
        bus.local(self.endpoint, queue)?;
        bus.route::<Order>(self.endpoint)?;
        bus.handle::<Order, _, _>(self.endpoint, move |order, context| {
            let events = events.clone();
            let release_red = release_red.clone();
            async move {
                assert_eq!(context.origin().tenant(), self.tenant);
                assert_eq!(context.origin().source(), self.endpoint);
                assert_eq!(
                    context.header::<String>("tenant").as_deref(),
                    Ok("wire-tenant")
                );
                assert_eq!(
                    context.header::<String>("destination").as_deref(),
                    Ok("wire-route")
                );
                assert_eq!(
                    context.header::<String>("session-id").as_deref(),
                    Ok(self.session)
                );
                let id = context.envelope().id();
                events
                    .send(Event::Started(self.session, id, order.0))
                    .map_err(|_| QueueError::Handler)?;
                if self.session == RED.session && order.0 == 1 {
                    release_red.notified().await;
                }
                events
                    .send(Event::Effect(self.session, id, order.0))
                    .map_err(|_| QueueError::Handler)?;
                Ok(())
            }
        })?;
        Ok(bus.build())
    }

    async fn listen(
        self,
        connection: &Connection,
        bus: MessageBus,
        events: mpsc::UnboundedSender<Event>,
        stop: watch::Receiver<bool>,
    ) -> TestResult {
        let origin = TrustedOrigin::authenticated(self.tenant, self.endpoint, None)?;
        let mut receiver = connection
            .receiver(
                Source::Subscription {
                    topic: TOPIC.into(),
                    subscription: SUBSCRIPTION.into(),
                },
                Some(self.session),
                0,
            )
            .await?;
        assert_eq!(receiver.session_id(), Some(self.session));
        events.send(Event::Grant(self.session))?;
        let ingress = JsonIngress::new(Default::default());
        while !*stop.borrow() {
            let mut batch = receiver.receive(1, Duration::from_millis(250)).await?;
            let Some(record) = batch.first_mut() else {
                continue;
            };
            assert!(!record.is_settled());
            let id = record
                .native_message_id()
                .ok_or("missing native MessageId")?
                .parse()?;
            let bytes = record.data_body()?;
            receiver
                .with_session_renewal(
                    SessionRenewal {
                        interval: Duration::from_secs(12),
                        maximum_duration: Duration::from_secs(30),
                    },
                    bus.receive(&ingress, bytes, origin.clone(), Utc::now(), true),
                )
                .await??;
            receiver.complete(record).await?;
            assert!(record.is_settled());
            events.send(Event::Settled(self.session, id))?;
        }
        receiver.close().await?;
        Ok(())
    }
}

fn message(number: u32, lane: Lane) -> TestResult<Envelope> {
    Ok(Envelope::encode(&Order(number))?
        .with_header("session-id".into(), lane.session.into())?
        .with_header("tenant".into(), "wire-tenant".into())?
        .with_header("destination".into(), "wire-route".into())?)
}

async fn event(events: &mut mpsc::UnboundedReceiver<Event>) -> TestResult<Event> {
    Ok(tokio::time::timeout(WAIT, events.recv())
        .await?
        .ok_or("listener events closed")?)
}

struct BrokerEvents(mpsc::UnboundedSender<Event>);

impl<S: tracing::Subscriber> Layer<S> for BrokerEvents {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() != "raddle_servicebus::host" {
            return;
        }
        let mut fields = BrokerFields::default();
        event.record(&mut fields);
        let Some(session) = fields.session else {
            return;
        };
        let observed = match (event.metadata().name(), fields.id) {
            ("pinned_session_granted", _) => Event::Grant(session),
            ("pinned_delivery_settled", Some(id)) => Event::Settled(session, id),
            _ => return,
        };
        let _ = self.0.send(observed);
    }
}

#[derive(Default)]
struct BrokerFields {
    session: Option<&'static str>,
    id: Option<Uuid>,
}

impl Visit for BrokerFields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "session_id" {
            self.session = [RED.session, BLUE.session]
                .into_iter()
                .find(|id| *id == value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message_id" {
            self.id = format!("{value:?}").parse().ok();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fixture-owned Switchyard with a session-required fulfillment subscription"]
async fn host_runs_and_joins_pinned_subscription_handlers() -> TestResult {
    let amqp: SocketAddr = std::env::var("RADDLE_SESSION_FIXTURE_AMQP")?.parse()?;
    if !amqp.ip().is_loopback() {
        return Err("fixture AMQP address must be loopback".into());
    }
    let connection = std::fs::read_to_string(
        std::env::var_os("RADDLE_SESSION_FIXTURE_CONNECTION_FILE")
            .ok_or("missing connection file")?,
    )?;
    let sender = Connection::emulator(connection.trim(), amqp).await?;
    let listeners = Connection::emulator(connection.trim(), amqp).await?;
    let publisher = sender.publisher([("orders".into(), TOPIC.into())]).await?;
    let first = message(1, RED)?;
    let follower = message(2, RED)?;
    let independent = message(3, BLUE)?;
    let release_red = Arc::new(Notify::new());
    let (tx, mut events) = mpsc::unbounded_channel();
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(BrokerEvents(tx.clone())),
    )?;

    let mut host = Host::new(WAIT)?;
    for lane in [RED, BLUE] {
        let bus = lane.bus(tx.clone(), release_red.clone())?;
        let origin = TrustedOrigin::authenticated(lane.tenant, lane.endpoint, None)?;
        PinnedSubscription {
            topic: TOPIC.into(),
            subscription: SUBSCRIPTION.into(),
            session_id: lane.session.into(),
            operation_timeout: Duration::from_secs(3),
        }
        .attach(
            &mut host,
            lane.endpoint,
            RestartPolicy::NEVER,
            listeners.clone(),
            move |envelope| {
                let (bus, origin) = (bus.clone(), origin.clone());
                async move {
                    bus.dispatch(
                        raddle_messaging::MessageContext::new(origin, envelope, Utc::now()),
                        true,
                    )
                    .await
                    .map_err(|error| {
                        eprintln!("configured inline dispatch failed: {error}");
                        ServiceFailure::Permanent
                    })
                }
            },
        )?;
    }
    let handle = host.handle();
    assert!(
        handle
            .snapshot()
            .services
            .iter()
            .all(|service| service.state == ServiceState::Registered && service.attempt == 0)
    );
    assert!(events.try_recv().is_err());
    let task = tokio::spawn(host.run());
    let observed: TestResult = async {
        async fn expect(
            events: &mut mpsc::UnboundedReceiver<Event>,
            expected: Event,
        ) -> TestResult {
            let actual = event(events).await?;
            if actual != expected {
                return Err(format!("expected {expected:?}, got {actual:?}").into());
            }
            Ok(())
        }
        match event(&mut events).await? {
            Event::Grant("red") => expect(&mut events, Event::Grant("blue")).await?,
            Event::Grant("blue") => expect(&mut events, Event::Grant("red")).await?,
            observed => {
                return Err(format!("unexpected event before admission: {observed:?}").into());
            }
        }
        assert!(
            handle
                .snapshot()
                .services
                .iter()
                .all(|service| service.state == ServiceState::Ready && service.attempt == 1)
        );
        publisher.publish("orders", &first).await?;
        publisher.publish("orders", &follower).await?;
        expect(&mut events, Event::Started("red", first.id(), 1)).await?;
        publisher.publish("orders", &independent).await?;
        for expected in [
            Event::Started("blue", independent.id(), 3),
            Event::Effect("blue", independent.id(), 3),
            Event::Settled("blue", independent.id()),
        ] {
            expect(&mut events, expected).await?;
        }
        if let Ok(early) = events.try_recv() {
            return Err(format!("unexpected work while red was held: {early:?}").into());
        }
        release_red.notify_one();
        for expected in [
            Event::Effect("red", first.id(), 1),
            Event::Settled("red", first.id()),
            Event::Started("red", follower.id(), 2),
            Event::Effect("red", follower.id(), 2),
            Event::Settled("red", follower.id()),
        ] {
            expect(&mut events, expected).await?;
        }
        Ok(())
    }
    .await;
    release_red.notify_one();
    handle.shutdown();
    tokio::time::timeout(WAIT + Duration::from_secs(1), task).await???;
    assert!(
        handle
            .snapshot()
            .services
            .iter()
            .all(|service| service.state == ServiceState::Stopped && service.attempt == 1)
    );
    assert!(events.try_recv().is_err());
    observed?;

    // Independently verify the broker released both configured grants before
    // the original lease expired. The host's connection is still alive here.
    for lane in [RED, BLUE] {
        let receiver = tokio::time::timeout(
            WAIT,
            sender.receiver(
                Source::Subscription {
                    topic: TOPIC.into(),
                    subscription: SUBSCRIPTION.into(),
                },
                Some(lane.session),
                0,
            ),
        )
        .await??;
        assert_eq!(receiver.session_id(), Some(lane.session));
        receiver.close().await?;
    }
    listeners.close().await?;
    publisher.close().await?;
    sender.close().await?;
    println!(
        "registered_host_only=true; configured_grants=[red,blue]; admission_confirmed=[{},{},{}]; \
         blue_effect_and_settlement_while_red_held=true; red_effect_and_settlement=[1,2]; \
         configured_tenants=[red-tenant,blue-tenant]; host_joined=true; broker_grants_released=[red,blue]; original_lease=true",
        first.id(),
        follower.id(),
        independent.id(),
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fixture-owned Switchyard with a session-required fulfillment subscription"]
async fn pinned_subscription_handlers_run_sequentially_per_session() -> TestResult {
    let amqp: SocketAddr = std::env::var("RADDLE_SESSION_FIXTURE_AMQP")?.parse()?;
    if !amqp.ip().is_loopback() {
        return Err("fixture AMQP address must be loopback".into());
    }
    let connection = std::fs::read_to_string(
        std::env::var_os("RADDLE_SESSION_FIXTURE_CONNECTION_FILE")
            .ok_or("missing connection file")?,
    )?;
    let connection = connection.trim();
    let sender = Connection::emulator(connection, amqp).await?;
    let publisher = sender.publisher([("orders".into(), TOPIC.into())]).await?;
    let first = message(1, RED)?;
    let follower = message(2, RED)?;
    let independent = message(3, BLUE)?;
    for message in [&first, &follower] {
        publisher.publish("orders", message).await?;
    }

    let (tx, mut events) = mpsc::unbounded_channel();
    let (stop, shutdown) = watch::channel(false);
    let release_red = Arc::new(Notify::new());
    let (start_blue, blue_start) = tokio::sync::oneshot::channel();
    let red = Connection::emulator(connection, amqp).await?;
    let blue = Connection::emulator(connection, amqp).await?;
    let red_bus = RED.bus(tx.clone(), release_red.clone())?;
    let blue_bus = BLUE.bus(tx.clone(), release_red.clone())?;
    let red_events = tx.clone();

    let observe = async {
        let result = async {
            assert_eq!(event(&mut events).await?, Event::Grant("red"));
            assert_eq!(
                event(&mut events).await?,
                Event::Started("red", first.id(), 1)
            );
            publisher.publish("orders", &independent).await?;
            start_blue
                .send(())
                .map_err(|_| "blue listener did not start")?;
            for expected in [
                Event::Grant("blue"),
                Event::Started("blue", independent.id(), 3),
                Event::Effect("blue", independent.id(), 3),
                Event::Settled("blue", independent.id()),
            ] {
                assert_eq!(event(&mut events).await?, expected);
            }
            assert!(
                events.try_recv().is_err(),
                "red follower started before the held handler returned"
            );
            release_red.notify_one();
            for expected in [
                Event::Effect("red", first.id(), 1),
                Event::Settled("red", first.id()),
                Event::Started("red", follower.id(), 2),
                Event::Effect("red", follower.id(), 2),
                Event::Settled("red", follower.id()),
            ] {
                assert_eq!(event(&mut events).await?, expected);
            }
            Ok(())
        }
        .await;
        release_red.notify_one();
        stop.send_replace(true);
        result
    };
    let blue_listener = async {
        if blue_start.await.is_ok() {
            BLUE.listen(&blue, blue_bus, tx, shutdown.clone()).await
        } else {
            Ok(())
        }
    };
    let (red_result, blue_result, observed): (_, _, TestResult) =
        tokio::time::timeout(Duration::from_secs(35), async {
            tokio::join!(
                RED.listen(&red, red_bus, red_events, shutdown.clone()),
                blue_listener,
                observe
            )
        })
        .await?;
    red.close().await?;
    blue.close().await?;
    publisher.close().await?;
    sender.close().await?;
    red_result?;
    blue_result?;
    observed?;
    println!(
        "source={TOPIC}/Subscriptions/{SUBSCRIPTION}; configured_grants=[red,blue]; \
         red_started=1; blue_effect_and_settlement=3_while_red_held; \
         red_effect_and_settlement=[1,2]; tenants=[red-tenant,blue-tenant]; \
         listener_loops_joined_and_links_closed=true; original_ids=[{},{},{}]",
        first.id(),
        follower.id(),
        independent.id()
    );
    Ok(())
}
