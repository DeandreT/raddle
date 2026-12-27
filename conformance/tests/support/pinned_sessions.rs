use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{BusBuilder, LocalQueue, MessageBus, QueueError, QueueMode, QueueSettings};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc};
use tracing::field::{Field, Visit};
use tracing_subscriber::Layer;
use uuid::Uuid;

pub(super) type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
pub(super) const TOPIC: &str = "session-orders";
pub(super) const SUBSCRIPTION: &str = "fulfillment";
pub(super) const WAIT: Duration = Duration::from_secs(6);

#[derive(Serialize, Deserialize)]
pub(super) struct Order(pub(super) u32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.pinned-order";
    const VERSION: u32 = 1;
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Event {
    Unavailable,
    Grant(&'static str),
    Started(&'static str, Uuid, u32),
    Effect(&'static str, Uuid, u32),
    Settled(&'static str, Uuid),
    Released(&'static str),
}

#[derive(Clone, Copy)]
pub(super) struct Lane {
    pub(super) session: &'static str,
    pub(super) endpoint: &'static str,
    pub(super) tenant: &'static str,
}

pub(super) const RED: Lane = Lane {
    session: "red",
    endpoint: "red-orders",
    tenant: "red-tenant",
};
pub(super) const BLUE: Lane = Lane {
    session: "blue",
    endpoint: "blue-orders",
    tenant: "blue-tenant",
};

impl Lane {
    pub(super) fn bus(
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
}

pub(super) fn message(number: u32, lane: Lane) -> TestResult<Envelope> {
    Ok(Envelope::encode(&Order(number))?
        .with_header("session-id".into(), lane.session.into())?
        .with_header("tenant".into(), "wire-tenant".into())?
        .with_header("destination".into(), "wire-route".into())?)
}

pub(super) async fn event(events: &mut mpsc::UnboundedReceiver<Event>) -> TestResult<Event> {
    Ok(tokio::time::timeout(WAIT, events.recv())
        .await?
        .ok_or("listener events closed")?)
}

pub(super) struct BrokerEvents<F>(pub(super) mpsc::UnboundedSender<Event>, pub(super) F);

impl<S, F> Layer<S> for BrokerEvents<F>
where
    S: tracing::Subscriber,
    F: Fn(&str, &str, i64) + 'static,
{
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() != "raddle_servicebus::host" {
            return;
        }
        let name = event.metadata().name();
        if name == "next_session_unavailable" {
            let _ = self.0.send(Event::Unavailable);
            return;
        }
        let mut fields = BrokerFields::default();
        event.record(&mut fields);
        let Some(session) = fields.session else {
            return;
        };
        if let Some(deadline) = fields.deadline {
            (self.1)(name, session, deadline);
        }
        let observed = match (name, fields.id) {
            ("pinned_session_granted" | "next_session_granted", _) => Event::Grant(session),
            ("pinned_delivery_settled" | "next_delivery_settled", Some(id)) => {
                Event::Settled(session, id)
            }
            ("next_session_released", _) => Event::Released(session),
            _ => return,
        };
        let _ = self.0.send(observed);
    }
}

#[derive(Default)]
struct BrokerFields {
    session: Option<&'static str>,
    id: Option<Uuid>,
    deadline: Option<i64>,
}

impl Visit for BrokerFields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "session_id" {
            self.session = [RED.session, BLUE.session]
                .into_iter()
                .find(|id| *id == value);
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == "locked_until_unix_ms" {
            self.deadline = Some(value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message_id" {
            self.id = format!("{value:?}").parse().ok();
        }
    }
}
