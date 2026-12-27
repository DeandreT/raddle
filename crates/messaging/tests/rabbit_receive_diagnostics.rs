//! Receive timing from the ordinary managed RabbitMQ listener and local queue.
#![cfg(feature = "rabbitmq-receive")]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_host::{Host, RuntimeMode};
use raddle_messaging::{
    BusBuilder, JsonIngress, LocalQueue, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_rabbitmq::{Connection, Queue, Requeue, Route, Topology};
use serde::{Deserialize, Serialize};
use tokio::{sync::mpsc, time};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Subscriber, subscriber};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{Layer, Registry};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);
const PRIVATE_BODY: &str = "private data that must not enter diagnostics";

#[derive(Serialize, Deserialize)]
struct Work(String);

#[derive(Serialize, Deserialize)]
struct WrongWork(u8);

impl WireMessage for WrongWork {
    const NAME: &'static str = Work::NAME;
    const VERSION: u32 = Work::VERSION;
}

#[derive(Serialize, Deserialize)]
struct WorkLength(usize);

impl WireMessage for WorkLength {
    const NAME: &'static str = "test.receive-diagnostics-length";
    const VERSION: u32 = 1;
}

impl Request for Work {
    type Reply = WorkLength;
    type Error = Infallible;
}

impl WireMessage for Work {
    const NAME: &'static str = "test.receive-diagnostics";
    const VERSION: u32 = 1;
}

#[derive(Debug, Default)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().into(), format!("{value:?}"));
    }
}

#[derive(Default)]
struct ReceiveObservation {
    receipt: Fields,
    decode: Fields,
}

struct Capture(Arc<Mutex<Vec<ReceiveObservation>>>);

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Capture {
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let span = ctx.span(id).unwrap();
        match span.name() {
            "raddle.receive" => {
                let mut observation = ReceiveObservation::default();
                attrs.record(&mut observation.receipt);
                span.extensions_mut().insert(observation);
            }
            "raddle.receive.deserialize" => {
                let parent = span.parent().unwrap();
                let mut extensions = parent.extensions_mut();
                let observation = extensions.get_mut::<ReceiveObservation>().unwrap();
                attrs.record(&mut observation.decode);
            }
            _ => {}
        }
    }

    fn on_record(&self, id: &Id, record: &Record<'_>, ctx: Context<'_, S>) {
        if let Some(observation) = ctx
            .span(id)
            .unwrap()
            .extensions_mut()
            .get_mut::<ReceiveObservation>()
        {
            record.record(&mut observation.receipt);
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let span = ctx.span(&id).unwrap();
        if let Some(observation) = span.extensions_mut().remove::<ReceiveObservation>() {
            self.0.lock().unwrap().push(observation);
        }
    }
}

#[tokio::test]
#[ignore = "requires a disposable numeric-loopback RADDLE_RABBITMQ_TEST_URI"]
async fn ordinary_rabbit_receive_reports_lag_dwell_and_decode_size_only_when_enabled() {
    let observations = Arc::new(Mutex::new(Vec::new()));
    subscriber::set_global_default(Registry::default().with(Capture(observations.clone())))
        .unwrap();
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let authority = uri
        .strip_prefix("amqp://")
        .unwrap()
        .split('/')
        .next()
        .unwrap();
    let address = authority
        .rsplit('@')
        .next()
        .unwrap()
        .split(':')
        .next()
        .unwrap();
    assert!(address.parse::<std::net::Ipv4Addr>().unwrap().is_loopback());
    let connection = Connection::connect(&uri).await.unwrap();
    let normal = Envelope::with_identity(
        Uuid::new_v4(),
        Utc::now() - TimeDelta::seconds(2),
        &Work(PRIVATE_BODY.into()),
    )
    .unwrap();
    let future = Envelope::with_identity(
        Uuid::new_v4(),
        Utc::now() + TimeDelta::hours(1),
        &Work(format!("{PRIVATE_BODY} with a different body length")),
    )
    .unwrap();
    let wrong_body = Envelope::encode(&WrongWork(7)).unwrap();
    let direct = Envelope::encode(&Work(PRIVATE_BODY.into())).unwrap();
    for trace in [true, false] {
        let physical = format!("receive-diagnostics-{}", Uuid::new_v4());
        connection
            .declare_topology(
                &Topology::new(
                    [],
                    [Queue {
                        name: physical.clone(),
                        durable: true,
                    }],
                    [],
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let publisher = connection
            .publisher([Route {
                alias: "orders".into(),
                exchange: String::new(),
                routing_key: physical.clone(),
            }])
            .await
            .unwrap();
        let (queue, runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Buffered,
            capacity: 4,
            parallelism: 1,
        })
        .unwrap();
        let mut intake = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
        let stop_intake = intake.handle();
        let mut runtime = RuntimeBuilder::default();
        runtime
            .handle(|work: Work| async move { Ok(WorkLength(work.0.len())) })
            .unwrap();
        let mut builder = BusBuilder::new(runtime.build());
        let (completed, mut receipts) = mpsc::channel(3);
        builder.local("orders", queue.clone()).unwrap();
        builder
            .handle("orders", move |Work(body), context| {
                assert!(body.starts_with(PRIVATE_BODY));
                completed.try_send(context.envelope().id()).unwrap();
                async { Ok(()) }
            })
            .unwrap();
        let bus = builder.build();
        let origin = TrustedOrigin::authenticated("test", "broker", None).unwrap();
        let receive = bus
            .rabbit_receive(
                "orders",
                origin.clone(),
                JsonIngress::new(Default::default()),
                1,
                None,
                |_| Requeue::No,
            )
            .unwrap();
        let receive = if trace {
            receive.trace_receive(true)
        } else {
            receive
        };
        receive
            .attach(&mut intake, "receive", connection.clone(), &physical, 1)
            .unwrap();
        let intake = tokio::spawn(intake.run());
        assert_eq!(
            bus.invoke(Work("invoke".into()), origin.clone())
                .await
                .unwrap()
                .0,
            6
        );
        publisher.publish("orders", &normal).await.unwrap();
        publisher.publish("orders", &wrong_body).await.unwrap();
        publisher.publish("orders", &future).await.unwrap();
        time::timeout(WAIT, async {
            while queue.snapshot().buffered < 3 {
                time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        bus.receiving_endpoint("orders", origin)
            .unwrap()
            .dispatch(direct.clone())
            .await
            .unwrap();
        assert_eq!(receipts.try_recv(), Err(mpsc::error::TryRecvError::Empty));
        time::sleep(Duration::from_millis(30)).await;

        let mut owner = Host::new(WAIT).unwrap();
        runner.attach(&mut owner, "handler").unwrap();
        let stop_owner = owner.handle();
        let owner = tokio::spawn(owner.run());
        for expected in [normal.id(), future.id(), direct.id()] {
            let id = time::timeout(WAIT, receipts.recv()).await.unwrap().unwrap();
            assert_eq!(id, expected);
        }
        stop_intake.shutdown();
        stop_owner.shutdown();
        time::timeout(WAIT, intake).await.unwrap().unwrap().unwrap();
        time::timeout(WAIT, owner).await.unwrap().unwrap().unwrap();
        assert_eq!(queue.snapshot().failed, 1);
        publisher.close().await.unwrap();
    }
    connection.close().await.unwrap();

    let observed = observations.lock().unwrap();
    assert_eq!(observed.len(), 3);
    let mut by_size = BTreeMap::new();
    for observation in observed.iter() {
        assert_eq!(observation.decode.0.len(), 1);
        let size = observation.decode.0["payload_size_bytes"]
            .parse::<usize>()
            .unwrap();
        assert!(by_size.insert(size, &observation.receipt.0).is_none());
    }
    for (envelope, has_lag, has_dwell) in [
        (normal, true, true),
        (wrong_body, true, false),
        (future, false, true),
    ] {
        let fields = by_size[&envelope.to_vec().unwrap().len()];
        assert_eq!(fields["endpoint"], "\"orders\"");
        assert_eq!(fields["transport"], "\"rabbitmq\"");
        assert_eq!(
            fields.len(),
            2 + usize::from(has_lag) + usize::from(has_dwell)
        );
        assert_eq!(fields.contains_key("transport_lag_ms"), has_lag);
        assert_eq!(fields.contains_key("receive_dwell_ms"), has_dwell);
        if has_dwell {
            assert!(fields["receive_dwell_ms"].parse::<u64>().unwrap() >= 25);
        }
        assert!(!format!("{fields:?}").contains(PRIVATE_BODY));
    }
}
