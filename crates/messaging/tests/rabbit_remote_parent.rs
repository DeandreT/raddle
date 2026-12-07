//! A detached RabbitMQ receiver resumes a producer's exported trace.
#![cfg(feature = "rabbitmq-receive")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use opentelemetry::trace::{
    FutureExt, SpanContext, SpanId, SpanKind, TraceContextExt, Tracer, TracerProvider,
};
use opentelemetry::{Context, global};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use raddle::RuntimeBuilder;
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RuntimeMode};
use raddle_messaging::{
    BusBuilder, JsonIngress, LocalQueue, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_rabbitmq::{Connection, Queue, Requeue, Route, Topology};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::time::timeout;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(12);
const CONSUME: &str = "raddle.rabbitmq.consume";

#[derive(Deserialize, Serialize)]
struct Probe;

impl WireMessage for Probe {
    const NAME: &'static str = "test.rabbit-remote-parent";
    const VERSION: u32 = 1;
}

async fn receive(
    connection: &Connection,
    producer: &Context,
    envelopes: &[Envelope],
    enabled: bool,
) -> Vec<(Uuid, SpanContext)> {
    let physical = format!("remote-parent-{}", Uuid::new_v4());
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
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
    let stop = host.handle();
    let (observed, mut receipts) = mpsc::channel(envelopes.len());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("orders", queue).unwrap();
    builder
        .handle("orders", move |Probe, context| {
            let active = Context::current().span().span_context().clone();
            observed
                .try_send((context.envelope().id(), active))
                .unwrap();
            async { Ok(()) }
        })
        .unwrap();
    builder
        .build()
        .rabbit_receive(
            "orders",
            TrustedOrigin::authenticated("tenant", "orders-peer", None).unwrap(),
            JsonIngress::new(Default::default()),
            1,
            None,
            |_| Requeue::No,
        )
        .unwrap()
        .trace_receive(enabled)
        .attach(&mut host, "receive", connection.clone(), &physical, 1)
        .unwrap();
    // The worker starts in a different task under an empty context. Only
    // serialized wire metadata can associate it with the publisher's trace.
    let worker = tokio::spawn(host.run().with_context(Context::new()));
    for envelope in envelopes {
        publisher
            .publish("orders", envelope)
            .with_context(producer.clone())
            .await
            .unwrap();
    }
    let mut contexts = Vec::new();
    for _ in envelopes {
        contexts.push(timeout(WAIT, receipts.recv()).await.unwrap().unwrap());
    }
    stop.shutdown();
    timeout(WAIT, worker).await.unwrap().unwrap().unwrap();
    publisher.close().await.unwrap();
    contexts
}

#[tokio::test]
#[ignore = "requires a disposable numeric-loopback RADDLE_RABBITMQ_TEST_URI"]
async fn detached_inline_rabbit_consumer_has_the_exported_remote_parent() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    global::set_tracer_provider(provider.clone());
    let tracer = provider.tracer("fixture.publisher");
    let producer = Context::new().with_span(
        tracer.build_with_context(
            tracer
                .span_builder("fixture.rabbit.publish")
                .with_kind(SpanKind::Producer),
            &Context::new(),
        ),
    );
    let sending = producer.span().span_context().clone();
    let traceparent = format!(
        "00-{}-{}-{:02x}",
        sending.trace_id(),
        sending.span_id(),
        sending.trace_flags().to_u8()
    );
    let valid = Envelope::encode(&Probe)
        .unwrap()
        .with_header("traceparent".into(), traceparent.clone())
        .unwrap();
    let invalid = Envelope::encode(&Probe)
        .unwrap()
        .with_header(
            "traceparent".into(),
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01".into(),
        )
        .unwrap();
    let disabled = Envelope::encode(&Probe)
        .unwrap()
        .with_header("traceparent".into(), traceparent)
        .unwrap();
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let authority = uri
        .strip_prefix("amqp://")
        .unwrap()
        .split('/')
        .next()
        .unwrap();
    let host = authority
        .rsplit('@')
        .next()
        .unwrap()
        .split(':')
        .next()
        .unwrap();
    assert_eq!(host, "127.0.0.1");
    let connection = Connection::connect(&uri).await.unwrap();
    let selected = receive(
        &connection,
        &producer,
        &[valid.clone(), invalid.clone()],
        true,
    )
    .await;
    let unselected = receive(&connection, &producer, &[disabled], false).await;
    connection.close().await.unwrap();
    assert!(!unselected[0].1.is_valid());
    producer.span().end();
    provider.force_flush().unwrap();

    let exported = exporter.get_finished_spans().unwrap();
    let producers: Vec<_> = exported
        .iter()
        .filter(|span| span.span_kind == SpanKind::Producer)
        .collect();
    let [published] = producers.as_slice() else {
        panic!("expected one exported producer")
    };
    assert_eq!(published.span_context, sending);
    let consumed: Vec<_> = exported
        .iter()
        .filter(|span| span.name == CONSUME)
        .collect();
    assert_eq!(consumed.len(), 2);
    for (id, handler_context) in selected {
        let span = consumed
            .iter()
            .find(|span| span.span_context == handler_context)
            .unwrap();
        assert_eq!(span.span_kind, SpanKind::Consumer);
        assert_ne!(
            span.span_context.span_id(),
            published.span_context.span_id()
        );
        assert!(span.attributes.iter().any(|attribute| {
            attribute.key.as_str() == "messaging.message.id"
                && attribute.value.as_str() == id.to_string()
        }));
        if id == valid.id() {
            assert!(span.parent_span_is_remote);
            assert_eq!(span.parent_span_id, published.span_context.span_id());
            assert_eq!(
                span.span_context.trace_id(),
                published.span_context.trace_id()
            );
            println!(
                "producer_trace={} producer_span={} consumer_trace={} consumer_span={} parent_span={} parent_is_remote=true",
                published.span_context.trace_id(),
                published.span_context.span_id(),
                span.span_context.trace_id(),
                span.span_context.span_id(),
                span.parent_span_id
            );
        } else {
            assert_eq!(id, invalid.id());
            assert_eq!(span.parent_span_id, SpanId::INVALID);
            assert!(!span.parent_span_is_remote);
            assert_ne!(
                span.span_context.trace_id(),
                published.span_context.trace_id()
            );
        }
    }
    provider.shutdown().unwrap();
}
