//! Per-endpoint outcomes through a socket publisher and registered receiver handler.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::TransportError;
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, BusError, EndpointObservation, LocalQueue, MessageBus, MessageContext,
    ObservedOperation, QueueError, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Publisher, Receiver};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

#[cfg(feature = "endpoint-metrics")]
fn metric_fixture() -> (
    opentelemetry_sdk::metrics::SdkMeterProvider,
    opentelemetry_sdk::metrics::InMemoryMetricExporter,
    raddle_messaging::EndpointMetrics,
) {
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};

    let exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(exporter.clone())
        .with_interval(Duration::from_secs(3600))
        .build();
    let provider = SdkMeterProvider::builder().with_reader(reader).build();
    let metrics = raddle_messaging::EndpointMetrics::new(&provider.meter("wiretap-fixture"));
    (provider, exporter, metrics)
}

#[cfg(feature = "endpoint-metrics")]
fn assert_endpoint_metrics(
    provider: &opentelemetry_sdk::metrics::SdkMeterProvider,
    exporter: &opentelemetry_sdk::metrics::InMemoryMetricExporter,
) {
    use opentelemetry::KeyValue;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};

    provider.force_flush().unwrap();
    let snapshots = exporter.get_finished_metrics().unwrap();
    assert_eq!(snapshots.len(), 1);
    let scope = snapshots[0].scope_metrics().next().unwrap();
    let metric = scope.metrics().next().unwrap();
    assert_eq!(metric.name(), "raddle.messaging.endpoint.outcomes");
    assert_eq!(metric.unit(), "{operation}");
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("endpoint outcomes must be a counter");
    };
    let points: Vec<_> = sum.data_points().collect();
    assert_eq!(points.len(), 4);
    // The untapped sender's last successful publication still runs the tapped
    // local handler through the receiver's configured route.
    for (destination, operation, status, count) in [
        ("remote", "publish", "success", 1),
        ("remote", "publish", "failure", 1),
        ("local", "handle", "success", 2),
        ("local", "handle", "failure", 1),
    ] {
        let expected = [
            KeyValue::new("destination", destination),
            KeyValue::new("message.type", Notice::NAME),
            KeyValue::new("message.version", 1_i64),
            KeyValue::new("operation", operation),
            KeyValue::new("outcome", status),
        ];
        let point = points
            .iter()
            .find(|point| {
                let attributes: Vec<_> = point.attributes().collect();
                attributes.len() == expected.len()
                    && expected.iter().all(|item| attributes.contains(&item))
            })
            .unwrap();
        assert_eq!(point.value(), count, "{destination} {operation} {status}");
    }
    provider.shutdown().unwrap();
}

#[derive(Deserialize, Serialize)]
struct Notice(String);

impl WireMessage for Notice {
    const NAME: &'static str = "test.notice";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct InvalidNotice(u32);

impl WireMessage for InvalidNotice {
    const NAME: &'static str = Notice::NAME;
    const VERSION: u32 = Notice::VERSION;
}

struct Inbox(MessageBus);

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("fixture-tenant-secret", "fixture-source-secret", None).unwrap()
}

impl Consumer for Inbox {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        match self
            .0
            .dispatch(MessageContext::new(origin(), envelope, Utc::now()), true)
            .await
        {
            Ok(()) => Delivery::Accepted,
            Err(BusError::Queue(QueueError::Handler)) => Delivery::Rejected,
            Err(_) => Delivery::Retry,
        }
    }
}

#[tokio::test]
async fn socket_outcomes_report_to_their_own_taps_and_never_include_payloads() {
    #[cfg(feature = "endpoint-metrics")]
    let (provider, exporter, metrics) = metric_fixture();
    #[cfg(feature = "endpoint-metrics")]
    let receiver_metrics = metrics.clone();
    let receiver_log = Arc::new(Mutex::new(Vec::<EndpointObservation>::new()));
    let sender_log = Arc::new(Mutex::new(Vec::<EndpointObservation>::new()));
    let (local, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut inbox = BusBuilder::new(RuntimeBuilder::default().build());
    inbox.local("local", local.clone()).unwrap();
    inbox.local("untapped", local).unwrap();
    inbox.route::<Notice>("local").unwrap();
    inbox
        .handle("local", |notice: Notice, _| async move {
            if notice.0 == "fixture-body-failure" {
                Err(QueueError::Handler)
            } else {
                Ok(())
            }
        })
        .unwrap();
    inbox
        .handle("untapped", |_: Notice, _| async { Ok(()) })
        .unwrap();
    let log = receiver_log.clone();
    assert!(inbox.wire_tap("unknown", |_| {}).is_err());
    inbox
        .wire_tap("local", move |outcome| {
            #[cfg(feature = "endpoint-metrics")]
            receiver_metrics.record(&outcome);
            let succeeded = outcome.succeeded;
            log.lock().unwrap().push(outcome);
            assert!(!succeeded, "fixture intentional tap panic");
        })
        .unwrap();
    assert!(inbox.wire_tap("local", |_| {}).is_err());
    let inbox = inbox.build();
    inbox
        .send_to("untapped", &Notice("fixture-untapped".into()), origin())
        .await
        .unwrap();
    assert!(matches!(
        inbox.send_to("local", &InvalidNotice(1), origin()).await,
        Err(BusError::Queue(QueueError::Handler))
    ));
    assert!(receiver_log.lock().unwrap().is_empty());

    let listener = Receiver::bind("127.0.0.1:0".parse().unwrap(), Limits::default())
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let publisher = |alias: &str| {
        let endpoint = Endpoint::try_new(address.ip().to_string(), address.port()).unwrap();
        Publisher::try_new(
            BTreeMap::from([(alias.into(), endpoint)]),
            Limits::default(),
        )
        .unwrap()
    };
    let stop = CancellationToken::new();
    let task = tokio::spawn(listener.run(Arc::new(Inbox(inbox)), stop.clone()));
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.remote("remote", publisher("remote")).unwrap();
    sender.remote("untapped", publisher("untapped")).unwrap();
    sender.route::<Notice>("remote").unwrap();
    let log = sender_log.clone();
    sender
        .wire_tap("remote", move |event| {
            #[cfg(feature = "endpoint-metrics")]
            metrics.record(&event);
            let succeeded = event.succeeded;
            log.lock().unwrap().push(event);
            assert!(succeeded, "fixture intentional publisher tap panic");
        })
        .unwrap();
    let sender = sender.build();
    for (body, success) in [
        ("fixture-body-success", true),
        ("fixture-body-failure", false),
    ] {
        let known_id = if success {
            let envelope = Envelope::encode(&Notice(body.into()))
                .unwrap()
                .with_header("x-fixture-secret".into(), "fixture-header-value".into())
                .unwrap();
            let id = envelope.id();
            sender
                .dispatch(MessageContext::new(origin(), envelope, Utc::now()), true)
                .await
                .unwrap();
            Some(id)
        } else {
            assert!(matches!(
                sender
                    .send_to("remote", &Notice(body.into()), origin())
                    .await,
                Err(BusError::Transport(TransportError::Rejected))
            ));
            None
        };
        let id = sender_log.lock().unwrap().last().unwrap().message_id;
        if let Some(known_id) = known_id {
            assert_eq!(id, known_id);
        }
        for (log, alias, operation) in [
            (&sender_log, "remote", ObservedOperation::Publish),
            (&receiver_log, "local", ObservedOperation::Handle),
        ] {
            let log = log.lock().unwrap();
            let event = log.last().unwrap();
            assert_eq!(
                (event.endpoint.as_str(), event.operation),
                (alias, operation)
            );
            assert_eq!(
                (event.message_id, event.version, event.succeeded),
                (id, 1, success)
            );
            assert_eq!(event.contract, Notice::NAME);
            let debug = format!("{event:?}");
            for secret in [
                body,
                "fixture-header-value",
                "fixture-tenant-secret",
                "fixture-source-secret",
            ] {
                assert!(!debug.contains(secret));
            }
        }
    }
    assert_eq!(sender_log.lock().unwrap().len(), 2);
    assert_eq!(receiver_log.lock().unwrap().len(), 2);
    sender
        .send_to("untapped", &Notice("fixture-untapped".into()), origin())
        .await
        .unwrap();
    assert_eq!(sender_log.lock().unwrap().len(), 2);
    assert_eq!(receiver_log.lock().unwrap().len(), 3);
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    #[cfg(feature = "endpoint-metrics")]
    assert_endpoint_metrics(&provider, &exporter);
}
