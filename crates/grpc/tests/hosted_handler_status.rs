//! Compare hosted unary transport outcomes and per-call spans with opt-in handler metrics.
#![allow(clippy::unwrap_used)]

#[cfg(feature = "execution-metrics")]
#[path = "support/handler_metrics.rs"]
mod handler_metrics;

#[path = "../examples/support/telemetry.rs"]
#[allow(dead_code)] // Only the shared unary handler types are used here.
mod telemetry;

use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle_grpc::{
    Authenticated, AuthenticationError, GrpcBuilder, GrpcCall, Principal, RpcFailureKind,
};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use telemetry::{LookupRequest, Reading, TelemetryError, telemetry_client::TelemetryClient};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Code, transport::Server};
use tracing::Subscriber;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{Layer, Registry};

const WAIT: Duration = Duration::from_secs(15);
const BEARER: &str = "local-status-fixture";

#[derive(Default)]
struct Fields {
    handler_status: Option<String>,
    rpc_status: Option<i64>,
}

impl Visit for Fields {
    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "otel.status_code" {
            self.handler_status = Some(value.to_owned());
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == "rpc.grpc.status_code" {
            self.rpc_status = Some(value);
        }
    }
}

struct ClosedSpan {
    name: &'static str,
    id: Id,
    parent: Option<Id>,
    fields: Fields,
}

struct Observe(mpsc::UnboundedSender<ClosedSpan>);

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Observe {
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
        let span = context.span(id).unwrap();
        if matches!(
            (span.metadata().target(), span.name()),
            ("raddle::runtime", "raddle.invoke") | ("raddle_grpc::telemetry", "grpc.server")
        ) {
            let mut fields = Fields::default();
            attributes.record(&mut fields);
            span.extensions_mut().insert(fields);
        }
    }

    fn on_record(&self, id: &Id, record: &Record<'_>, context: Context<'_, S>) {
        let span = context.span(id).unwrap();
        if let Some(fields) = span.extensions_mut().get_mut::<Fields>() {
            record.record(fields);
        }
    }

    fn on_close(&self, id: Id, context: Context<'_, S>) {
        let span = context.span(&id).unwrap();
        if let Some(fields) = span.extensions_mut().remove::<Fields>() {
            let _ = self.0.send(ClosedSpan {
                name: span.name(),
                id,
                parent: span.parent().map(|parent| parent.id()),
                fields,
            });
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn hosted_generated_unary_reports_the_handlers_own_outcome() {
    let (send, mut spans) = mpsc::unbounded_channel();
    let _subscriber = tracing::subscriber::set_default(Registry::default().with(Observe(send)));
    #[cfg(feature = "execution-metrics")]
    let (metrics, mut runtime) = handler_metrics::Probe::configure(RuntimeBuilder::default());
    #[cfg(not(feature = "execution-metrics"))]
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|request: Authenticated<LookupRequest>| async move {
            if request.message().sensor == "reject" {
                return Err(TelemetryError);
            }
            Ok(Reading {
                sensor: request.message().sensor.clone(),
                ..Default::default()
            })
        })
        .unwrap();
    let grpc = GrpcBuilder::new(runtime.build(), |_: String| async move {
        Principal::new("loopback", "caller", &["telemetry.read"])
            .map_err(|_| AuthenticationError::Unavailable)
    })
    .build();
    let service = telemetry::service(&grpc.typed()).unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    let (ready, mut endpoint) = mpsc::channel(1);
    host.service(
        "telemetry-grpc",
        RestartPolicy::NEVER,
        move |mut context| {
            let ready = ready.clone();
            let service = service.clone();
            async move {
                let listener = TcpListener::bind("127.0.0.1:0")
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                let address = listener
                    .local_addr()
                    .map_err(|_| ServiceFailure::Permanent)?;
                let routes = Server::builder().add_service(service);
                context.set_ready(true);
                ready.try_send(address).unwrap();
                routes
                    .serve_with_incoming_shutdown(
                        TcpListenerStream::new(listener),
                        context.cancelled(),
                    )
                    .await
                    .map_err(|_| ServiceFailure::Permanent)
            }
        },
    )
    .unwrap();
    let handle = host.handle();
    let run = tokio::spawn(host.run());
    timeout(WAIT, async {
        let address = endpoint.recv().await.unwrap();
        assert!(handle.snapshot().ready);
        let mut client = TelemetryClient::connect(format!("http://{address}"))
            .await
            .unwrap();

        for (sensor, handler_status, grpc_status) in [
            ("available", "OK", Code::Ok),
            ("reject", "ERROR", Code::FailedPrecondition),
        ] {
            let mut call = GrpcCall::new(BEARER, WAIT).unwrap();
            let request = call.request(LookupRequest {
                sensor: sensor.to_owned(),
            });
            let response = call.finish(client.lookup(request)).await;
            if grpc_status == Code::Ok {
                assert_eq!(response.unwrap().into_inner().sensor, sensor);
            } else {
                let failure = response.unwrap_err();
                assert_eq!(failure.kind(), RpcFailureKind::FailedPrecondition);
                assert_eq!(failure.status().code(), grpc_status);
            }

            let handler = spans.recv().await.unwrap();
            let rpc = spans.recv().await.unwrap();
            assert_eq!(handler.name, "raddle.invoke");
            assert_eq!(rpc.name, "grpc.server");
            assert_eq!(handler.parent, Some(rpc.id));
            assert_eq!(
                handler.fields.handler_status.as_deref(),
                Some(handler_status)
            );
            assert_eq!(rpc.fields.rpc_status, Some(i64::from(grpc_status as i32)));
            assert!(handler.fields.rpc_status.is_none());
            assert!(rpc.fields.handler_status.is_none());

            #[cfg(feature = "execution-metrics")]
            if grpc_status == Code::Ok {
                metrics.assert_cumulative(1, 0);
            } else {
                metrics.assert_cumulative(2, 1);
            }
        }
        assert!(spans.try_recv().is_err());
        drop(client);
        handle.shutdown();
        run.await.unwrap().unwrap();
    })
    .await
    .unwrap();
    #[cfg(feature = "execution-metrics")]
    metrics.shutdown();
}
