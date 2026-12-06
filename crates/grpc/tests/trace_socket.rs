//! Native trace propagation and stream lifetimes over two real HTTP/2 endpoints.
#![allow(clippy::unwrap_used)]

#[path = "../examples/support/telemetry.rs"]
#[allow(dead_code)]
mod telemetry;

#[cfg(feature = "messaging")]
#[path = "trace_socket/process_context.rs"]
mod process_context;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use raddle::{Runtime, RuntimeBuilder};
use raddle_grpc::{
    Authenticated, AuthenticationError, GrpcBuilder, GrpcCall, MissingTenant, Principal,
    TenantSelection,
};
use telemetry::telemetry_client::TelemetryClient;
use telemetry::{LookupRequest, ReadRequest, Reading, Readings, TelemetryError};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Span, Subscriber};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{Layer, Registry};

const WAIT: Duration = Duration::from_secs(15);
const SELECT_TENANT: &str = "x-runtime-tenant";
const TRACE: &str = "00-1234567890abcdef1234567890abcdef-1234567890abcdef-01";
const OVERRIDE: &str = "00-9876543210abcdef9876543210abcdef-9876543210abcdef-00";
const CORRELATION: &str = "24ad783f-cd41-426c-901a-b84c07df5f90";

#[derive(Default)]
struct Observed {
    fields: BTreeMap<&'static str, String>,
    invocations: usize,
    streams: usize,
}

impl Visit for Observed {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.fields.insert(field.name(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.fields.insert(field.name(), value.to_owned());
    }
}

struct Capture(mpsc::UnboundedSender<Observed>);

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Capture {
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
        let span = context.span(id).unwrap();
        match span.name() {
            "grpc.server" => {
                let mut observed = Observed::default();
                attributes.record(&mut observed);
                span.extensions_mut().insert(observed);
            }
            "raddle.invoke" => {
                let parent = span.parent().unwrap();
                parent
                    .extensions_mut()
                    .get_mut::<Observed>()
                    .unwrap()
                    .invocations += 1;
            }
            "grpc.output" => {
                let parent = span.parent().unwrap();
                parent
                    .extensions_mut()
                    .get_mut::<Observed>()
                    .unwrap()
                    .streams += 1;
            }
            _ => {}
        }
    }

    fn on_record(&self, id: &Id, record: &Record<'_>, context: Context<'_, S>) {
        let span = context.span(id).unwrap();
        if let Some(observed) = span.extensions_mut().get_mut::<Observed>() {
            record.record(observed);
        }
    }

    fn on_close(&self, id: Id, context: Context<'_, S>) {
        let span = context.span(&id).unwrap();
        if let Some(observed) = span.extensions_mut().remove::<Observed>() {
            let _ = self.0.send(observed);
        }
    }
}

struct EndpointFixture {
    channel: Channel,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl EndpointFixture {
    async fn start(runtime: Runtime, tenant: &'static str, credential: &'static str) -> Self {
        let grpc = GrpcBuilder::new(runtime, move |bearer: String| async move {
            if bearer == credential {
                Ok(Principal::new("default", "verified", &[])
                    .unwrap()
                    .with_tenant_grant(tenant, &["telemetry.read"])
                    .unwrap())
            } else {
                Err(AuthenticationError::Rejected)
            }
        })
        .with_max_duration(Duration::from_secs(3))
        .unwrap()
        .build();
        let service = telemetry::service(&grpc.typed())
            .unwrap()
            .with_tenant_selection(
                TenantSelection::metadata(SELECT_TENANT, MissingTenant::Reject).unwrap(),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        });
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        Self {
            channel,
            stop,
            task,
        }
    }

    async fn close(self) {
        self.stop.send(()).unwrap();
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
    }
}

async fn closed(spans: &mut mpsc::UnboundedReceiver<Observed>, method: &str) -> Observed {
    let observed = timeout(WAIT, spans.recv()).await.unwrap().unwrap();
    assert_eq!(observed.fields["rpc.method"], method);
    observed
}

#[tokio::test(flavor = "current_thread")]
async fn real_hosts_link_native_traces_and_close_spans_on_each_stream_outcome() {
    let (send, mut spans) = mpsc::unbounded_channel();
    let _subscriber = tracing::subscriber::set_default(Registry::default().with(Capture(send)));
    let release = Arc::new(Notify::new());

    let mut backend = RuntimeBuilder::default();
    backend
        .handle(|request: Authenticated<LookupRequest>| async move {
            assert_eq!(Span::current().metadata().unwrap().name(), "raddle.invoke");
            assert_eq!(
                request.context().correlation_id().unwrap().to_string(),
                CORRELATION
            );
            Ok(Reading {
                sensor: request.principal().tenant().to_owned(),
                ..Default::default()
            })
        })
        .unwrap();
    let backend = EndpointFixture::start(backend.build(), "tenant-b", "backend-b").await;
    let mut frontend = RuntimeBuilder::default();
    frontend
        .handle({
            let peer = backend.channel.clone();
            let release = Arc::clone(&release);
            move |request: Authenticated<ReadRequest>| {
                let mut peer = TelemetryClient::new(peer.clone());
                let release = Arc::clone(&release);
                async move {
                    let (principal, context, request) = request.into_parts();
                    assert_eq!(principal.tenant(), "tenant-a");
                    let mut call = GrpcCall::new("backend-b", WAIT)
                        .unwrap()
                        .with_trace_context(&context);
                    let mut lookup = Request::new(LookupRequest {
                        sensor: request.sensor.clone(),
                    });
                    lookup
                        .metadata_mut()
                        .insert(SELECT_TENANT, "tenant-b".parse().unwrap());
                    lookup.metadata_mut().insert(
                        "correlation-id",
                        context
                            .correlation_id()
                            .unwrap()
                            .to_string()
                            .parse()
                            .unwrap(),
                    );
                    if request.sensor == "override" {
                        lookup
                            .metadata_mut()
                            .insert("traceparent", OVERRIDE.parse().unwrap());
                    }
                    let lookup = call.request(lookup);
                    let reading = call.finish(peer.lookup(lookup)).await.unwrap().into_inner();
                    let next = async move {
                        assert_eq!(Span::current().metadata().unwrap().name(), "grpc.output");
                        release.notified().await;
                        match request.sensor.as_str() {
                            "fault" => Err(TelemetryError),
                            _ => Ok(Reading {
                                sequence: 1,
                                ..Default::default()
                            }),
                        }
                    };
                    let readings: Readings =
                        Box::pin(stream::iter([Ok(reading)]).chain(stream::once(next)));
                    Ok(readings)
                }
            }
        })
        .unwrap();
    let frontend = EndpointFixture::start(frontend.build(), "tenant-a", "frontend-a").await;
    let mut client = TelemetryClient::new(frontend.channel.clone());

    for (mode, code) in [
        ("normal", Code::Ok),
        ("fault", Code::FailedPrecondition),
        ("deadline", Code::DeadlineExceeded),
        ("disconnect", Code::Cancelled),
        ("override", Code::Ok),
    ] {
        let mut call = GrpcCall::new("frontend-a", WAIT).unwrap();
        let mut request = call.request(ReadRequest {
            sensor: mode.to_owned(),
            limit: 2,
        });
        request
            .metadata_mut()
            .insert("traceparent", TRACE.parse().unwrap());
        request
            .metadata_mut()
            .insert("correlation-id", CORRELATION.parse().unwrap());
        request
            .metadata_mut()
            .insert("tenant-id", "forged-tenant".parse().unwrap());
        request
            .metadata_mut()
            .insert(SELECT_TENANT, "tenant-a".parse().unwrap());
        let mut replies = call
            .stream(client.read(request))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(replies.message().await.unwrap().unwrap().sensor, "tenant-b");

        let peer = closed(&mut spans, "/examples.v1.Telemetry/Lookup").await;
        assert_eq!(peer.fields["rpc.grpc.status_code"], "0");
        assert_eq!(peer.fields["tenant"], "tenant-b");
        assert_eq!(peer.fields["correlation_id"], CORRELATION);
        assert_eq!((peer.invocations, peer.streams), (1, 0));
        assert!(
            spans.try_recv().is_err(),
            "the streaming span closed after only one item"
        );

        match code {
            Code::Ok => {
                release.notify_one();
                assert_eq!(replies.message().await.unwrap().unwrap().sequence, 1);
                assert!(replies.message().await.unwrap().is_none());
            }
            Code::FailedPrecondition => {
                release.notify_one();
                assert_eq!(replies.message().await.unwrap_err().status().code(), code);
            }
            Code::DeadlineExceeded => {
                assert_eq!(replies.message().await.unwrap_err().status().code(), code);
            }
            Code::Cancelled => drop(replies),
            _ => unreachable!(),
        }

        let server = closed(&mut spans, "/examples.v1.Telemetry/Read").await;
        assert_eq!(
            server.fields["rpc.grpc.status_code"],
            (code as i32).to_string()
        );
        assert_eq!(server.fields["tenant"], "tenant-a");
        assert_eq!(server.fields["correlation_id"], CORRELATION);
        assert_eq!(server.fields["trace_id"], &TRACE[3..35]);
        assert_eq!(server.fields["parent_span_id"], &TRACE[36..52]);
        assert_eq!((server.invocations, server.streams), (1, 1));
        if mode == "override" {
            assert_eq!(peer.fields["trace_id"], &OVERRIDE[3..35]);
            assert_eq!(peer.fields["parent_span_id"], &OVERRIDE[36..52]);
        } else {
            assert_eq!(peer.fields["trace_id"], server.fields["trace_id"]);
            assert_eq!(peer.fields["parent_span_id"], server.fields["span_id"]);
        }
        assert_ne!(peer.fields["span_id"], server.fields["span_id"]);
    }

    let mut refused = GrpcCall::new("wrong-credential", WAIT).unwrap();
    let request = refused.request(LookupRequest::default());
    assert_eq!(
        refused
            .finish(client.lookup(request))
            .await
            .unwrap_err()
            .status()
            .code(),
        Code::Unauthenticated
    );
    let denied = closed(&mut spans, "/examples.v1.Telemetry/Lookup").await;
    assert_eq!(denied.fields["rpc.grpc.status_code"], "16");
    assert!(!denied.fields.contains_key("tenant"));
    assert_eq!((denied.invocations, denied.streams), (0, 0));

    frontend.close().await;
    backend.close().await;
    assert!(spans.try_recv().is_err());
}
