//! Per-method unary middleware on ordinary generated gRPC services.
#![allow(clippy::unwrap_used)]

#[path = "../examples/support/telemetry.rs"]
#[allow(dead_code)]
mod telemetry;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream;
use raddle::RuntimeBuilder;
use raddle_grpc::{
    Authenticated, AuthenticationError, GrpcBuilder, GrpcCall, GrpcStream, MissingTenant,
    Principal, Rejection, RpcContext, RpcFailure, TenantSelection, TypedGrpc, UnaryMethod,
    UnaryMiddleware,
};
use telemetry::telemetry_client::TelemetryClient;
use telemetry::telemetry_server::{Telemetry, TelemetryServer};
use telemetry::{LookupRequest, ReadRequest, Reading, Readings, TelemetryError, UploadSummary};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request, Response, Status, Streaming};

const WAIT: Duration = Duration::from_secs(12);
type Events = Arc<Mutex<Vec<&'static str>>>;

struct Hooks(Events);

#[tonic::async_trait]
impl UnaryMiddleware<LookupRequest> for Hooks {
    async fn before(&self, request: &Authenticated<LookupRequest>) -> Result<(), Rejection> {
        assert_eq!(request.principal().tenant(), "tenant-b");
        self.0.lock().unwrap().push("before");
        if request.message().sensor == "denied-by-hook" {
            return Err(Rejection::new(Code::PermissionDenied, "lookup refused"));
        }
        if request.message().sensor == "wait-for-deadline" {
            std::future::pending::<()>().await;
        }
        Ok(())
    }

    async fn after(&self, reply: &Reading, principal: &Principal, _: &RpcContext) {
        assert_eq!(principal.tenant(), "tenant-b");
        assert_eq!(reply.sensor, "tenant-b");
        self.0.lock().unwrap().push("after");
    }

    fn finally(&self, principal: &Principal, _: &RpcContext) {
        assert_eq!(principal.tenant(), "tenant-b");
        self.0.lock().unwrap().push("finally");
    }
}

#[derive(Clone)]
struct Service {
    typed: TypedGrpc,
    lookup: Option<UnaryMethod<LookupRequest>>,
}

#[tonic::async_trait]
impl Telemetry for Service {
    type ReadStream = GrpcStream<Reading>;
    type ExchangeStream = GrpcStream<Reading>;

    async fn lookup(&self, request: Request<LookupRequest>) -> Result<Response<Reading>, Status> {
        match &self.lookup {
            Some(method) => method.invoke(request).await,
            None => self.typed.unary(request).await,
        }
    }

    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        self.typed.server_streaming(request).await
    }

    async fn upload(
        &self,
        _: Request<Streaming<Reading>>,
    ) -> Result<Response<UploadSummary>, Status> {
        Err(Status::unimplemented("fixture does not mount Upload"))
    }

    async fn exchange(
        &self,
        _: Request<Streaming<ReadRequest>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        Err(Status::unimplemented("fixture does not mount Exchange"))
    }
}

struct Host {
    client: TelemetryClient<Channel>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Host {
    async fn start(events: &Events, configure: bool) -> Self {
        let mut runtime = RuntimeBuilder::default();
        runtime
            .handle({
                let events = Arc::clone(events);
                move |request: Authenticated<LookupRequest>| {
                    let events = Arc::clone(&events);
                    async move {
                        events.lock().unwrap().push("handler");
                        if request.message().sensor == "handler-failure" {
                            return Err(TelemetryError);
                        }
                        Ok(Reading {
                            sensor: request.principal().tenant().to_owned(),
                            ..Default::default()
                        })
                    }
                }
            })
            .unwrap()
            .handle({
                let events = Arc::clone(events);
                move |request: Authenticated<ReadRequest>| {
                    let events = Arc::clone(&events);
                    async move {
                        events.lock().unwrap().push("read");
                        let reading = Reading {
                            sensor: request.message().sensor.clone(),
                            ..Default::default()
                        };
                        let result: Readings = Box::pin(stream::iter([Ok(reading)]));
                        Ok(result)
                    }
                }
            })
            .unwrap();
        let grpc = GrpcBuilder::new(runtime.build(), |credential: String| async move {
            match credential.as_str() {
                "fixture" => Ok(Principal::new("tenant-a", "reader", &["test.read"])
                    .unwrap()
                    .with_tenant_grant("tenant-b", &["test.lookup", "test.read"])
                    .unwrap()),
                "read-only" => Ok(Principal::new("tenant-a", "reader", &["test.read"])
                    .unwrap()
                    .with_tenant_grant("tenant-b", &["test.read"])
                    .unwrap()),
                _ => Err(AuthenticationError::Rejected),
            }
        })
        .with_max_duration(Duration::from_secs(3))
        .unwrap()
        .build();
        let typed = grpc.typed();
        let lookup = configure.then(|| {
            let events = Arc::clone(events);
            typed
                .unary_method(Hooks(events.clone()))
                .with_validation(move |input, principal, _| {
                    assert_eq!(principal.tenant(), "tenant-b");
                    events.lock().unwrap().push("validate");
                    if input.sensor == "invalid" {
                        return Err(Rejection::new(Code::InvalidArgument, "invalid sensor"));
                    }
                    Ok(())
                })
        });
        let service = typed
            .service(
                TelemetryServer::new(Service {
                    typed: typed.clone(),
                    lookup,
                }),
                &[("Lookup", "test.lookup"), ("Read", "test.read")],
            )
            .unwrap()
            .with_tenant_selection(
                TenantSelection::metadata("tenant-id", MissingTenant::UseVerifiedDefault).unwrap(),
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
        let client = TelemetryClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        Self { client, stop, task }
    }

    async fn lookup(
        &mut self,
        credential: &str,
        sensor: &str,
        tenant: &str,
    ) -> Result<Reading, RpcFailure> {
        let mut call = GrpcCall::new(credential, WAIT).unwrap();
        let mut request = call.request(LookupRequest {
            sensor: sensor.to_owned(),
        });
        request
            .metadata_mut()
            .insert("tenant-id", tenant.parse().unwrap());
        call.finish(self.client.lookup(request))
            .await
            .map(Response::into_inner)
    }

    async fn close(self) {
        self.stop.send(()).unwrap();
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
    }
}

#[tokio::test]
async fn unary_phases_are_ordered_and_do_not_leak_to_other_registrations() {
    let events = Events::default();
    let mut host = Host::start(&events, true).await;
    let mut ordinary = Host::start(&events, false).await;
    let events = || std::mem::take(&mut *events.lock().unwrap());

    for (credential, tenant, code) in [
        ("wrong", "tenant-b", Code::Unauthenticated),
        ("fixture", "ungranted", Code::PermissionDenied),
        ("read-only", "tenant-b", Code::PermissionDenied),
    ] {
        let failure = host.lookup(credential, "ok", tenant).await.unwrap_err();
        assert_eq!(failure.status().code(), code);
        assert!(events().is_empty());
    }
    assert_eq!(
        host.lookup("fixture", "ok", "tenant-b")
            .await
            .unwrap()
            .sensor,
        "tenant-b"
    );
    assert_eq!(
        events(),
        ["validate", "before", "handler", "after", "finally"]
    );

    for (sensor, code, phases) in [
        ("invalid", Code::InvalidArgument, &["validate"][..]),
        (
            "denied-by-hook",
            Code::PermissionDenied,
            &["validate", "before", "finally"],
        ),
        (
            "handler-failure",
            Code::FailedPrecondition,
            &["validate", "before", "handler", "finally"],
        ),
        (
            "wait-for-deadline",
            Code::DeadlineExceeded,
            &["validate", "before", "finally"],
        ),
    ] {
        let failure = host
            .lookup("fixture", sensor, "tenant-b")
            .await
            .unwrap_err();
        assert_eq!(failure.status().code(), code);
        assert_eq!(events(), phases);
    }

    let mut call = GrpcCall::new("fixture", WAIT).unwrap();
    let request = call.request(ReadRequest {
        sensor: "other-method".into(),
        limit: 1,
    });
    let mut replies = call
        .stream(host.client.read(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        replies.message().await.unwrap().unwrap().sensor,
        "other-method"
    );
    assert!(replies.message().await.unwrap().is_none());
    assert_eq!(events(), ["read"]);

    assert_eq!(
        ordinary
            .lookup("fixture", "invalid", "tenant-b")
            .await
            .unwrap()
            .sensor,
        "tenant-b"
    );
    assert_eq!(events(), ["handler"]);
    assert_eq!(
        host.lookup("fixture", "ok", "tenant-b")
            .await
            .unwrap()
            .sensor,
        "tenant-b"
    );
    assert_eq!(
        events(),
        ["validate", "before", "handler", "after", "finally"]
    );
    host.close().await;
    ordinary.close().await;
}
