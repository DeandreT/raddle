//! A request can select only a verifier-granted tenant on opted-in services.
#![allow(clippy::unwrap_used)]

#[path = "../examples/support/telemetry.rs"]
#[allow(dead_code)]
mod telemetry;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{StreamExt, stream};
use raddle::RuntimeBuilder;
use raddle_grpc::{
    Authenticated, AuthenticationError, GrpcBuilder, GrpcCall, MissingTenant, Principal,
    RpcFailure, TenantSelection,
};
use telemetry::telemetry_client::TelemetryClient;
use telemetry::{LookupRequest, ReadRequest, Reading, Readings};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Code, Response};

const WAIT: Duration = Duration::from_secs(12);

struct Host {
    client: TelemetryClient<Channel>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
    dispatched: Arc<AtomicUsize>,
    release_output: Arc<Notify>,
}

impl Host {
    async fn start(policy: Option<TenantSelection>) -> Self {
        let dispatched = Arc::new(AtomicUsize::new(0));
        let release_output = Arc::new(Notify::new());
        let mut runtime = RuntimeBuilder::default();
        runtime
            .handle({
                let dispatched = Arc::clone(&dispatched);
                move |request: Authenticated<LookupRequest>| {
                    let dispatched = Arc::clone(&dispatched);
                    async move {
                        dispatched.fetch_add(1, Ordering::SeqCst);
                        Ok(Reading {
                            sensor: format!(
                                "{}/{}",
                                request.principal().tenant(),
                                request.principal().subject()
                            ),
                            ..Default::default()
                        })
                    }
                }
            })
            .unwrap()
            .handle({
                let release = Arc::clone(&release_output);
                move |request: Authenticated<ReadRequest>| {
                    let release = Arc::clone(&release);
                    async move {
                        let (principal, _, _) = request.into_parts();
                        let first = Reading {
                            sensor: principal.tenant().to_owned(),
                            ..Default::default()
                        };
                        let second = async move {
                            release.notified().await;
                            Ok(Reading {
                                sensor: principal.tenant().to_owned(),
                                sequence: 1,
                                ..Default::default()
                            })
                        };
                        let result: Readings =
                            Box::pin(stream::iter([Ok(first)]).chain(stream::once(second)));
                        Ok(result)
                    }
                }
            })
            .unwrap();
        let grpc = GrpcBuilder::new(runtime.build(), |bearer: String| async move {
            let principal = match bearer.as_str() {
                "multi-reader" => Principal::new("tenant-a", "alice", &["telemetry.read"])
                    .unwrap()
                    .with_tenant_grant("tenant-b", &["telemetry.read"])
                    .unwrap()
                    .with_tenant_grant("tenant-c", &[])
                    .unwrap(),
                "single-reader" => Principal::new("tenant-a", "bob", &["telemetry.read"]).unwrap(),
                "workspace-reader" => Principal::new("tenant-a", "carol", &[])
                    .unwrap()
                    .with_tenant_grant("tenant-b", &["telemetry.read"])
                    .unwrap(),
                _ => return Err(AuthenticationError::Rejected),
            };
            Ok(principal)
        })
        .build();
        let mut service = telemetry::service(&grpc.typed()).unwrap();
        if let Some(policy) = policy {
            service = service.with_tenant_selection(policy);
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(grpc)
                .add_service(service)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        });
        let client = TelemetryClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        Self {
            client,
            stop,
            task,
            dispatched,
            release_output,
        }
    }

    async fn lookup(
        &mut self,
        bearer: &str,
        headers: &[(&'static str, &str)],
    ) -> Result<Reading, RpcFailure> {
        let mut call = GrpcCall::new(bearer, WAIT).unwrap();
        let mut request = call.request(LookupRequest::default());
        for &(key, value) in headers {
            request.metadata_mut().append(key, value.parse().unwrap());
        }
        call.finish(self.client.lookup(request))
            .await
            .map(Response::into_inner)
    }

    async fn close(self) {
        self.stop.send(()).unwrap();
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
    }
}

#[test]
fn selection_configuration_rejects_transport_and_diagnostic_metadata() {
    for header in [
        "",
        "invalid field",
        "Authorization",
        "grpc-timeout",
        "x-tenant-bin",
        "TRACEPARENT",
    ] {
        assert!(
            TenantSelection::metadata(header, MissingTenant::Reject).is_err(),
            "{header}"
        );
    }
    assert!(
        Principal::new("tenant-a", "alice", &[])
            .unwrap()
            .with_tenant_grant("tenant-a", &["telemetry.read"])
            .is_err()
    );
}

#[tokio::test]
async fn selected_tenant_and_permissions_are_granted_before_ordinary_dispatch() {
    let mut required = Host::start(Some(
        TenantSelection::metadata("X-Scope-Tenant", MissingTenant::Reject).unwrap(),
    ))
    .await;
    let mut fallback = Host::start(Some(
        TenantSelection::metadata("x-workspace", MissingTenant::UseVerifiedDefault).unwrap(),
    ))
    .await;
    let mut ordinary = Host::start(None).await;

    for (bearer, headers, code) in [
        (
            "invalid",
            &[("x-scope-tenant", "tenant-b")][..],
            Code::Unauthenticated,
        ),
        (
            "multi-reader",
            &[("tenant-id", "tenant-b")],
            Code::InvalidArgument,
        ),
        (
            "multi-reader",
            &[("x-scope-tenant", "")],
            Code::InvalidArgument,
        ),
        (
            "multi-reader",
            &[("x-scope-tenant", "tenant-a,tenant-b")],
            Code::InvalidArgument,
        ),
        (
            "multi-reader",
            &[
                ("x-scope-tenant", "tenant-a"),
                ("x-scope-tenant", "tenant-b"),
            ],
            Code::InvalidArgument,
        ),
        (
            "single-reader",
            &[("x-scope-tenant", "tenant-b")],
            Code::PermissionDenied,
        ),
        (
            "workspace-reader",
            &[("x-scope-tenant", "tenant-a")],
            Code::PermissionDenied,
        ),
        (
            "multi-reader",
            &[("x-scope-tenant", "tenant-c")],
            Code::PermissionDenied,
        ),
        (
            "multi-reader",
            &[("x-scope-tenant", "tenant-other")],
            Code::PermissionDenied,
        ),
    ] {
        assert_eq!(
            required
                .lookup(bearer, headers)
                .await
                .unwrap_err()
                .status()
                .code(),
            code
        );
    }
    assert_eq!(required.dispatched.load(Ordering::SeqCst), 0);
    let scope = [("x-scope-tenant", "tenant-b"), ("tenant-id", "forged")];
    assert_eq!(
        required
            .lookup("workspace-reader", &scope)
            .await
            .unwrap()
            .sensor,
        "tenant-b/carol"
    );
    assert_eq!(
        required
            .lookup("multi-reader", &scope)
            .await
            .unwrap()
            .sensor,
        "tenant-b/alice"
    );
    assert_eq!(
        fallback
            .lookup("multi-reader", &scope)
            .await
            .unwrap()
            .sensor,
        "tenant-a/alice"
    );
    assert_eq!(
        fallback
            .lookup("multi-reader", &[("x-workspace", "tenant-b")])
            .await
            .unwrap()
            .sensor,
        "tenant-b/alice"
    );
    assert_eq!(
        ordinary
            .lookup(
                "multi-reader",
                &[("tenant-id", "tenant-b"), ("x-scope-tenant", "tenant-b")]
            )
            .await
            .unwrap()
            .sensor,
        "tenant-a/alice"
    );

    let mut call = GrpcCall::new("multi-reader", WAIT).unwrap();
    let mut request = call.request(ReadRequest {
        sensor: "stream".to_owned(),
        limit: 2,
    });
    request
        .metadata_mut()
        .insert("x-scope-tenant", "tenant-b".parse().unwrap());
    let mut output = call
        .stream(required.client.read(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(output.message().await.unwrap().unwrap().sensor, "tenant-b");
    assert_eq!(
        required
            .lookup("single-reader", &[("x-scope-tenant", "tenant-a")])
            .await
            .unwrap()
            .sensor,
        "tenant-a/bob"
    );
    required.release_output.notify_one();
    assert_eq!(output.message().await.unwrap().unwrap().sensor, "tenant-b");
    assert!(output.message().await.unwrap().is_none());
    assert_eq!(required.dispatched.load(Ordering::SeqCst), 3);
    assert_eq!(fallback.dispatched.load(Ordering::SeqCst), 2);
    assert_eq!(ordinary.dispatched.load(Ordering::SeqCst), 1);

    required.close().await;
    fallback.close().await;
    ordinary.close().await;
}
