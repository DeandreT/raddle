//! Authenticated typed gRPC over a real TLS/HTTP2 loopback connection.
#![allow(clippy::unwrap_used)]

#[path = "../examples/support/telemetry.rs"]
#[allow(dead_code)]
mod telemetry;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{StreamExt, stream};
use raddle::RuntimeBuilder;
use raddle_grpc::{
    Authenticated, AuthenticationError, GrpcBuilder, GrpcCall, Principal, TypedGrpc,
};
use telemetry::{
    LookupRequest, ReadRequest, Reading, Readings, Upload, UploadSummary,
    telemetry_client::TelemetryClient,
};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::Code;
use tonic::transport::{
    Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
};

const BUDGET: Duration = Duration::from_secs(6);

struct TlsSocket {
    endpoint: Endpoint,
    root: Certificate,
    stop: oneshot::Sender<()>,
    server: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl TlsSocket {
    async fn start(grpc: &TypedGrpc) -> Self {
        let directory = PathBuf::from(std::env::var_os("RADDLE_GRPC_TEST_TLS_DIR").unwrap());
        let root = Certificate::from_pem(std::fs::read(directory.join("ca.pem")).unwrap());
        let server_identity = Identity::from_pem(
            std::fs::read(directory.join("server.pem")).unwrap(),
            std::fs::read(directory.join("server-key.pem")).unwrap(),
        );
        let service = telemetry::service(grpc).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Endpoint::from_shared(format!("https://{}", listener.local_addr().unwrap()))
            .unwrap()
            .connect_timeout(BUDGET);
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(async move {
            Server::builder()
                .tls_config(ServerTlsConfig::new().identity(server_identity))
                .unwrap()
                .add_service(service)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        });
        Self {
            endpoint,
            root,
            stop,
            server,
        }
    }

    async fn connect(&self) -> TelemetryClient<Channel> {
        let channel = self
            .endpoint
            .clone()
            .tls_config(
                ClientTlsConfig::new()
                    .ca_certificate(self.root.clone())
                    .domain_name("localhost"),
            )
            .unwrap()
            .connect()
            .await
            .unwrap();
        TelemetryClient::new(channel)
    }

    async fn close(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(BUDGET, self.server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires RADDLE_GRPC_TEST_TLS_DIR with disposable local CA and server identity"]
async fn trusted_https_streams_before_completion_and_rejects_untrusted_handshakes() {
    let release = Arc::new(Notify::new());
    let auth_calls = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle({
            let release = Arc::clone(&release);
            move |request: Authenticated<ReadRequest>| {
                let release = Arc::clone(&release);
                async move {
                    assert_eq!(request.principal().tenant(), "tls-tenant");
                    let source: Readings = Box::pin(stream::iter([Ok(Reading::default())]).chain(
                        stream::once(async move {
                            release.notified().await;
                            Ok(Reading {
                                sequence: 1,
                                ..Default::default()
                            })
                        }),
                    ));
                    Ok(source)
                }
            }
        })
        .unwrap();
    let grpc = GrpcBuilder::new(runtime.build(), {
        let auth_calls = Arc::clone(&auth_calls);
        move |token: String| {
            auth_calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if token != "tls-fixture" {
                    return Err(AuthenticationError::Rejected);
                }
                Ok(Principal::new("tls-tenant", "sensor", &["telemetry.read"]).unwrap())
            }
        }
    })
    .build();
    let socket = TlsSocket::start(&grpc.typed()).await;
    let invalid = socket
        .endpoint
        .clone()
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(socket.root.clone())
                .domain_name("different.invalid"),
        )
        .unwrap();
    assert!(invalid.connect().await.is_err());
    let untrusted = socket
        .endpoint
        .clone()
        .tls_config(ClientTlsConfig::new().domain_name("localhost"))
        .unwrap();
    assert!(untrusted.connect().await.is_err());
    assert_eq!(auth_calls.load(Ordering::SeqCst), 0);

    let mut client = socket.connect().await;
    let mut call = GrpcCall::new("tls-fixture", BUDGET).unwrap();
    let request = call.request(ReadRequest::default());
    let mut replies = call
        .stream(client.read(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replies.message().await.unwrap().unwrap().sequence, 0);
    release.notify_one();
    assert_eq!(replies.message().await.unwrap().unwrap().sequence, 1);
    assert!(replies.message().await.unwrap().is_none());
    assert_eq!(auth_calls.load(Ordering::SeqCst), 1);
    drop(client);
    socket.close().await;
}

struct NotifyOnDrop(Arc<Notify>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[tokio::test]
#[ignore = "requires RADDLE_GRPC_TEST_TLS_DIR with disposable local CA and server identity"]
async fn dropping_a_tls_upload_cancels_the_handler_and_releases_admission() {
    let (entered, mut context) = mpsc::channel(1);
    let dropped = Arc::new(Notify::new());
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle({
            let dropped = Arc::clone(&dropped);
            move |request: Authenticated<Upload>| {
                let entered = entered.clone();
                let dropped = Arc::clone(&dropped);
                async move {
                    let _guard = NotifyOnDrop(dropped);
                    let (principal, context, mut input) = request.into_parts();
                    assert_eq!(principal.tenant(), "tls-tenant");
                    let first = input.next().await.unwrap().unwrap();
                    assert_eq!(first.sequence, 5);
                    entered.send(context).await.unwrap();
                    let mut received = 1;
                    while let Some(item) = input.next().await {
                        item.unwrap();
                        received += 1;
                    }
                    Ok(UploadSummary { received })
                }
            }
        })
        .unwrap()
        .handle(|request: Authenticated<LookupRequest>| async move {
            Ok(Reading {
                sensor: request.principal().tenant().into(),
                ..Default::default()
            })
        })
        .unwrap();
    let grpc = GrpcBuilder::new(runtime.build(), |token: String| async move {
        if token != "tls-fixture" {
            return Err(AuthenticationError::Rejected);
        }
        Ok(Principal::new(
            "tls-tenant",
            "sensor",
            &["telemetry.write", "telemetry.read"],
        )
        .unwrap())
    })
    .with_capacity(1)
    .unwrap()
    .build();
    let socket = TlsSocket::start(&grpc.typed()).await;
    let mut client = socket.connect().await;
    let (send, input) = mpsc::channel(1);
    let mut call = GrpcCall::new("tls-fixture", BUDGET).unwrap();
    let request = call.request(ReceiverStream::new(input));
    let mut uploader = client.clone();
    let upload = tokio::spawn(async move { call.finish(uploader.upload(request)).await });
    send.send(Reading {
        sequence: 5,
        ..Default::default()
    })
    .await
    .unwrap();
    let context = tokio::time::timeout(BUDGET, context.recv())
        .await
        .unwrap()
        .unwrap();
    let lookup = || {
        let mut call = GrpcCall::new("tls-fixture", BUDGET).unwrap();
        let request = call.request(LookupRequest::default());
        (call, request)
    };
    let (call, request) = lookup();
    let denied = call.finish(client.lookup(request)).await.unwrap_err();
    assert_eq!(denied.status().code(), Code::ResourceExhausted);
    assert!(!upload.is_finished());

    upload.abort();
    assert!(upload.await.unwrap_err().is_cancelled());
    tokio::time::timeout(BUDGET, context.cancelled())
        .await
        .unwrap();
    tokio::time::timeout(BUDGET, dropped.notified())
        .await
        .unwrap();
    tokio::time::timeout(BUDGET, send.closed()).await.unwrap();
    assert!(tokio::time::Instant::now() < context.deadline());
    let (call, request) = lookup();
    let reply = call.finish(client.lookup(request)).await.unwrap();
    assert_eq!(reply.into_inner().sensor, "tls-tenant");
    drop(client);
    socket.close().await;
}
