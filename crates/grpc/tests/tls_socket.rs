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
use raddle_grpc::{Authenticated, AuthenticationError, GrpcBuilder, GrpcCall, Principal};
use telemetry::{ReadRequest, Reading, Readings, telemetry_client::TelemetryClient};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig};

const BUDGET: Duration = Duration::from_secs(6);

#[tokio::test]
#[ignore = "requires RADDLE_GRPC_TEST_TLS_DIR with disposable local CA and server identity"]
async fn trusted_https_streams_before_completion_and_rejects_untrusted_handshakes() {
    let directory = PathBuf::from(std::env::var_os("RADDLE_GRPC_TEST_TLS_DIR").unwrap());
    let root = Certificate::from_pem(std::fs::read(directory.join("ca.pem")).unwrap());
    let server_identity = Identity::from_pem(
        std::fs::read(directory.join("server.pem")).unwrap(),
        std::fs::read(directory.join("server-key.pem")).unwrap(),
    );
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
    let service = telemetry::service(&grpc.typed()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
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
    let endpoint = Endpoint::from_shared(format!("https://{address}"))
        .unwrap()
        .connect_timeout(BUDGET);
    let invalid = endpoint
        .clone()
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(root.clone())
                .domain_name("different.invalid"),
        )
        .unwrap();
    assert!(invalid.connect().await.is_err());
    let untrusted = endpoint
        .clone()
        .tls_config(ClientTlsConfig::new().domain_name("localhost"))
        .unwrap();
    assert!(untrusted.connect().await.is_err());
    assert_eq!(auth_calls.load(Ordering::SeqCst), 0);

    let channel = endpoint
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(root)
                .domain_name("localhost"),
        )
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = TelemetryClient::new(channel);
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
    stop.send(()).unwrap();
    tokio::time::timeout(BUDGET, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
