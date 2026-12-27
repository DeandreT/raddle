//! Local runtime diagnostics checked against two independently mounted HTTP/2 servers.
#![allow(clippy::unwrap_used)]

#[path = "../examples/support/telemetry.rs"]
#[allow(dead_code)]
mod telemetry;

use std::convert::Infallible;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use raddle::RuntimeBuilder;
use raddle::wire::WireMessage;
use raddle_grpc::peer::protocol::{PingRequest, peer_client::PeerClient};
use raddle_grpc::peer::{Delivery, PeerBuilder};
use raddle_grpc::{
    Authenticated, AuthenticationError, ClientError, ConfigurationError, GrpcBuilder, GrpcCall,
    GrpcClient, Principal, RpcShape,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use telemetry::telemetry_client::TelemetryClient;
use telemetry::{
    LookupRequest, ReadRequest, Reading, Readings, TelemetryError, Upload, UploadSummary,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::{Channel, Endpoint, Server};

const WAIT: Duration = Duration::from_secs(10);
const DESCRIPTORS: &[u8] = tonic::include_file_descriptor_set!("raddle_grpc_descriptor");

#[derive(Deserialize, Serialize)]
struct Legacy<const VERSION: u32>(u32);

impl<const V: u32> WireMessage for Legacy<V> {
    const NAME: &'static str = "example.legacy";
    const VERSION: u32 = V;
}

impl<const V: u32> raddle::Request for Legacy<V> {
    type Reply = u32;
    type Error = Infallible;
}

fn builder() -> GrpcBuilder {
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|request: Authenticated<LookupRequest>| async move {
            Ok(Reading {
                sensor: request.principal().tenant().to_owned(),
                ..Default::default()
            })
        })
        .unwrap()
        .handle(|request: Authenticated<ReadRequest>| async move {
            let (_, _, request) = request.into_parts();
            let reading = Reading {
                sensor: request.sensor,
                ..Default::default()
            };
            let replies: Readings = Box::pin(stream::iter([Ok(reading)]));
            Ok(replies)
        })
        .unwrap()
        .handle(|request: Authenticated<Upload>| async move {
            let (_, _, mut input) = request.into_parts();
            let mut received = 0;
            while let Some(item) = input.next().await {
                item.map_err(|_| TelemetryError)?;
                received += 1;
            }
            Ok(UploadSummary { received })
        })
        .unwrap()
        .handle(|request: Authenticated<Legacy<1>>| async move { Ok(request.message().0 + 1) })
        .unwrap()
        .handle(|request: Authenticated<Legacy<2>>| async move { Ok(request.message().0 + 2) })
        .unwrap();

    GrpcBuilder::new(runtime.build(), |credential: String| async move {
        match credential.as_str() {
            "fixture-a" => Principal::new("a", "fixture", &["lookup.a", "read.a", "legacy.a"]),
            "fixture-b" => Principal::new(
                "b",
                "fixture",
                &["lookup.b", "upload.b", "exchange.b", "legacy.b", "peer.b"],
            ),
            _ => return Err(AuthenticationError::Rejected),
        }
        .map_err(|_| AuthenticationError::Unavailable)
    })
}

struct Host {
    channel: Channel,
    typed: Value,
    legacy: Value,
    peer: Vec<String>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Host {
    async fn start<const VERSION: u32>(
        methods: &[(&str, &str)],
        legacy_permission: &str,
        mount_peer: bool,
    ) -> Self {
        let mut builder = builder();
        builder
            .request::<Legacy<VERSION>>(legacy_permission)
            .unwrap();
        let grpc = builder.build();
        let typed = telemetry::service_with_methods(&grpc.typed(), methods).unwrap();
        let peer = mount_peer.then(|| {
            PeerBuilder::new(grpc.typed(), |_: Authenticated<_>| async {
                Delivery::Accepted
            })
            .build("peer.b", "peer.b", "peer.b")
            .unwrap()
        });
        let typed_diagnostic = json!(typed.endpoint_descriptors().collect::<Vec<_>>());
        let legacy = json!(grpc.registered_contracts().collect::<Vec<_>>());
        assert_eq!(
            grpc.endpoint_descriptor().path,
            "/raddle.v1.Dispatch/Invoke"
        );
        assert_eq!(grpc.endpoint_descriptor().permission, None);
        assert_eq!(grpc.endpoint_descriptor().shape, RpcShape::Unary);
        let peer_diagnostic = peer
            .iter()
            .flat_map(|service| service.endpoint_descriptors())
            .map(|descriptor| {
                assert_eq!(descriptor.shape, RpcShape::Unary);
                assert_eq!(descriptor.permission, Some("peer.b"));
                descriptor.path.to_owned()
            })
            .collect();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(grpc)
                .add_service(typed)
                .add_optional_service(peer)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        });
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(WAIT)
            .connect()
            .await
            .unwrap();
        Self {
            channel,
            typed: typed_diagnostic,
            legacy,
            peer: peer_diagnostic,
            stop,
            task,
        }
    }

    async fn close(self) {
        self.stop.send(()).unwrap();
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
    }
}

fn descriptor(method: &str, input: &str, output: &str, shape: &str, permission: &str) -> Value {
    json!({
        "service": "examples.v1.Telemetry",
        "method": method,
        "path": format!("/examples.v1.Telemetry/{method}"),
        "request_type": format!("examples.v1.{input}"),
        "response_type": format!("examples.v1.{output}"),
        "shape": shape,
        "permission": permission,
    })
}

#[tokio::test]
async fn descriptors_match_the_routes_and_wire_contracts_on_each_listener() {
    let a = Host::start::<1>(
        &[("Read", "read.a"), ("Lookup", "lookup.a")],
        "legacy.a",
        false,
    )
    .await;
    let b = Host::start::<2>(
        &[
            ("Upload", "upload.b"),
            ("Lookup", "lookup.b"),
            ("Exchange", "exchange.b"),
        ],
        "legacy.b",
        true,
    )
    .await;

    assert_eq!(
        a.typed,
        json!([
            descriptor("Lookup", "LookupRequest", "Reading", "unary", "lookup.a"),
            descriptor(
                "Read",
                "ReadRequest",
                "Reading",
                "server_streaming",
                "read.a"
            ),
        ])
    );
    assert_eq!(
        b.typed,
        json!([
            descriptor(
                "Exchange",
                "ReadRequest",
                "Reading",
                "bidirectional",
                "exchange.b"
            ),
            descriptor("Lookup", "LookupRequest", "Reading", "unary", "lookup.b"),
            descriptor(
                "Upload",
                "Reading",
                "UploadSummary",
                "client_streaming",
                "upload.b"
            ),
        ])
    );
    assert_eq!(
        a.legacy,
        json!([{"name":"example.legacy","version":1,"permission":"legacy.a"}])
    );
    assert_eq!(
        b.legacy,
        json!([{"name":"example.legacy","version":2,"permission":"legacy.b"}])
    );
    assert!(a.peer.is_empty());
    assert_eq!(
        b.peer,
        ["Call", "Ping", "Send", "SendBatch"]
            .map(|method| format!("/raddle.peer.v1.Peer/{method}"))
    );

    for (host, credential, own_tenant) in [(&a, "fixture-a", "a"), (&b, "fixture-b", "b")] {
        let mut client = TelemetryClient::new(host.channel.clone());
        let mut call = GrpcCall::new(credential, WAIT).unwrap();
        let request = call.request(LookupRequest::default());
        assert_eq!(
            call.finish(client.lookup(request))
                .await
                .unwrap()
                .into_inner()
                .sensor,
            own_tenant
        );
    }

    let mut a_client = TelemetryClient::new(a.channel.clone());
    let mut a_call = GrpcCall::new("fixture-a", WAIT).unwrap();
    let request = a_call.request(ReadRequest {
        sensor: "a-stream".into(),
        limit: 1,
    });
    let mut output = a_call
        .stream(a_client.read(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(output.message().await.unwrap().unwrap().sensor, "a-stream");
    assert!(output.message().await.unwrap().is_none());

    let mut a_call = GrpcCall::new("fixture-a", WAIT).unwrap();
    let request = a_call.request(stream::iter([Reading::default()]));
    assert_eq!(
        a_call
            .finish(a_client.upload(request))
            .await
            .unwrap_err()
            .status()
            .code(),
        Code::Unimplemented
    );

    let mut b_client = TelemetryClient::new(b.channel.clone());
    let mut b_call = GrpcCall::new("fixture-b", WAIT).unwrap();
    let request = b_call.request(stream::iter([Reading::default(), Reading::default()]));
    assert_eq!(
        b_call
            .finish(b_client.upload(request))
            .await
            .unwrap()
            .into_inner()
            .received,
        2
    );

    let mut b_call = GrpcCall::new("fixture-b", WAIT).unwrap();
    let request = b_call.request(stream::iter([ReadRequest {
        sensor: "b-stream".into(),
        limit: 1,
    }]));
    let mut output = b_call
        .stream(b_client.exchange(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(output.message().await.unwrap().unwrap().sensor, "b-stream");
    assert!(output.message().await.unwrap().is_none());

    let mut b_call = GrpcCall::new("fixture-b", WAIT).unwrap();
    let request = b_call.request(ReadRequest::default());
    assert_eq!(
        b_call
            .stream(b_client.read(request))
            .await
            .err()
            .unwrap()
            .status()
            .code(),
        Code::Unimplemented
    );

    let mut b_call = GrpcCall::new("fixture-a", WAIT).unwrap();
    let request = b_call.request(LookupRequest::default());
    assert_eq!(
        b_call
            .finish(b_client.lookup(request))
            .await
            .unwrap_err()
            .status()
            .code(),
        Code::PermissionDenied
    );

    let mut peer = PeerClient::new(b.channel.clone());
    let mut call = GrpcCall::new("fixture-b", WAIT).unwrap();
    let request = call.request(PingRequest {});
    call.finish(peer.ping(request)).await.unwrap();
    let mut peer = PeerClient::new(a.channel.clone());
    let mut call = GrpcCall::new("fixture-a", WAIT).unwrap();
    let request = call.request(PingRequest {});
    assert_eq!(
        call.finish(peer.ping(request))
            .await
            .unwrap_err()
            .status()
            .code(),
        Code::Unimplemented
    );

    let mut a_legacy = GrpcClient::new(a.channel.clone());
    let mut b_legacy = GrpcClient::new(b.channel.clone());
    assert_eq!(
        a_legacy
            .invoke(&Legacy::<1>(10), "fixture-a", WAIT)
            .await
            .unwrap(),
        11
    );
    assert_eq!(
        b_legacy
            .invoke(&Legacy::<2>(10), "fixture-b", WAIT)
            .await
            .unwrap(),
        12
    );
    assert!(matches!(
        a_legacy.invoke(&Legacy::<2>(10), "fixture-a", WAIT).await,
        Err(ClientError::Rpc(status)) if status.code() == Code::NotFound
    ));
    assert!(matches!(
        b_legacy.invoke(&Legacy::<1>(10), "fixture-b", WAIT).await,
        Err(ClientError::Rpc(status)) if status.code() == Code::NotFound
    ));

    a.close().await;
    b.close().await;
}

#[test]
fn descriptor_registration_refuses_missing_schema_without_changing_path_only_registration() {
    let grpc = builder().build().typed();
    let generated = || telemetry::generated_server(&grpc);
    assert!(matches!(
        grpc.service_with_descriptors(generated(), &[("Lookup", "lookup.a")], b"invalid"),
        Err(ConfigurationError::InvalidDescriptor)
    ));
    assert!(matches!(
        grpc.service_with_descriptors(generated(), &[("lookup", "lookup.a")], DESCRIPTORS),
        Err(ConfigurationError::InvalidDescriptor)
    ));
    let existing = grpc
        .service(generated(), &[("Lookup", "lookup.a")])
        .unwrap();
    assert_eq!(
        existing.methods().collect::<Vec<_>>(),
        [("/examples.v1.Telemetry/Lookup", "lookup.a")]
    );
    assert_eq!(existing.endpoint_descriptors().count(), 0);
}
