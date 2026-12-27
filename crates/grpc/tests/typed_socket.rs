//! Generated schema over an actual HTTP/2 socket, including both streaming halves.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../examples/support/telemetry.rs"]
mod telemetry;

#[path = "typed_socket/schema_wire.rs"]
mod schema_wire;
#[path = "typed_socket/wire_trailers.rs"]
mod wire_trailers;

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{StreamExt, stream};
use raddle::RuntimeBuilder;
use raddle::wire::WireMessage;
use raddle_grpc::{
    Authenticated, AuthenticationError, ErrorPolicy, GrpcBuilder, GrpcCall, GrpcClient,
    MAX_MESSAGE_BYTES, Principal, Rejection, RichDetail, RpcContext, RpcFailureKind, google_rpc,
};
use serde::{Deserialize, Serialize};
use telemetry::{
    LookupRequest, ReadRequest, Reading, Readings, TelemetryError, Upload, UploadSummary,
};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request, Status};

const WAIT: Duration = Duration::from_secs(10);
const BUDGET: Duration = Duration::from_secs(4);

#[derive(Deserialize, Serialize)]
struct Legacy(String);
impl raddle::Request for Legacy {
    type Reply = String;
    type Error = Infallible;
}
impl WireMessage for Legacy {
    const NAME: &'static str = "legacy.echo";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct State {
    auth_calls: AtomicUsize,
    read_polls: AtomicUsize,
    uploads: AtomicUsize,
    uploaded: Notify,
    release: Notify,
    context: std::sync::Mutex<Option<RpcContext>>,
    drops: Notify,
}

struct SourceGuard(Arc<State>);

impl Drop for SourceGuard {
    fn drop(&mut self) {
        self.0.drops.notify_one();
    }
}

struct Socket {
    client: telemetry::telemetry_client::TelemetryClient<Channel>,
    channel: Channel,
    address: std::net::SocketAddr,
    state: Arc<State>,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Socket {
    async fn start(max_duration: Duration, capacity: usize) -> Self {
        Self::start_with_policy(max_duration, capacity, ErrorPolicy::default()).await
    }

    async fn start_with_policy(
        max_duration: Duration,
        capacity: usize,
        errors: ErrorPolicy,
    ) -> Self {
        let state = Arc::new(State::default());
        let mut handlers = RuntimeBuilder::default();
        handlers
            .handle(|request: Authenticated<LookupRequest>| async move {
                assert!(!request.message().sensor.chars().any(char::is_control));
                Ok(Reading {
                    sensor: format!(
                        "{}/{}",
                        request.principal().tenant(),
                        request.message().sensor
                    ),
                    ..Default::default()
                })
            })
            .unwrap()
            .handle(|request: Authenticated<Legacy>| async move { Ok(request.message().0.clone()) })
            .unwrap();
        let read_state = Arc::clone(&state);
        handlers
            .handle(move |request: Authenticated<ReadRequest>| {
                let state = Arc::clone(&read_state);
                async move {
                    let (principal, context, request) = request.into_parts();
                    if request.sensor == "reject" {
                        return Err(TelemetryError);
                    }
                    *state.context.lock().unwrap() = Some(context);
                    let guard = SourceGuard(Arc::clone(&state));
                    let values: Readings = Box::pin(stream::unfold(
                        (0, guard, request, principal),
                        |(sequence, guard, request, principal)| async move {
                            if sequence >= request.limit {
                                return None;
                            }
                            if sequence == 1 && request.sensor == "hold" {
                                guard.0.release.notified().await;
                            }
                            if sequence == 1 && request.sensor == "fail" {
                                return Some((
                                    Err(TelemetryError),
                                    (sequence + 1, guard, request, principal),
                                ));
                            }
                            guard.0.read_polls.fetch_add(1, Ordering::SeqCst);
                            let sample = match request.sensor.as_str() {
                                "pressure" => vec![3; 48 * 1024],
                                "oversized" if sequence == 1 => vec![0; MAX_MESSAGE_BYTES],
                                _ => Vec::new(),
                            };
                            let reading = Reading {
                                sensor: format!("{}/{}", principal.tenant(), request.sensor),
                                sequence,
                                sample,
                            };
                            Some((Ok(reading), (sequence + 1, guard, request, principal)))
                        },
                    ));
                    Ok(values)
                }
            })
            .unwrap();
        let upload_state = Arc::clone(&state);
        handlers
            .handle(move |request: Authenticated<Upload>| {
                let state = Arc::clone(&upload_state);
                async move {
                    let (principal, _, mut stream) = request.into_parts();
                    assert_eq!(principal.tenant(), "trusted");
                    let mut received = 0;
                    while let Some(value) = stream.next().await {
                        // The adapter must not turn an ignored source error into
                        // success, even if a handler wrongly breaks here.
                        if value.is_err() {
                            break;
                        }
                        received += 1;
                        state.uploads.fetch_add(1, Ordering::SeqCst);
                        state.uploaded.notify_one();
                    }
                    Ok(UploadSummary { received })
                }
            })
            .unwrap();
        let auth_state = Arc::clone(&state);
        let mut grpc = GrpcBuilder::new(handlers.build(), move |token: String| {
            let state = Arc::clone(&auth_state);
            async move {
                state.auth_calls.fetch_add(1, Ordering::SeqCst);
                match token.as_str() {
                    "valid" => Ok(Principal::new(
                        "trusted",
                        "sensor",
                        &["telemetry.read", "telemetry.write", "legacy.echo"],
                    )
                    .unwrap()),
                    "read-only" => {
                        Ok(Principal::new("trusted", "sensor", &["telemetry.read"]).unwrap())
                    }
                    _ => Err(AuthenticationError::Rejected),
                }
            }
        })
        .with_error_policy(errors)
        .with_max_duration(max_duration)
        .unwrap()
        .with_capacity(capacity)
        .unwrap();
        grpc.request::<Legacy>("legacy.echo").unwrap();
        let grpc = grpc.build();
        let telemetry = telemetry::service(&grpc.typed()).unwrap();
        assert_eq!(
            telemetry.methods().collect::<Vec<_>>(),
            [
                ("/examples.v1.Telemetry/Exchange", "telemetry.read"),
                ("/examples.v1.Telemetry/Lookup", "telemetry.read"),
                ("/examples.v1.Telemetry/Read", "telemetry.read"),
                ("/examples.v1.Telemetry/Upload", "telemetry.write"),
            ]
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            Server::builder()
                .http2_max_header_list_size(16 * 1024)
                .add_service(grpc)
                .add_service(telemetry)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        });
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .initial_stream_window_size(16 * 1024)
            .initial_connection_window_size(128 * 1024)
            .http2_adaptive_window(false)
            .connect()
            .await
            .unwrap();
        let client = telemetry::telemetry_client::TelemetryClient::new(channel.clone());
        Self {
            client,
            channel,
            address,
            state,
            stop: Some(stop),
            task,
        }
    }

    async fn close(mut self) {
        self.stop.take().unwrap().send(()).unwrap();
        timeout(WAIT, &mut self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    async fn lookup(&self) -> Result<Reading, Status> {
        self.client
            .clone()
            .lookup(authenticated(LookupRequest {
                sensor: "neighbor".into(),
            }))
            .await
            .map(tonic::Response::into_inner)
    }
}

impl Drop for Socket {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn authenticated<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert("authorization", "Bearer valid".parse().unwrap());
    request.set_timeout(BUDGET);
    request
}

fn read(sensor: &str, limit: u32) -> ReadRequest {
    ReadRequest {
        sensor: sensor.into(),
        limit,
    }
}

#[tokio::test]
async fn generated_unary_remains_typed_with_unknown_proto_fields_and_verified_identity() {
    #[derive(Clone, PartialEq, prost::Message)]
    struct FutureLookup {
        #[prost(string, tag = "1")]
        sensor: String,
        #[prost(string, tag = "8")]
        future_label: String,
    }
    let socket = Socket::start(BUDGET, 2).await;
    let mut client = tonic::client::Grpc::new(socket.channel.clone());
    client.ready().await.unwrap();
    let mut request = authenticated(FutureLookup {
        sensor: "future-monitor".into(),
        future_label: "unknown to the server".into(),
    });
    request
        .metadata_mut()
        .insert("tenant-id", "untrusted".parse().unwrap());
    let reply: tonic::Response<Reading> = client
        .unary(
            request,
            http::uri::PathAndQuery::from_static("/examples.v1.Telemetry/Lookup"),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .unwrap();
    assert_eq!(reply.into_inner().sensor, "trusted/future-monitor");
    let failure = socket
        .client
        .clone()
        .lookup(authenticated(LookupRequest {
            sensor: "hidden\nvalue".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(failure.code(), Code::InvalidArgument);
    assert_eq!(failure.message(), "invalid sensor");
    assert!(!failure.details().is_empty());
    let reply = GrpcClient::new(socket.channel.clone())
        .invoke(&Legacy("legacy still works".into()), "valid", BUDGET)
        .await
        .unwrap();
    assert_eq!(reply, "legacy still works");
    socket.close().await;
}

#[tokio::test]
async fn server_stream_delivers_early_then_preserves_typed_terminal_status_and_neighbors() {
    let mut socket = Socket::start(BUDGET, 2).await;
    let mut call = GrpcCall::new("valid", BUDGET).unwrap();
    let request = call.request(read("hold", 3));
    let mut held = call
        .stream(socket.client.read(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(held.message().await.unwrap().unwrap().sequence, 0);
    assert_eq!(socket.lookup().await.unwrap().sensor, "trusted/neighbor");
    socket.state.release.notify_one();
    assert_eq!(held.message().await.unwrap().unwrap().sequence, 1);
    assert_eq!(held.message().await.unwrap().unwrap().sequence, 2);
    assert!(held.message().await.unwrap().is_none());
    drop(held);

    let mut call = GrpcCall::new("valid", BUDGET)
        .unwrap()
        .with_status_mapping(|status| {
            (status.code() == Code::FailedPrecondition).then_some(RpcFailureKind::NotFound)
        });
    let request = call.request(read("fail", 3));
    let mut failed = call
        .stream(socket.client.read(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(failed.message().await.unwrap().unwrap().sequence, 0);
    let failure = failed.message().await.unwrap_err();
    assert_eq!(failure.kind(), RpcFailureKind::NotFound);
    assert_eq!(failure.status().code(), Code::FailedPrecondition);
    assert_eq!(failure.status().message(), "request rejected");
    assert!(failure.status().details().is_empty());
    assert!(failed.message().await.unwrap().is_none());

    let mut empty = socket
        .client
        .read(authenticated(read("empty", 0)))
        .await
        .unwrap()
        .into_inner();
    assert!(empty.message().await.unwrap().is_none());
    let early = socket
        .client
        .read(authenticated(read("reject", 1)))
        .await
        .unwrap_err();
    assert_eq!(early.code(), Code::FailedPrecondition);
    let mut oversized = socket
        .client
        .read(authenticated(read("oversized", 2)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(oversized.message().await.unwrap().unwrap().sequence, 0);
    assert_eq!(
        oversized.message().await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert_eq!(socket.lookup().await.unwrap().sensor, "trusted/neighbor");
    socket.close().await;
}

#[tokio::test]
async fn half_close_aggregation_and_ordered_bidi_process_before_client_completion() {
    let mut socket = Socket::start(BUDGET, 2).await;
    let (send, receive) = mpsc::channel(1);
    let mut client = socket.client.clone();
    let mut call = GrpcCall::new("valid", BUDGET).unwrap();
    let request = call.request(ReceiverStream::new(receive));
    let awaiting = tokio::spawn(async move { call.finish(client.upload(request)).await });
    send.send(Reading::default()).await.unwrap();
    timeout(WAIT, socket.state.uploaded.notified())
        .await
        .unwrap();
    assert!(!awaiting.is_finished());
    send.send(Reading::default()).await.unwrap();
    drop(send);
    assert_eq!(awaiting.await.unwrap().unwrap().into_inner().received, 2);
    assert_eq!(
        socket
            .client
            .upload(authenticated(stream::empty::<Reading>()))
            .await
            .unwrap()
            .into_inner()
            .received,
        0
    );

    let (send, receive) = mpsc::channel(1);
    let mut replies = socket
        .client
        .exchange(authenticated(ReceiverStream::new(receive)))
        .await
        .unwrap()
        .into_inner();
    send.send(read("one", 2)).await.unwrap();
    for sequence in 0..2 {
        let reply = replies.message().await.unwrap().unwrap();
        assert_eq!(
            (reply.sensor.as_str(), reply.sequence),
            ("trusted/one", sequence)
        );
    }
    send.send(read("two", 2)).await.unwrap();
    drop(send);
    for sequence in 0..2 {
        let reply = replies.message().await.unwrap().unwrap();
        assert_eq!(
            (reply.sensor.as_str(), reply.sequence),
            ("trusted/two", sequence)
        );
    }
    assert!(replies.message().await.unwrap().is_none());
    socket.close().await;
}

#[tokio::test]
async fn typed_ingress_rejects_ambiguous_metadata_permissions_and_oversized_frames() {
    let mut socket = Socket::start(BUDGET, 2).await;
    let mut duplicate = authenticated(read("reject", 1));
    duplicate
        .metadata_mut()
        .append("authorization", "Bearer valid".parse().unwrap());
    assert_eq!(
        socket.client.read(duplicate).await.unwrap_err().code(),
        Code::Unauthenticated
    );
    let mut oversized = authenticated(read("reject", 1));
    oversized
        .metadata_mut()
        .insert("extra", "a".repeat(8192).parse().unwrap());
    assert_eq!(
        socket.client.read(oversized).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert_eq!(socket.state.auth_calls.load(Ordering::SeqCst), 0);

    let mut refused = GrpcCall::new("read-only", BUDGET).unwrap();
    let request = refused.request(stream::pending::<Reading>());
    let failure = refused
        .finish(socket.client.upload(request))
        .await
        .unwrap_err();
    assert_eq!(failure.kind(), RpcFailureKind::AccessDenied);
    assert_eq!(failure.status().code(), Code::PermissionDenied);

    let oversized = Reading {
        sample: vec![0; MAX_MESSAGE_BYTES],
        ..Default::default()
    };
    let request = authenticated(stream::iter([Reading::default(), oversized]));
    let failure = socket.client.upload(request).await.unwrap_err();
    assert_eq!(failure.code(), Code::ResourceExhausted);
    assert_eq!(socket.state.uploads.load(Ordering::SeqCst), 1);
    assert_eq!(socket.lookup().await.unwrap().sensor, "trusted/neighbor");
    socket.close().await;
}

#[tokio::test]
async fn slow_http2_consumer_keeps_whole_stream_permit_but_deadline_releases_blocked_source() {
    let mut socket = Socket::start(Duration::from_secs(2), 1).await;
    let mut replies = socket
        .client
        .read(authenticated(read("pressure", 1_000)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replies.message().await.unwrap().unwrap().sequence, 0);
    let context = socket.state.context.lock().unwrap().clone().unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(socket.state.read_polls.load(Ordering::SeqCst) < 32);
    assert_eq!(
        socket.lookup().await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    let refused = GrpcClient::new(socket.channel.clone())
        .invoke(&Legacy("x".into()), "valid", BUDGET)
        .await
        .unwrap_err();
    assert!(
        matches!(refused, raddle_grpc::ClientError::Rpc(status) if status.code() == Code::ResourceExhausted)
    );
    timeout(WAIT, socket.state.drops.notified()).await.unwrap();
    assert!(context.is_cancelled());
    assert_eq!(socket.lookup().await.unwrap().sensor, "trusted/neighbor");
    loop {
        match timeout(WAIT, replies.message()).await.unwrap() {
            Ok(Some(_)) => {}
            Err(status) => {
                assert_eq!(status.code(), Code::DeadlineExceeded);
                break;
            }
            Ok(None) => panic!("deadline incorrectly reported successful EOF"),
        }
    }
    socket.close().await;
}

#[tokio::test]
async fn dropping_a_bidi_reply_cancels_its_source_and_releases_capacity() {
    let mut socket = Socket::start(BUDGET, 1).await;
    let (send, receive) = mpsc::channel(1);
    let mut call = GrpcCall::new("valid", BUDGET).unwrap();
    let request = call.request(ReceiverStream::new(receive));
    let mut replies = call
        .stream(socket.client.exchange(request))
        .await
        .unwrap()
        .into_inner();
    send.send(read("hold", 2)).await.unwrap();
    assert_eq!(replies.message().await.unwrap().unwrap().sequence, 0);
    let context = socket.state.context.lock().unwrap().clone().unwrap();
    drop(replies);
    timeout(WAIT, context.cancelled()).await.unwrap();
    timeout(WAIT, socket.state.drops.notified()).await.unwrap();
    assert!(tokio::time::Instant::now() < context.deadline());
    timeout(WAIT, send.closed()).await.unwrap();
    assert_eq!(socket.lookup().await.unwrap().sensor, "trusted/neighbor");
    socket.close().await;
}

#[tokio::test]
async fn rich_terminal_errors_use_standard_details_first_match_and_fixed_public_text() {
    use prost::Message;

    let mut policy = ErrorPolicy::default();
    policy
        .map::<TelemetryError>(Code::NotFound, "plain fallback")
        .provide::<TelemetryError>(|_, _, _| None)
        .provide::<TelemetryError>(|_, principal, context| {
            assert_eq!(principal.tenant(), "trusted");
            assert!(!context.is_cancelled());
            let detail = google_rpc::BadRequest {
                field_violations: vec![google_rpc::FieldViolation {
                    field: "sensor".into(),
                    description: "invalid sensor".into(),
                }],
            };
            Some(
                Rejection::new(Code::InvalidArgument, "validation failed")
                    .with_details(RichDetail::bad_request(&detail)),
            )
        })
        .provide::<TelemetryError>(|_, _, _| panic!("later provider ran after a match"))
        .enable_opaque_error_info();
    let mut socket = Socket::start_with_policy(BUDGET, 2, policy).await;

    let mut call = GrpcCall::new("valid", BUDGET).unwrap();
    let request = call.request(read("fail", 2));
    let mut replies = call
        .stream(socket.client.read(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replies.message().await.unwrap().unwrap().sequence, 0);
    let failure = replies.message().await.unwrap_err();
    assert_eq!(failure.kind(), RpcFailureKind::InvalidInput);
    let status = failure.into_status();
    assert_eq!(status.message(), "validation failed");
    let decoded = google_rpc::Status::decode(status.details()).unwrap();
    assert_eq!(decoded.code, Code::InvalidArgument as i32);
    assert_eq!(decoded.message, status.message());
    assert_eq!(decoded.details.len(), 1);
    let detail = &decoded.details[0];
    assert_eq!(detail.type_url, "type.googleapis.com/google.rpc.BadRequest");
    let detail = google_rpc::BadRequest::decode(detail.value.as_slice()).unwrap();
    assert_eq!(detail.field_violations[0].field, "sensor");
    assert!(replies.message().await.unwrap().is_none());
    assert_eq!(socket.lookup().await.unwrap().sensor, "trusted/neighbor");
    socket.close().await;
}

#[tokio::test]
async fn oversized_rich_details_are_omitted_and_plain_exact_type_override_is_last_wins() {
    let mut policy = ErrorPolicy::default();
    policy
        .map::<TelemetryError>(Code::NotFound, "old plain mapping")
        .map::<TelemetryError>(Code::Unavailable, "new plain mapping")
        .provide::<TelemetryError>(|_, principal, _| {
            if !principal.allows("telemetry.write") {
                return None;
            }
            let detail = google_rpc::BadRequest {
                field_violations: vec![google_rpc::FieldViolation {
                    field: "sensor".into(),
                    description: "a".repeat(2500),
                }],
            };
            Some(
                Rejection::new(Code::InvalidArgument, "validation failed")
                    .with_details((0..2).filter_map(|_| RichDetail::bad_request(&detail))),
            )
        });
    let mut socket = Socket::start_with_policy(BUDGET, 2, policy).await;
    let rich = socket
        .client
        .read(authenticated(read("reject", 1)))
        .await
        .unwrap_err();
    assert_eq!(rich.code(), Code::InvalidArgument);
    assert_eq!(rich.message(), "validation failed");
    assert!(rich.details().is_empty());
    let mut call = GrpcCall::new("read-only", BUDGET).unwrap();
    let request = call.request(read("reject", 1));
    let Err(failure) = call.stream(socket.client.read(request)).await else {
        panic!("expected the plain error mapping");
    };
    assert_eq!(failure.status().code(), Code::Unavailable);
    assert_eq!(failure.status().message(), "new plain mapping");
    assert_eq!(socket.lookup().await.unwrap().sensor, "trusted/neighbor");
    socket.close().await;
}
