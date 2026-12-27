//! The RPC frontend and backend run in separate OS processes.

use std::io::BufRead;
use std::process::Stdio;

use raddle::wire::{Envelope, WireMessage};
use raddle_grpc::{GrpcStream, TypedGrpc};
use raddle_messaging::{MessageContext, TrustedOrigin};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tonic::{Response, Status, Streaming};
use uuid::Uuid;

use super::{
    Arc, Authenticated, AuthenticationError, Capture, Code, EndpointFixture, GrpcBuilder, GrpcCall,
    LookupRequest, Notify, OVERRIDE, Principal, ReadRequest, Reading, Readings, Registry, Request,
    RuntimeBuilder, SELECT_TENANT, Server, StreamExt, SubscriberExt, TRACE, TcpListener,
    TcpListenerStream, TelemetryClient, WAIT, closed, mpsc, oneshot, stream, telemetry, timeout,
};
use telemetry::{UploadSummary, telemetry_server};

const BACKEND_CASE: &str = "process_context::backend_process";
const CHILD_MODE: &str = "RADDLE_GRPC_TRACE_BACKEND_PROCESS";
const CONVERSATION: Uuid = Uuid::from_u128(35);
const CAUSE: Uuid = Uuid::from_u128(36);
const OVERRIDE_CORRELATION: Uuid = Uuid::from_u128(37);
const OUTBOUND_HEADERS: [&str; 5] = [
    "correlation-id",
    "tenant-id",
    "message-id",
    "parent-id",
    "conversation-id",
];

#[derive(Deserialize, Serialize)]
struct ObservedMessage;

impl WireMessage for ObservedMessage {
    const NAME: &'static str = "trace-fixture.message";
    const VERSION: u32 = 1;
}

struct Backend(TypedGrpc);

#[tonic::async_trait]
impl telemetry_server::Telemetry for Backend {
    type ReadStream = GrpcStream<Reading>;
    type ExchangeStream = GrpcStream<Reading>;

    async fn lookup(&self, request: Request<LookupRequest>) -> Result<Response<Reading>, Status> {
        let mut headers = serde_json::Map::new();
        for name in OUTBOUND_HEADERS {
            if let Some(value) = request.metadata().get(name) {
                headers.insert(name.into(), json!(value.to_str().unwrap()));
            }
        }
        let mut reply = self.0.unary(request).await?;
        reply.get_mut().sample = serde_json::to_vec(&headers).unwrap();
        Ok(reply)
    }

    async fn read(&self, _: Request<ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        Err(Status::unimplemented("unused method"))
    }

    async fn upload(
        &self,
        _: Request<Streaming<Reading>>,
    ) -> Result<Response<UploadSummary>, Status> {
        Err(Status::unimplemented("unused method"))
    }

    async fn exchange(
        &self,
        _: Request<Streaming<ReadRequest>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        Err(Status::unimplemented("unused method"))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn backend_process() {
    if std::env::var_os(CHILD_MODE).is_none() {
        return;
    }
    let (send, mut spans) = mpsc::unbounded_channel();
    let _subscriber = tracing::subscriber::set_default(Registry::default().with(Capture(send)));
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|request: Authenticated<LookupRequest>| async move {
            Ok(Reading {
                sensor: request.principal().tenant().to_owned(),
                sequence: std::process::id(),
                sample: Vec::new(),
            })
        })
        .unwrap();
    let grpc = GrpcBuilder::new(runtime.build(), |token: String| async move {
        if token != "backend-b" {
            return Err(AuthenticationError::Rejected);
        }
        Ok(Principal::new("tenant-b", "verified-backend", &["telemetry.read"]).unwrap())
    })
    .build()
    .typed();
    let service = grpc
        .service(
            telemetry_server::TelemetryServer::new(Backend(grpc.clone()))
                .max_decoding_message_size(raddle_grpc::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(raddle_grpc::MAX_MESSAGE_BYTES),
            &[("Lookup", "telemetry.read")],
        )
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });
    let mut done = tokio::task::spawn_blocking(|| {
        std::io::stdin()
            .lock()
            .read_line(&mut String::new())
            .unwrap();
    });
    println!("\nBACKEND_READY {address}");
    loop {
        tokio::select! {
            result = &mut done => { result.unwrap(); break; }
            observed = spans.recv() => {
                println!("BACKEND_SPAN {}", json!(observed.unwrap().fields));
            }
        }
    }
    stop.send(()).unwrap();
    timeout(WAIT, server).await.unwrap().unwrap().unwrap();
}

async fn line(
    output: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    prefix: &str,
) -> String {
    timeout(WAIT, async {
        while let Some(line) = output.next_line().await.unwrap() {
            if let Some(value) = line.strip_prefix(prefix) {
                return value.to_owned();
            }
        }
        panic!("child process ended before reporting {prefix}")
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn envelope_and_trace_context_cross_processes_and_stream_spans_end_on_drain_or_cancel() {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", BACKEND_CASE, "--nocapture"])
        .env(CHILD_MODE, "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let child_id = child.id().unwrap();
    assert_ne!(child_id, std::process::id());
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let address = line(&mut output, "BACKEND_READY ").await;
    let peer = timeout(WAIT, TelemetryClient::connect(format!("http://{address}")))
        .await
        .unwrap()
        .unwrap();

    let (send, mut spans) = mpsc::unbounded_channel();
    let _subscriber = tracing::subscriber::set_default(Registry::default().with(Capture(send)));
    let release = Arc::new(Notify::new());
    let envelope = Envelope::encode(&ObservedMessage)
        .unwrap()
        .correlated(CONVERSATION, CAUSE)
        .unwrap();
    let envelope_id = envelope.id();
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle({
            let release = Arc::clone(&release);
            move |request: Authenticated<ReadRequest>| {
                let mut peer = peer.clone();
                let release = Arc::clone(&release);
                let envelope = envelope.clone();
                async move {
                    let (principal, context, request) = request.into_parts();
                    let mut call = GrpcCall::new("backend-b", WAIT)
                        .unwrap()
                        .with_trace_context(&context);
                    let mut lookup = Request::new(LookupRequest {
                        sensor: request.sensor.clone(),
                    });
                    if request.sensor != "off" {
                        let origin = TrustedOrigin::authenticated(
                            principal.tenant(),
                            principal.subject(),
                            None,
                        )
                        .unwrap();
                        let message = MessageContext::new(origin, envelope, chrono::Utc::now());
                        call = call.with_message_context(&message);
                    }
                    if request.sensor == "override" {
                        lookup.metadata_mut().insert(
                            "correlation-id",
                            OVERRIDE_CORRELATION.to_string().parse().unwrap(),
                        );
                        lookup
                            .metadata_mut()
                            .insert("traceparent", OVERRIDE.parse().unwrap());
                    }
                    let lookup = call.request(lookup);
                    let first = call.finish(peer.lookup(lookup)).await.unwrap().into_inner();
                    let last = async move {
                        release.notified().await;
                        Ok(Reading::default())
                    };
                    let source: Readings =
                        Box::pin(stream::iter([Ok(first)]).chain(stream::once(last)));
                    Ok(source)
                }
            }
        })
        .unwrap();
    let frontend = EndpointFixture::start(runtime.build(), "tenant-a", "frontend-a").await;
    let mut client = TelemetryClient::new(frontend.channel.clone());
    for mode in ["off", "override", "drain", "cancel"] {
        let mut call = GrpcCall::new("frontend-a", WAIT).unwrap();
        let mut request = call.request(ReadRequest {
            sensor: mode.into(),
            limit: 2,
        });
        request
            .metadata_mut()
            .insert("traceparent", TRACE.parse().unwrap());
        request
            .metadata_mut()
            .insert("tenant-id", "unsolicited".parse().unwrap());
        request
            .metadata_mut()
            .insert(SELECT_TENANT, "tenant-a".parse().unwrap());
        let mut stream = call
            .stream(client.read(request))
            .await
            .unwrap()
            .into_inner();
        let item = stream.message().await.unwrap().unwrap();
        assert_eq!(item.sequence, child_id);
        assert_eq!(item.sensor, "tenant-b");
        let headers: Value = serde_json::from_slice(&item.sample).unwrap();
        let backend: Value =
            serde_json::from_str(&line(&mut output, "BACKEND_SPAN ").await).unwrap();
        assert_eq!(backend["tenant"], "tenant-b");
        assert_eq!(backend["rpc.grpc.status_code"], "0");
        if mode == "off" {
            assert_eq!(headers, json!({}));
            assert!(backend["correlation_id"].is_null());
        } else {
            let correlation = if mode == "override" {
                OVERRIDE_CORRELATION
            } else {
                CONVERSATION
            };
            assert_eq!(
                headers,
                json!({
                    "tenant-id": "tenant-a",
                    "correlation-id": correlation.to_string(),
                    "message-id": envelope_id.to_string(),
                    "parent-id": CAUSE.to_string(),
                    "conversation-id": CONVERSATION.to_string(),
                })
            );
            assert_eq!(backend["correlation_id"], correlation.to_string());
            assert_ne!(headers["parent-id"], backend["parent_span_id"]);
        }
        assert!(
            spans.try_recv().is_err(),
            "frontend span closed with an item still pending"
        );
        let code = if mode == "cancel" {
            drop(stream);
            Code::Cancelled
        } else {
            release.notify_one();
            assert!(stream.message().await.unwrap().is_some());
            assert!(stream.message().await.unwrap().is_none());
            Code::Ok
        };
        let front = closed(&mut spans, "/examples.v1.Telemetry/Read").await;
        assert_eq!(front.fields["tenant"], "tenant-a");
        assert_eq!(
            front.fields["rpc.grpc.status_code"],
            (code as i32).to_string()
        );
        assert_eq!(front.fields["trace_id"], &TRACE[3..35]);
        assert_eq!(front.fields["parent_span_id"], &TRACE[36..52]);
        if mode == "override" {
            assert_eq!(backend["trace_id"], &OVERRIDE[3..35]);
            assert_eq!(backend["parent_span_id"], &OVERRIDE[36..52]);
        } else {
            assert_eq!(backend["trace_id"], front.fields["trace_id"]);
            assert_eq!(backend["parent_span_id"], front.fields["span_id"]);
        }
    }
    drop(client);
    frontend.close().await;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"stop\n")
        .await
        .unwrap();
    assert!(
        timeout(WAIT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success(),
        "{BACKEND_CASE}"
    );
}
