//! Application retry and generated Tonic interception over a live HTTP/2 listener.
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use prost::Message;
use raddle_grpc::protocol::{
    InvokeReply, InvokeRequest,
    dispatch_client::DispatchClient,
    dispatch_server::{Dispatch, DispatchServer},
};
use raddle_grpc::{GrpcCall, RpcFailureKind, google_rpc};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Endpoint, Server};
use tonic::{Code, Request, Response, Status, service::Interceptor};

#[derive(Debug, PartialEq)]
enum Step {
    Intercept(u32),
    Receive(u32),
    Retry,
    Reject,
    Accept,
    Classify,
}

type Trace = Arc<Mutex<Vec<Step>>>;

struct Stamp {
    trace: Trace,
    attempt: u32,
}

impl Interceptor for Stamp {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        assert!(request.metadata().get("x-attempt").is_none());
        self.attempt += 1;
        request
            .metadata_mut()
            .insert("x-attempt", self.attempt.to_string().parse().unwrap());
        self.trace
            .lock()
            .unwrap()
            .push(Step::Intercept(self.attempt));
        Ok(request)
    }
}

fn details() -> Vec<u8> {
    google_rpc::Status {
        code: Code::InvalidArgument as i32,
        message: "invalid order".into(),
        details: vec![prost_types::Any {
            type_url: "type.googleapis.com/google.rpc.ErrorInfo".into(),
            value: google_rpc::ErrorInfo {
                reason: "INVALID_ORDER".into(),
                domain: "fixture.raddle".into(),
            }
            .encode_to_vec(),
        }],
    }
    .encode_to_vec()
}

struct Orders(Trace);

#[tonic::async_trait]
impl Dispatch for Orders {
    async fn invoke(
        &self,
        request: Request<InvokeRequest>,
    ) -> Result<Response<InvokeReply>, Status> {
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "Bearer fixture"
        );
        let attempt = request
            .metadata()
            .get("x-attempt")
            .unwrap()
            .to_str()
            .unwrap()
            .parse::<u32>()
            .unwrap();
        let mut trace = self.0.lock().unwrap();
        trace.push(Step::Receive(attempt));
        if attempt == 1 {
            return Err(Status::unavailable("try again"));
        }
        assert_eq!(attempt, 2);
        if request.get_ref().contract == "orders.reject" {
            trace.push(Step::Reject);
            let mut status =
                Status::with_details(Code::InvalidArgument, "invalid order", details().into());
            status
                .metadata_mut()
                .insert("x-order-error", "terminal".parse().unwrap());
            return Err(status);
        }
        assert_eq!(request.get_ref().contract, "orders.accept");
        trace.push(Step::Accept);
        Ok(Response::new(InvokeReply {
            json: b"42".to_vec(),
        }))
    }
}

fn assert_terminal(status: &Status) {
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), "invalid order");
    assert_eq!(status.details(), details());
    assert_eq!(status.metadata().get("x-order-error").unwrap(), "terminal");
}

#[derive(Default, Clone)]
struct AttemptTimeouts(Arc<Mutex<Vec<String>>>);

#[tonic::async_trait]
impl Dispatch for AttemptTimeouts {
    async fn invoke(
        &self,
        request: Request<InvokeRequest>,
    ) -> Result<Response<InvokeReply>, Status> {
        let timeout = request
            .metadata()
            .get("grpc-timeout")
            .unwrap()
            .to_str()
            .unwrap();
        let mut seen = self.0.lock().unwrap();
        seen.push(timeout.to_owned());
        if seen.len() == 1 {
            return Err(Status::unavailable("try again"));
        }
        Ok(Response::new(InvokeReply::default()))
    }
}

#[tokio::test]
async fn caller_retry_reusing_request_parts_sends_the_original_relative_timeout() {
    let seen = AttemptTimeouts::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let service = DispatchServer::new(seen.clone());
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = DispatchClient::new(channel);
    let mut call = GrpcCall::new("fixture", Duration::from_secs(10)).unwrap();
    let (metadata, extensions, message) = call.request(InvokeRequest::default()).into_parts();
    let stamp = metadata
        .get("grpc-timeout")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    call.finish(async {
        let first = Request::from_parts(metadata.clone(), extensions.clone(), message.clone());
        match client.invoke(first).await {
            Err(status) if status.code() == Code::Unavailable => {
                tokio::time::sleep(Duration::from_millis(10)).await;
                client
                    .invoke(Request::from_parts(metadata, extensions, message))
                    .await
            }
            other => other,
        }
    })
    .await
    .unwrap();
    assert_eq!(*seen.0.lock().unwrap(), [stamp.clone(), stamp]);
    drop(client);
    stop.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn generated_interceptor_stamps_each_wire_attempt_before_outer_classification() {
    use Step::*;
    let trace = Trace::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = DispatchServer::new(Orders(trace.clone()));
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    for contract in ["orders.reject", "orders.accept"] {
        let mut client = DispatchClient::with_interceptor(
            channel.clone(),
            Stamp {
                trace: trace.clone(),
                attempt: 0,
            },
        );
        let mut call = GrpcCall::new("fixture", Duration::from_secs(5))
            .unwrap()
            .with_status_mapping({
                let trace = trace.clone();
                move |status| {
                    assert_terminal(status);
                    trace.lock().unwrap().push(Classify);
                    Some(RpcFailureKind::FailedPrecondition)
                }
            });
        let request = call.request(InvokeRequest {
            contract: contract.into(),
            version: 1,
            json: b"{}".to_vec(),
        });
        // Clone the unstamped request parts, including the cancellation handle.
        // The caller owns the retry; finish keeps one deadline across both RPCs.
        let (metadata, extensions, message) = request.into_parts();
        let result = call
            .finish(async {
                let first =
                    Request::from_parts(metadata.clone(), extensions.clone(), message.clone());
                match client.invoke(first).await {
                    Err(status) if status.code() == Code::Unavailable => {
                        assert_eq!(status.message(), "try again");
                        trace.lock().unwrap().push(Retry);
                        client
                            .invoke(Request::from_parts(metadata, extensions, message))
                            .await
                    }
                    other => other,
                }
            })
            .await;
        let mut expected = vec![Intercept(1), Receive(1), Retry, Intercept(2), Receive(2)];
        if contract == "orders.reject" {
            let failure = result.unwrap_err();
            assert_eq!(failure.kind(), RpcFailureKind::FailedPrecondition);
            assert_terminal(failure.status());
            expected.extend([Reject, Classify]);
        } else {
            assert_eq!(result.unwrap().into_inner().json, b"42");
            expected.push(Accept);
        }
        assert_eq!(std::mem::take(&mut *trace.lock().unwrap()), expected);
    }
    drop(channel);
    stop.send(()).unwrap();
    server.await.unwrap();
}
