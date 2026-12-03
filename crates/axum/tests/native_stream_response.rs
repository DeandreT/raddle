//! Native registered streamed responses over actual HTTP sockets.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::Event;
use futures_util::{StreamExt, stream};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Parameter, ParameterSource, Problem,
    RequestInput, ResponseKind,
};
use raddle_axum::{ApiError, Permission, Principal, StreamOptions, sse_response, stream_response};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};

const WAIT: Duration = Duration::from_secs(8);
const TEXT_LIFETIME: Duration = Duration::from_secs(120);

struct DropSignal(Arc<Notify>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[derive(Clone, Default)]
struct Streams {
    release: Arc<Notify>,
    dropped: Arc<Notify>,
    produced: Arc<AtomicUsize>,
    text_waiting: Arc<Notify>,
    text_finished: Arc<AtomicUsize>,
}

impl Endpoint for Streams {
    type Input = (String, String);
    type Resource = Value;
    type Error = Infallible;

    async fn bind(&self, input: &mut RequestInput) -> Result<Self::Input, Problem> {
        Ok((
            input
                .parameters
                .path("kind")?
                .ok_or_else(|| Problem::invalid("kind"))?,
            input.parameters.header("x-label", String::new())?,
        ))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        (kind, label): Self::Input,
    ) -> Result<EndpointOutput<Value>, Infallible> {
        assert_eq!(context.principal().unwrap().tenant(), "verified");
        let normal = StreamOptions::try_new(4, WAIT).unwrap();
        let binary = "application/octet-stream".parse().unwrap();
        let response = match kind.as_str() {
            "plain" => {
                let signal = DropSignal(self.dropped.clone());
                let waiting = self.text_waiting.clone();
                let release = self.release.clone();
                let finished = self.text_finished.clone();
                let first = Bytes::from(format!("{label}\n"));
                stream_response(
                    "text/plain".parse().unwrap(),
                    stream::iter([Ok::<_, Infallible>(first)]).chain(stream::once(async move {
                        let _signal = signal;
                        waiting.notify_one();
                        release.notified().await;
                        finished.fetch_add(1, Ordering::Relaxed);
                        Ok(Bytes::from_static(b"last line\n"))
                    })),
                    StreamOptions::try_new(3, TEXT_LIFETIME).unwrap(),
                )
            }
            "sse" => {
                let release = self.release.clone();
                let first = Event::default()
                    .id("id-7")
                    .event("fixture")
                    .retry(Duration::from_millis(400))
                    .comment("note")
                    .data(format!("{label}\nsecond"));
                sse_response(
                    stream::iter([Ok::<_, Infallible>(first)]).chain(stream::once(async move {
                        release.notified().await;
                        Ok(Event::default().data("done"))
                    })),
                    normal,
                )
            }
            "error" => {
                let release = self.release.clone();
                stream_response(
                    binary,
                    stream::iter([Ok(Bytes::from_static(b"\x00\xff"))]).chain(stream::once(
                        async move {
                            release.notified().await;
                            Err("private stream diagnostic")
                        },
                    )),
                    normal,
                )
            }
            "drop" => {
                let signal = DropSignal(self.dropped.clone());
                stream_response(
                    binary,
                    stream::iter([Ok::<_, Infallible>(Bytes::from_static(b"\x00\xff"))]).chain(
                        stream::once(async move {
                            std::future::pending::<()>().await;
                            drop(signal);
                            Ok(Bytes::new())
                        }),
                    ),
                    normal,
                )
            }
            "slow" => {
                let signal = DropSignal(self.dropped.clone());
                let count = self.produced.clone();
                let chunk = Bytes::from(vec![7; 256 * 1024]);
                let source = stream::repeat_with(move || {
                    let _ = &signal;
                    count.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, Infallible>(chunk.clone())
                });
                stream_response(
                    binary,
                    source,
                    StreamOptions::try_new(512, Duration::from_secs(1)).unwrap(),
                )
            }
            _ => stream_response(
                "text/plain".parse().unwrap(),
                stream::iter([
                    Ok::<_, Infallible>(Bytes::from(label)),
                    Ok(Bytes::from_static(b"excluded")),
                ]),
                StreamOptions::try_new(1, WAIT).unwrap(),
            ),
        };
        Ok(EndpointResponse::Started(response).into())
    }
}

async fn serve(
    streams: &Streams,
) -> (
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let mut runtime = RuntimeBuilder::default();
    let mut contract = EndpointContract::new(HttpMethod::Get, "/stream/{kind}", "streams");
    contract.responses = vec![ResponseKind::Started];
    contract.parameters = vec![
        Parameter::typed::<String>("kind", ParameterSource::Path, true),
        Parameter::typed::<String>("x-label", ParameterSource::Header, false),
    ];
    contract.response_metadata.insert(
        "200".into(),
        json!({
            "description": "Streaming text, SSE or bytes",
            "content": {"text/plain": {}, "text/event-stream": {}, "application/octet-stream": {}}
        }),
    );
    let registration =
        EndpointRegistration::prepare(&mut runtime, contract, streams.clone()).unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), |headers: &HeaderMap| {
        if headers
            .get("authorization")
            .is_some_and(|value| value == "Bearer fixture")
        {
            Principal::try_new("verified", "caller", [Permission::Invoke])
        } else {
            Err(ApiError::unauthorized())
        }
    });
    builder.endpoint(registration).unwrap();
    let api = builder.build();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, api.router())
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    (url, stop, server)
}

#[tokio::test]
async fn native_streams_flush_sse_format_abort_failures_and_bound_slow_peers() {
    let streams = Streams::default();
    let (url, stop, server) = serve(&streams).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    assert_eq!(
        client
            .get(format!("{url}/stream/sse"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let get = |kind: &str| {
        client
            .get(format!("{url}/stream/{kind}"))
            .bearer_auth("fixture")
            .header("x-label", "first")
    };
    let mut sse = get("sse").send().await.unwrap();
    assert_eq!(sse.headers()[header::CONTENT_TYPE], "text/event-stream");
    let mut first = Vec::new();
    while !first.ends_with(b"\n\n") {
        first.extend_from_slice(&sse.chunk().await.unwrap().unwrap());
    }
    let first = String::from_utf8(first).unwrap();
    for field in [
        "id: id-7",
        "event: fixture",
        "retry: 400",
        ": note",
        "data: first",
        "data: second",
    ] {
        assert!(first.lines().any(|line| line == field), "{first}");
    }
    streams.release.notify_one();
    assert_eq!(sse.text().await.unwrap(), "data: done\n\n");
    assert_eq!(
        get("text").send().await.unwrap().text().await.unwrap(),
        "first"
    );

    let mut broken = get("error").send().await.unwrap();
    assert_eq!(
        broken.headers()[header::CONTENT_TYPE],
        "application/octet-stream"
    );
    assert_eq!(broken.chunk().await.unwrap().unwrap().as_ref(), b"\x00\xff");
    streams.release.notify_one();
    let error = broken.chunk().await.unwrap_err();
    assert!(!error.to_string().contains("private"));

    let mut cancelled = get("drop").send().await.unwrap();
    assert!(cancelled.chunk().await.unwrap().is_some());
    drop(cancelled);
    tokio::time::timeout(WAIT, streams.dropped.notified())
        .await
        .unwrap();

    let slow = get("slow").send().await.unwrap();
    // Do not poll the response body. Its source still drops at its deadline;
    // the connection's send credit must stop it well short of the stream cap.
    tokio::time::timeout(WAIT, streams.dropped.notified())
        .await
        .unwrap();
    let frames = streams.produced.load(Ordering::Relaxed);
    assert!((1..512).contains(&frames), "produced {frames} frames");
    drop(slow);
    assert_eq!(
        get("text").send().await.unwrap().text().await.unwrap(),
        "first"
    );
    stop.send(()).unwrap();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn registered_plain_text_flushes_each_line_and_disconnect_drops_waiting_producer() {
    let streams = Streams::default();
    let (url, stop, server) = serve(&streams).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap();
    let request = || {
        client
            .get(format!("{url}/stream/plain"))
            .bearer_auth("fixture")
            .header("x-label", "first line")
    };
    let first_line = |mut response: reqwest::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.version(), reqwest::Version::HTTP_11);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "text/plain");
        let mut line = Vec::new();
        while !line.ends_with(b"\n") {
            line.extend_from_slice(&response.chunk().await.unwrap().unwrap());
        }
        assert_eq!(line, b"first line\n");
        response
    };

    let budget = Duration::from_secs(20);
    let complete = first_line(request().send().await.unwrap()).await;
    tokio::time::timeout(budget, streams.text_waiting.notified())
        .await
        .unwrap();
    assert_eq!(streams.text_finished.load(Ordering::Relaxed), 0);
    streams.release.notify_one();
    assert_eq!(complete.text().await.unwrap(), "last line\n");
    tokio::time::timeout(budget, streams.dropped.notified())
        .await
        .unwrap();
    assert_eq!(streams.text_finished.load(Ordering::Relaxed), 1);
    println!("HTTP/1.1 text/plain: first line received before release, then last line and EOF");

    let interrupted = first_line(request().send().await.unwrap()).await;
    tokio::time::timeout(budget, streams.text_waiting.notified())
        .await
        .unwrap();
    // The producer is parked on the unreleased gate. Dropping the HTTP body
    // must stop it before either the client timeout or the stream lifetime.
    drop(interrupted);
    tokio::time::timeout(budget, streams.dropped.notified())
        .await
        .unwrap();
    assert_eq!(streams.text_finished.load(Ordering::Relaxed), 1);
    println!("disconnect dropped the parked body producer without releasing its final line");

    stop.send(()).unwrap();
    tokio::time::timeout(budget, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
