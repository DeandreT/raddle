//! Concurrent wire and cancellable in-process requests against one mounted API.
#![allow(clippy::unwrap_used)]

use std::{convert::Infallible, sync::Arc, time::Duration};

use axum::{
    body::Body,
    http::{HeaderMap, Request, StatusCode},
};
use futures_util::FutureExt;
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Problem, RateAlgorithm, RateLimiter,
    RatePolicy, RateRejection, RequestInput,
};
use raddle_axum::{ApiError, Permission, Principal};
use tokio::sync::Notify;
use tower::ServiceExt;

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

struct Read<const N: usize>(Option<Arc<Gate>>);

impl<const N: usize> Endpoint for Read<N> {
    type Input = ();
    type Resource = bool;
    type Error = Infallible;

    async fn bind(&self, _: &mut RequestInput) -> Result<(), Problem> {
        Ok(())
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        _: (),
    ) -> Result<EndpointOutput<bool>, Infallible> {
        Ok(EndpointResponse::Json(true).into())
    }

    async fn finally(&self, _: &mut EndpointContext, _: StatusCode) {
        if let Some(gate) = &self.0 {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
    }
}

fn verify(headers: &HeaderMap) -> Result<Principal, ApiError> {
    match headers.get("authorization").and_then(|v| v.to_str().ok()) {
        Some("Bearer valid") => Principal::try_new("a", "user", [Permission::Invoke]),
        Some("Bearer forbidden") => Principal::try_new("a", "user", []),
        _ => Err(ApiError::unauthorized()),
    }
}

#[tokio::test]
async fn queued_routes_hold_through_finally_and_cancel_without_leaking_capacity() {
    let mut runtime = RuntimeBuilder::default();
    let gate = Arc::new(Gate::default());
    let limit = Duration::from_secs(10);
    let limiter = RateLimiter::queued(
        RateAlgorithm::Concurrency { permits: 1 },
        2,
        limit,
        1,
        2,
        limit,
    )
    .unwrap();
    let policy = RatePolicy::new("read", limiter)
        .unwrap()
        .reject_with(RateRejection::ServiceUnavailable);
    let mut hold = EndpointContract::new(HttpMethod::Get, "/hold", "hold");
    hold.anonymous = true;
    hold.rate = Some(policy.clone());
    let hold =
        EndpointRegistration::prepare(&mut runtime, hold, Read::<1>(Some(gate.clone()))).unwrap();
    let mut read = EndpointContract::new(HttpMethod::Get, "/read", "read");
    read.anonymous = true;
    read.rate = Some(policy.clone());
    let read = EndpointRegistration::prepare(&mut runtime, read, Read::<2>(None)).unwrap();
    let mut protected = EndpointContract::new(HttpMethod::Get, "/protected", "protected");
    protected.rate = Some(policy);
    let protected =
        EndpointRegistration::prepare(&mut runtime, protected, Read::<3>(None)).unwrap();
    let mut exempt = EndpointContract::new(HttpMethod::Get, "/exempt", "exempt");
    exempt.anonymous = true;
    let exempt = EndpointRegistration::prepare(&mut runtime, exempt, Read::<4>(None)).unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), verify);
    builder
        .endpoint(hold)
        .unwrap()
        .endpoint(read)
        .unwrap()
        .endpoint(protected)
        .unwrap()
        .endpoint(exempt)
        .unwrap();
    let router = builder.build().router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let service = router.clone();
    let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
    let client = reqwest::Client::builder().timeout(limit).build().unwrap();
    let request = client.get(format!("{url}/hold"));
    let first = tokio::spawn(request.send());
    tokio::time::timeout(limit, gate.entered.notified())
        .await
        .unwrap();

    // Poll the mounted service directly so dropping the waiter cancels its
    // exact future without depending on socket disconnect detection.
    let queued = || {
        Box::pin(
            router
                .clone()
                .oneshot(Request::get("/read").body(Body::empty()).unwrap()),
        )
    };
    let mut cancelled = queued();
    assert!(cancelled.as_mut().now_or_never().is_none());
    let overflow = client
        .get(format!("{url}/read"))
        .header("x-tenant", "untrusted")
        .bearer_auth("invalid")
        .send()
        .await
        .unwrap();
    assert_eq!(overflow.status(), 503);
    assert_eq!(
        overflow.json::<serde_json::Value>().await.unwrap()["status"],
        503
    );
    for (path, token, status) in [
        ("protected", "invalid", 401),
        ("protected", "forbidden", 403),
        ("read", "valid", 200),
        ("exempt", "invalid", 200),
    ] {
        assert_eq!(
            client
                .get(format!("{url}/{path}"))
                .bearer_auth(token)
                .send()
                .await
                .unwrap()
                .status(),
            status
        );
    }
    drop(cancelled);
    let mut replacement = queued();
    assert!(replacement.as_mut().now_or_never().is_none());
    gate.release.notify_one();
    assert_eq!(first.await.unwrap().unwrap().status(), 200);
    assert_eq!(replacement.await.unwrap().status(), 200);
    server.abort();
    let _ = server.await;
}
