//! Socket checks for runtime liveness and application-sampled listener readiness.
#![allow(clippy::unwrap_used)]

use std::num::NonZeroU16;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::HeaderMap;
use raddle::RuntimeBuilder;
use raddle_axum::{ApiBuilder, ApiError, ListenerHealth, ListenerState, Permission, Principal};
use serde_json::{Value, json};

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    match headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer inspector") => {
            Principal::try_new("tenant", "inspector", [Permission::Inspect])
        }
        Some("Bearer caller") => Principal::try_new("tenant", "caller", [Permission::Invoke]),
        _ => Err(ApiError::unauthorized()),
    }
}

#[tokio::test]
async fn runtime_and_local_listener_checks_have_independent_wire_results() {
    let runtime = RuntimeBuilder::default().build();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let uri = format!("http://{addr}/");
    let listener_health = |state| ListenerHealth::new(&uri, state).unwrap();
    let stopped = ListenerHealth::new("tcp://127.0.0.1:1", ListenerState::Stopped).unwrap();
    let observed = Arc::new(Mutex::new(vec![listener_health(ListenerState::Accepting)]));
    let sample = observed.clone();
    let filter = observed.clone();
    let mut builder = ApiBuilder::new(runtime.clone(), authenticate);
    builder
        .runtime_health("/health", move || sample.lock().unwrap().clone())
        .unwrap();
    builder
        .runtime_health("/other", move || {
            filter
                .lock()
                .unwrap()
                .iter()
                .filter(|entry| entry.uri().starts_with("amqps://"))
                .cloned()
                .collect()
        })
        .unwrap();
    assert!(builder.runtime_health("/health", Vec::new).is_err());
    assert!(
        ListenerHealth::new("amqp://user:pass@localhost/name", ListenerState::Accepting).is_err()
    );
    assert!(
        ListenerHealth::new("https://localhost/?token=secret", ListenerState::Accepting).is_err()
    );

    let api = builder.build();
    assert_eq!(
        api.specification()["paths"]["/health/live"]["get"]["tags"],
        json!(["liveness"])
    );
    assert_eq!(
        api.specification()["paths"]["/health/ready"]["get"]["tags"],
        json!(["readiness"])
    );
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, api.router())
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let request = |path: &str| client.get(format!("http://{addr}{path}"));
    assert_eq!(request("/health/ready").send().await.unwrap().status(), 401);
    assert_eq!(
        request("/health/live")
            .bearer_auth("caller")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let check = |path: &str| {
        let request = request(path).bearer_auth("inspector");
        async move {
            let response = request.send().await.unwrap();
            (
                response.status().as_u16(),
                response.json::<Value>().await.unwrap(),
            )
        }
    };

    let (status, body) = check("/health/ready").await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({"status":"healthy","runtime_open":true,
        "listeners":[{"uri":uri,"state":"accepting","in_flight_limit":null}]})
    );
    *observed.lock().unwrap() =
        vec![listener_health(ListenerState::Accepting).with_in_flight_limit(NonZeroU16::new(17))];
    assert_eq!(
        check("/health/ready").await.1["listeners"][0]["in_flight_limit"],
        17
    );
    *observed.lock().unwrap() = vec![listener_health(ListenerState::Accepting), stopped.clone()];
    assert_eq!(check("/health/ready").await.1["status"], "healthy");
    for state in [
        ListenerState::TooBusy,
        ListenerState::GloballyLatched,
        ListenerState::Unknown,
    ] {
        *observed.lock().unwrap() = vec![listener_health(state), stopped.clone()];
        let (status, body) = check("/health/ready").await;
        assert_eq!(status, 200);
        assert_eq!(body["status"], "degraded");
    }
    assert_eq!(
        check("/other/ready").await,
        (
            200,
            json!({"runtime_open":true,"status":"healthy","listeners":[]})
        )
    );
    *observed.lock().unwrap() = vec![stopped];
    assert_eq!(check("/health/ready").await.0, 503);
    assert_eq!(check("/health/live").await, (200, json!({"live":true})));
    runtime.close();
    assert_eq!(check("/health/live").await, (503, json!({"live":false})));
    assert_eq!(
        check("/other/ready").await,
        (
            503,
            json!({"runtime_open":false,"status":"unhealthy","listeners":[]})
        )
    );
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
}
