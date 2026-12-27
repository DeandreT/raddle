//! Mounted POSTs over independent SQLite opens and loopback HTTP connections.
#![cfg(feature = "sqlite-replay")]
#![allow(clippy::unwrap_used)]

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use chrono::{TimeDelta, Utc};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, HttpReplayCapability, NativeApiBuilder, Problem, RequestInput,
    ResponseKind, SqliteReplayPolicy,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_sqlite::Store;
use serde_json::{Value, json};
use tokio::sync::Notify;
use uuid::Uuid;

const BODY: &str = r#"{"item":"café 東京"}"#;

#[derive(Default)]
struct Gate {
    entered: Notify,
    resume: Notify,
}

struct Create {
    gate: Option<Arc<Gate>>,
    effects: Arc<AtomicUsize>,
    fail: bool,
}

impl Endpoint for Create {
    type Input = Value;
    type Resource = Value;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<Value, Problem> {
        input.json().await?.ok_or_else(|| Problem::invalid("body"))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        input: Value,
    ) -> Result<EndpointOutput<Value>, Problem> {
        assert!(context.scope().is_err());
        if let Some(gate) = &self.gate {
            gate.entered.notify_one();
            gate.resume.notified().await;
        }
        if self.fail {
            return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE));
        }
        let id = Uuid::new_v4();
        self.effects.fetch_add(1, Ordering::SeqCst);
        Ok(EndpointResponse::Created {
            resource: Some(json!({"id":id, "item":input["item"]})),
            location: format!("/orders/{id}"),
        }
        .into())
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }
}

struct Site {
    url: String,
    store: Store,
    task: tokio::task::JoinHandle<()>,
}

impl Site {
    async fn open(
        path: &Path,
        effects: &Arc<AtomicUsize>,
        gate: Option<Arc<Gate>>,
        fail: bool,
    ) -> Self {
        let store = Store::open(path).await.unwrap();
        let mut contract = EndpointContract::new(HttpMethod::Post, "/orders", "create-order");
        contract.body = BodyMode::Json {
            optional: false,
            max_bytes: 4096,
        };
        contract.responses = vec![ResponseKind::Created];
        contract.sqlite_replay = Some(SqliteReplayPolicy {
            store: store.enable_response_claims().await.unwrap(),
            ttl: Duration::from_secs(60),
        });
        let mut runtime = RuntimeBuilder::default();
        let registration = EndpointRegistration::prepare(
            &mut runtime,
            contract,
            Create {
                gate,
                effects: effects.clone(),
                fail,
            },
        )
        .unwrap();
        let mut builder = NativeApiBuilder::new(runtime.build(), |headers: &HeaderMap| {
            if headers
                .get("authorization")
                .is_some_and(|v| v == "Bearer alice")
            {
                Principal::try_new("north", "alice", [Permission::Invoke])
            } else {
                Err(ApiError::unauthorized())
            }
        });
        builder.endpoint(registration).unwrap();
        assert_eq!(
            builder.endpoint_descriptors().next().unwrap().replay,
            Some(HttpReplayCapability::SeparateClaim)
        );
        let api = builder.build();
        let parameters = api.specification()["paths"]["/orders"]["post"]["parameters"]
            .as_array()
            .unwrap();
        assert!(parameters.iter().any(|p| {
            p["name"] == "Idempotency-Key" && p["in"] == "header" && p["required"] == true
        }));
        let router = api.router();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/orders", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { url, store, task }
    }

    async fn close(self) {
        self.task.abort();
        assert!(self.task.await.unwrap_err().is_cancelled());
        self.store.close().await;
    }

    fn post(&self, body: &'static str) -> tokio::task::JoinHandle<reqwest::Response> {
        self.post_with_keys(body, &["same-order"])
    }

    fn post_with_keys(
        &self,
        body: &'static str,
        keys: &[&str],
    ) -> tokio::task::JoinHandle<reqwest::Response> {
        let mut request = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(&self.url)
            .bearer_auth("alice")
            .header("content-type", "application/json")
            .timeout(Duration::from_secs(15))
            .body(body);
        for key in keys {
            request = request.header("idempotency-key", *key);
        }
        tokio::spawn(async move { request.send().await.unwrap() })
    }
}

async fn entered(gate: &Gate) {
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .unwrap();
}

#[tokio::test]
async fn handler_error_releases_the_key_for_an_identical_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.sqlite");
    let effects = Arc::new(AtomicUsize::new(0));
    let failing = Site::open(&path, &effects, None, true).await;
    let healthy = Site::open(&path, &effects, None, false).await;
    for keys in [&[][..], &["same-order", "same-order"][..]] {
        let refused = healthy.post_with_keys(BODY, keys).await.unwrap();
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    }
    let failure = failing.post(BODY).await.unwrap();
    assert_eq!(failure.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(effects.load(Ordering::SeqCst), 0);

    // Both stores stay open; no expiry or cleanup frees the failed attempt.
    let created = healthy.post(BODY).await.unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let replay = failing.post(BODY).await.unwrap();
    assert_eq!(replay.status(), StatusCode::CREATED);
    assert_eq!(replay.headers()["location"], created.headers()["location"]);
    assert_eq!(
        replay.bytes().await.unwrap(),
        created.bytes().await.unwrap()
    );
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    healthy.close().await;
    failing.close().await;
}

#[tokio::test]
async fn racing_posts_then_reopen_replay_exactly_one_effect() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.sqlite");
    let effects = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Gate::default());
    let a = Site::open(&path, &effects, Some(gate.clone()), false).await;
    let b = Site::open(&path, &effects, None, false).await;
    let first = a.post(BODY);
    entered(&gate).await;
    assert_eq!(b.post(BODY).await.unwrap().status(), StatusCode::CONFLICT);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    gate.resume.notify_one();
    let response = first.await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let location = response.headers()["location"].clone();
    let bytes = response.bytes().await.unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["item"], "café 東京");
    assert_eq!(
        location.to_str().unwrap(),
        format!("/orders/{}", value["id"].as_str().unwrap())
    );
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    a.close().await;
    b.close().await;

    let reopened = Site::open(&path, &effects, None, false).await;
    let replay = reopened.post(BODY).await.unwrap();
    assert_eq!(replay.status(), StatusCode::CREATED);
    assert_eq!(replay.headers()["location"], location);
    assert_eq!(replay.bytes().await.unwrap(), bytes);
    let changed = reopened.post(r#"{"item": "café 東京"}"#).await.unwrap();
    assert_eq!(changed.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    reopened.close().await;
}

#[tokio::test]
async fn reaped_handler_cannot_answer_or_release_a_live_successor() {
    for fail in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.sqlite");
        let effects = Arc::new(AtomicUsize::new(0));
        let old = Arc::new(Gate::default());
        let new = Arc::new(Gate::default());
        let a = Site::open(&path, &effects, Some(old.clone()), fail).await;
        let b = Site::open(&path, &effects, Some(new.clone()), false).await;
        let claims = b.store.enable_response_claims().await.unwrap();
        let stale = a.post(BODY);
        entered(&old).await;
        assert_eq!(
            claims
                .delete_expired(Utc::now() + TimeDelta::minutes(2), 1)
                .await
                .unwrap(),
            1
        );
        let successor = b.post(BODY);
        entered(&new).await;
        old.resume.notify_one();
        assert_eq!(stale.await.unwrap().status(), StatusCode::CONFLICT);
        new.resume.notify_one();
        let created = successor.await.unwrap();
        assert_eq!(created.status(), StatusCode::CREATED);
        let replay = a.post(BODY).await.unwrap();
        assert_eq!(replay.status(), StatusCode::CREATED);
        assert_eq!(
            replay.bytes().await.unwrap(),
            created.bytes().await.unwrap()
        );
        a.close().await;
        b.close().await;
    }
}
