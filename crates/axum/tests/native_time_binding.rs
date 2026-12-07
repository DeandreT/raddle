//! Application-supplied clock values do not shadow explicit date parameters.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::HeaderMap;
use chrono::{DateTime, Utc};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BindingPolicy, Endpoint, EndpointContext, EndpointContract, EndpointOutput,
    EndpointRegistration, EndpointResponse, HttpMethod, NativeApiBuilder, Parameter,
    ParameterSource, Problem, RequestInput,
};
use raddle_axum::{ApiError, Permission, Principal};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::oneshot;

#[derive(Deserialize, Serialize, JsonSchema)]
struct Range {
    now: DateTime<Utc>,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
}

struct Timeline<const EXPLICIT: bool>(Arc<Mutex<DateTime<Utc>>>);

impl<const EXPLICIT: bool> Endpoint for Timeline<EXPLICIT> {
    type Input = Range;
    type Resource = Range;
    type Error = Infallible;

    async fn bind(&self, request: &mut RequestInput) -> Result<Range, Problem> {
        let parameters = &request.parameters;
        let now = if EXPLICIT {
            parameters.required_path("now")?
        } else {
            *self.0.lock().unwrap()
        };
        Ok(Range {
            now,
            from: parameters.query_optional("from", None)?,
            to: parameters.query_optional("to", None)?,
        })
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        input: Range,
    ) -> Result<EndpointOutput<Range>, Infallible> {
        Ok(EndpointResponse::Json(input).into())
    }
}

fn timeline(path: &str, name: &str) -> EndpointContract {
    let mut contract = EndpointContract::new(HttpMethod::Get, path, name);
    contract.query_policy = BindingPolicy::Strict;
    contract.parameters = vec![
        Parameter::typed::<Option<DateTime<Utc>>>("from", ParameterSource::Query, false),
        Parameter::typed::<Option<DateTime<Utc>>>("to", ParameterSource::Query, false),
    ];
    contract
}

#[tokio::test]
async fn application_clock_and_explicit_timestamp_sources_keep_separate_precedence() {
    let initial = "2026-01-01T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
    let clock = Arc::new(Mutex::new(initial));
    let mut runtime = RuntimeBuilder::default();
    let supplied = EndpointRegistration::prepare(
        &mut runtime,
        timeline("/supplied", "supplied"),
        Timeline::<false>(Arc::clone(&clock)),
    )
    .unwrap();
    let mut explicit = timeline("/explicit/{now}", "explicit");
    explicit.parameters.push(Parameter::typed::<DateTime<Utc>>(
        "now",
        ParameterSource::Path,
        true,
    ));
    let explicit =
        EndpointRegistration::prepare(&mut runtime, explicit, Timeline::<true>(Arc::clone(&clock)))
            .unwrap();
    let mut api = NativeApiBuilder::new(
        runtime.build(),
        |_: &HeaderMap| -> Result<Principal, ApiError> {
            Principal::try_new("tenant", "operator", [Permission::Invoke])
        },
    );
    api.endpoint(supplied).unwrap().endpoint(explicit).unwrap();
    let api = api.build();
    let spec = api.specification();
    let parameters = |path: &str| spec["paths"][path]["get"]["parameters"].as_array().unwrap();
    assert!(
        parameters("/supplied")
            .iter()
            .all(|parameter| parameter["name"] != "now")
    );
    let explicit_now = parameters("/explicit/{now}")
        .iter()
        .find(|parameter| parameter["name"] == "now")
        .unwrap();
    assert_eq!(explicit_now["in"], "path");
    assert_eq!(explicit_now["required"], true);
    let reference = explicit_now["schema"]["$ref"]
        .as_str()
        .unwrap()
        .strip_prefix('#')
        .unwrap();
    assert_eq!(spec.pointer(reference).unwrap()["format"], "date-time");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel();
    let router = api.router();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();
    let get = |path: &str| client.get(format!("{base}{path}"));
    let range: Range = get("/supplied?now=bogus&from=2020-01-01T00:00:00Z&to=2020-12-31T00:00:00Z")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(range.now, initial);
    assert_eq!(range.from.unwrap().date_naive().to_string(), "2020-01-01");
    assert_eq!(range.to.unwrap().date_naive().to_string(), "2020-12-31");
    let next = initial + chrono::TimeDelta::minutes(7);
    *clock.lock().unwrap() = next;
    let range: Range = get("/supplied")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(range.now, next);
    assert!(range.from.is_none() && range.to.is_none());
    let explicit: Range = get("/explicit/2020-06-01T00%3A00%3A00Z")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(explicit.now.date_naive().to_string(), "2020-06-01");
    assert_eq!(get("/explicit/bad").send().await.unwrap().status(), 404);
    let invalid = get("/supplied?from=bad").send().await.unwrap();
    assert_eq!(invalid.status(), 400);
    assert!(invalid.json::<Value>().await.unwrap()["errors"]["from"].is_array());
    stop.send(()).unwrap();
    server.await.unwrap();
}
