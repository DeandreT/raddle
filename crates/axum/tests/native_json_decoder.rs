//! Selected JSON conversion through an actual mounted endpoint.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use futures_util::stream;
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Problem, RequestInput, ResponseKind,
};
use raddle_axum::{ApiError, Permission, Principal};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WireAmount {
    display_name: String,
    total_cents: String,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct Amount {
    display_name: String,
    total_cents: u64,
}

struct Convert {
    decoded: Arc<AtomicUsize>,
}

impl Endpoint for Convert {
    type Input = Option<Amount>;
    type Resource = Amount;
    type Error = Problem;

    async fn bind(&self, request: &mut RequestInput) -> Result<Self::Input, Problem> {
        request
            .json_with(|bytes| {
                self.decoded.fetch_add(1, Ordering::Relaxed);
                let invalid = || Problem::new(StatusCode::BAD_REQUEST);
                serde_json::from_slice::<Option<WireAmount>>(bytes)
                    .map_err(|_| invalid())?
                    .map(|wire| {
                        let cents = wire.total_cents.strip_suffix("¢").ok_or_else(invalid)?;
                        Ok(Amount {
                            display_name: wire.display_name,
                            total_cents: cents.parse().map_err(|_| invalid())?,
                        })
                    })
                    .transpose()
            })
            .await
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        amount: Self::Input,
    ) -> Result<EndpointOutput<Self::Resource>, Problem> {
        Ok(amount
            .map_or(EndpointResponse::Missing, EndpointResponse::Json)
            .into())
    }

    fn body_schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(WireAmount)).unwrap()
    }

    fn map_error(&self, problem: Problem) -> Problem {
        problem
    }
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    if headers
        .get("authorization")
        .is_some_and(|value| value == "Bearer fixture-reader")
    {
        Principal::try_new("account-a", "member", [Permission::Invoke])
    } else {
        Err(ApiError::unauthorized())
    }
}

#[tokio::test]
async fn selected_decoder_keeps_json_limits_and_optional_null_behavior_on_a_socket() {
    let decoded = Arc::new(AtomicUsize::new(0));
    let mut contract = EndpointContract::new(HttpMethod::Post, "/amount", "amount");
    contract.responses = vec![ResponseKind::Json, ResponseKind::Missing];
    contract.body = BodyMode::Json {
        optional: true,
        max_bytes: 96,
    };
    let mut runtime = RuntimeBuilder::default();
    let endpoint = EndpointRegistration::prepare(
        &mut runtime,
        contract,
        Convert {
            decoded: Arc::clone(&decoded),
        },
    )
    .unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(endpoint).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, api.build().router())
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let post = || {
        client
            .post(format!("{base}/amount"))
            .bearer_auth("fixture-reader")
    };
    let chunks = [
        Ok::<_, Infallible>(r#"{"displayName":"雪","#),
        Ok(r#""totalCents":"41¢"}"#),
    ];
    let response = post()
        .header("content-type", "application/json; charset=utf-8")
        .body(reqwest::Body::wrap_stream(stream::iter(chunks)))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"displayName":"雪","totalCents":41})
    );
    assert_eq!(decoded.load(Ordering::Relaxed), 1);

    let missing = post().send().await.unwrap();
    assert_eq!(missing.status(), 404);
    assert!(missing.bytes().await.unwrap().is_empty());
    assert_eq!(decoded.load(Ordering::Relaxed), 1);
    let null = post()
        .header("content-type", "application/json")
        .body("null")
        .send()
        .await
        .unwrap();
    assert_eq!(null.status(), 404);
    assert!(null.bytes().await.unwrap().is_empty());
    assert_eq!(decoded.load(Ordering::Relaxed), 2);
    let empty_stream = reqwest::Body::wrap_stream(stream::empty::<Result<&str, Infallible>>());
    assert_eq!(
        post()
            .header("content-type", "application/json")
            .body(empty_stream)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(
        post()
            .header("content-type", "text/plain")
            .body("x")
            .send()
            .await
            .unwrap()
            .status(),
        415
    );
    assert_eq!(
        post()
            .header("content-type", "application/json")
            .body("\"x\"".repeat(40))
            .send()
            .await
            .unwrap()
            .status(),
        413
    );
    assert_eq!(decoded.load(Ordering::Relaxed), 2);
    for body in [
        br#"{"displayName":"bad amount","totalCents":41}"#.to_vec(),
        b"{\"displayName\":\"\xff\",\"totalCents\":\"x\"}".to_vec(),
    ] {
        assert_eq!(
            post()
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
    }
    assert_eq!(decoded.load(Ordering::Relaxed), 4);
    let spec: Value = client
        .get(format!("{base}/openapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let operation = &spec["paths"]["/amount"]["post"];
    let schema_at = |reference: &Value| {
        let reference = reference.as_str().unwrap().strip_prefix('#').unwrap();
        spec.pointer(reference).unwrap()
    };
    let input = &operation["requestBody"]["content"]["application/json"]["schema"]["anyOf"][0];
    let output = &operation["responses"]["200"]["content"]["application/json"]["schema"];
    assert_eq!(
        schema_at(&input["$ref"])["properties"]["totalCents"]["type"],
        "string"
    );
    assert_eq!(
        schema_at(&output["$ref"])["properties"]["totalCents"]["type"],
        "integer"
    );

    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}
