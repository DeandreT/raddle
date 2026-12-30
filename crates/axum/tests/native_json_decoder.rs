//! Selected JSON conversion through an actual mounted endpoint.
#![allow(clippy::unwrap_used)]

#[path = "native_json_decoder/json_patch.rs"]
mod json_patch;

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use futures_util::stream;
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Problem, RequestInput, ResourceWriter,
    ResponseKind,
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

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct Amount {
    display_name: String,
    total_cents: u64,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum Currency {
    Usd,
}

#[derive(Serialize, JsonSchema)]
struct DisplayAmount {
    label: String,
    display_total: String,
    currency: Currency,
    #[serde(skip_serializing_if = "Option::is_none")]
    memo: Option<String>,
}

const DISPLAY: &str = "application/vnd.raddle.display-amount+json";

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

    fn writers(&self) -> Vec<ResourceWriter<Self::Resource>> {
        vec![ResourceWriter {
            media_type: DISPLAY,
            write: |amount| {
                serde_json::to_vec(&DisplayAmount {
                    label: amount.display_name.clone(),
                    display_total: format!("{}¢", amount.total_cents),
                    currency: Currency::Usd,
                    memo: None,
                })
                .map_err(|_| Problem::new(StatusCode::INTERNAL_SERVER_ERROR))
            },
        }]
    }

    fn writer_schema(&self, media_type: &str) -> Option<Value> {
        (media_type == DISPLAY)
            .then(|| serde_json::to_value(schemars::schema_for!(DisplayAmount)).unwrap())
    }
}

#[tokio::test]
async fn endpoint_json_override_keeps_its_request_writer_and_fallback_schemas_distinct() {
    let decoded = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::default();
    let contract = |path, name| {
        let mut contract = EndpointContract::new(HttpMethod::Post, path, name);
        contract.body = BodyMode::Json {
            optional: false,
            max_bytes: 256,
        };
        contract
    };
    let custom = EndpointRegistration::prepare(
        &mut runtime,
        contract("/custom", "custom"),
        Convert {
            decoded: decoded.clone(),
        },
    )
    .unwrap();
    let ordinary = EndpointRegistration::prepare(
        &mut runtime,
        contract("/ordinary", "ordinary"),
        StandardAmount::<0>,
    )
    .unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(custom).unwrap().endpoint(ordinary).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, api.build().router())
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();
    let ordinary_input = json!({"displayName":"Snow","totalCents":41});
    let custom_input = json!({"displayName":"Snow","totalCents":"41¢"});
    let post = |path, accept, body: &Value| {
        client
            .post(format!("{base}{path}"))
            .bearer_auth("fixture-reader")
            .header("accept", accept)
            .json(body)
            .send()
    };
    let selected = post("/custom", DISPLAY, &custom_input)
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(selected.headers()["content-type"], DISPLAY);
    let display = selected.json::<Value>().await.unwrap();
    assert_eq!(
        display,
        json!({"label":"Snow","display_total":"41¢","currency":"usd"})
    );
    for (path, input) in [("/ordinary", &ordinary_input), ("/custom", &custom_input)] {
        let standard = post(path, "application/json", input)
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert_eq!(standard.headers()["content-type"], "application/json");
        assert_eq!(standard.json::<Value>().await.unwrap(), ordinary_input);
    }
    assert_eq!(
        post("/ordinary", DISPLAY, &custom_input)
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(
        post("/custom", DISPLAY, &ordinary_input)
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(decoded.load(Ordering::Relaxed), 3);

    let spec: Value = client
        .get(format!("{base}/openapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let custom = &spec["paths"]["/custom"]["post"];
    let ordinary = &spec["paths"]["/ordinary"]["post"];
    let component = |schema: &Value| {
        spec.pointer(schema["$ref"].as_str().unwrap().strip_prefix('#').unwrap())
            .unwrap()
    };
    let writer = component(&custom["responses"]["200"]["content"][DISPLAY]["schema"]);
    let currency = component(&writer["properties"]["currency"]);
    assert_eq!(currency["enum"], json!(["usd"]));
    assert_eq!(writer["properties"]["display_total"]["type"], "string");
    assert!(writer["properties"]["totalCents"].is_null());
    for (operation, kind) in [(custom, "string"), (ordinary, "integer")] {
        let request = component(&operation["requestBody"]["content"]["application/json"]["schema"]);
        assert_eq!(request["properties"]["totalCents"]["type"], kind);
        let response =
            component(&operation["responses"]["200"]["content"]["application/json"]["schema"]);
        assert_eq!(response["properties"]["totalCents"]["type"], "integer");
    }
    assert!(ordinary["responses"]["200"]["content"][DISPLAY].is_null());
    stop.send(()).unwrap();
    server.await.unwrap();
}

struct CountJson<const OPTIONAL: bool, const USE_422: bool>(Arc<AtomicUsize>);

impl<const OPTIONAL: bool, const USE_422: bool> Endpoint for CountJson<OPTIONAL, USE_422> {
    type Input = Option<u32>;
    type Resource = u32;
    type Error = Infallible;

    async fn bind(&self, request: &mut RequestInput) -> Result<Self::Input, Problem> {
        if USE_422 && !OPTIONAL {
            // Even a decoder that could accept null must respect a required body.
            Ok(request.json_or_422::<Option<u32>>().await?.flatten())
        } else if USE_422 {
            request.json_or_422().await
        } else {
            request.json().await
        }
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        value: Self::Input,
    ) -> Result<EndpointOutput<u32>, Infallible> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(EndpointResponse::Json(value.unwrap_or_default()).into())
    }
}

#[tokio::test]
async fn selected_json_failures_stop_before_effects_and_recover_on_the_same_router() {
    let effects = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::default();
    let contract = |path, name, optional| {
        let mut contract = EndpointContract::new(HttpMethod::Post, path, name);
        contract.body = BodyMode::Json {
            optional,
            max_bytes: 32,
        };
        contract
    };
    let required = EndpointRegistration::prepare(
        &mut runtime,
        contract("/required", "required", false),
        CountJson::<false, true>(effects.clone()),
    )
    .unwrap();
    let optional = EndpointRegistration::prepare(
        &mut runtime,
        contract("/optional", "optional", true),
        CountJson::<true, true>(effects.clone()),
    )
    .unwrap();
    let legacy = EndpointRegistration::prepare(
        &mut runtime,
        contract("/legacy", "legacy", false),
        CountJson::<false, false>(effects.clone()),
    )
    .unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(required)
        .unwrap()
        .endpoint(optional)
        .unwrap()
        .endpoint(legacy)
        .unwrap();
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
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();
    let post = |path: &str, media: &'static str| {
        client
            .post(format!("{base}/{path}"))
            .bearer_auth("fixture-reader")
            .header("content-type", media)
    };
    const JSON: &str = "application/json";
    for (path, media, body, status) in [
        ("required", JSON, "{not-json", 422),
        ("required", JSON, "\"private\"", 422),
        ("required", JSON, "", 422),
        ("required", JSON, "null", 422),
        ("optional", JSON, " ", 422),
        ("optional", JSON, "{not-json", 422),
        ("legacy", JSON, "{not-json", 400),
        ("legacy", JSON, "null", 400),
        ("required", "application/jsonp", "42", 415),
        ("required", JSON, "123456789012345678901234567890123", 413),
    ] {
        let response = post(path, media).body(body).send().await.unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(
            response.headers()["content-type"],
            "application/problem+json"
        );
        let problem = response.json::<Value>().await.unwrap();
        assert_eq!(problem["status"], status);
        assert!(!problem.to_string().contains("private"));
        if status == 422 {
            assert_eq!(problem["type"], "https://httpstatuses.com/422");
            let title = if body == "null" {
                "Request body is required"
            } else {
                "Invalid JSON format"
            };
            assert_eq!(problem["title"], title);
        }
    }
    let empty = reqwest::Body::wrap_stream(stream::empty::<Result<&str, Infallible>>());
    let response = post("optional", JSON).body(empty).send().await.unwrap();
    assert_eq!(response.status(), 422);
    assert_eq!(response.json::<Value>().await.unwrap()["status"], 422);
    assert_eq!(effects.load(Ordering::SeqCst), 0);

    for (path, body, expected) in [
        ("required", "42", 42),
        ("optional", "", 0),
        ("optional", "null", 0),
        ("optional", "43", 43),
        ("legacy", "44", 44),
    ] {
        let response = post(path, JSON).body(body).send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.json::<Value>().await.unwrap(), expected);
    }
    assert_eq!(effects.load(Ordering::SeqCst), 5);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

struct StandardAmount<const N: u8>;

impl<const N: u8> Endpoint for StandardAmount<N> {
    type Input = Amount;
    type Resource = Amount;
    type Error = Infallible;

    async fn bind(&self, request: &mut RequestInput) -> Result<Amount, Problem> {
        request
            .json()
            .await?
            .ok_or_else(|| Problem::invalid("body"))
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        amount: Amount,
    ) -> Result<EndpointOutput<Amount>, Infallible> {
        Ok(EndpointResponse::Json(amount).into())
    }

    fn body_schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(Amount)).unwrap()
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

#[tokio::test]
async fn media_selects_exact_route_before_endpoint_selected_decoder() {
    const JSON: &str = "application/json";
    const VENDOR: &str = "application/vnd.example.amount+json";
    let decoded = Arc::new(AtomicUsize::new(0));
    let contract = |name, media: &str| {
        let mut contract = EndpointContract::new(HttpMethod::Post, "/amount", name);
        contract.responses = vec![ResponseKind::Json];
        contract.body = BodyMode::Json {
            optional: false,
            max_bytes: 96,
        };
        contract.accepts = Some(media.into());
        contract
    };
    let mut runtime = RuntimeBuilder::default();
    let standard = EndpointRegistration::prepare(
        &mut runtime,
        contract("standard", JSON),
        StandardAmount::<0>,
    )
    .unwrap();
    let vendor = EndpointRegistration::prepare(
        &mut runtime,
        contract("vendor", VENDOR),
        Convert {
            decoded: Arc::clone(&decoded),
        },
    )
    .unwrap();
    let duplicate = EndpointRegistration::prepare(
        &mut runtime,
        contract("duplicate-vendor", VENDOR),
        StandardAmount::<1>,
    )
    .unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), authenticate);
    builder
        .endpoint(standard)
        .unwrap()
        .endpoint(vendor)
        .unwrap();
    let Err(problem) = builder.endpoint(duplicate) else {
        panic!("duplicate media registration was accepted");
    };
    assert_eq!(problem.status, 400);
    assert!(
        problem
            .errors
            .contains_key("ambiguous route/method/media/version")
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, builder.build().router())
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let post = |media: Option<&str>, body: &'static str| {
        let request = client
            .post(format!("{base}/amount"))
            .bearer_auth("fixture-reader")
            .body(body);
        match media {
            Some(media) => request.header("content-type", media),
            None => request,
        }
    };
    let standard_body = r#"{"displayName":"amount","totalCents":41}"#;
    let vendor_body = r#"{"displayName":"amount","totalCents":"41¢"}"#;
    for media in [None, Some("*/*"), Some("application/other+json")] {
        let response = post(media, vendor_body).send().await.unwrap();
        assert_eq!(response.status(), 415, "{media:?}");
    }
    let response = post(Some("application/json; charset=utf-8"), standard_body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"displayName":"amount","totalCents":41})
    );
    assert_eq!(
        post(Some(JSON), vendor_body).send().await.unwrap().status(),
        400
    );
    assert_eq!(decoded.load(Ordering::Relaxed), 0);

    let response = post(
        Some("application/vnd.example.amount+json; charset=utf-8"),
        vendor_body,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"displayName":"amount","totalCents":41})
    );
    assert_eq!(decoded.load(Ordering::Relaxed), 1);
    assert_eq!(
        post(Some(VENDOR), standard_body)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(decoded.load(Ordering::Relaxed), 2);

    let spec = client
        .get(format!("{base}/openapi.json"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let content = spec["paths"]["/amount"]["post"]["requestBody"]["content"]
        .as_object()
        .unwrap();
    assert_eq!(content.len(), 2);
    for (media, expected) in [(JSON, "integer"), (VENDOR, "string")] {
        let reference = content[media]["schema"]["$ref"].as_str().unwrap();
        let schema = spec.pointer(reference.strip_prefix('#').unwrap()).unwrap();
        assert_eq!(schema["properties"]["totalCents"]["type"], expected);
    }

    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}
