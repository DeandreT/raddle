//! The mounted native binder distinguishes empty, omitted and malformed values.
#![allow(clippy::unwrap_used)]

#[path = "native_binding_policies/collections.rs"]
mod collections;

use std::convert::Infallible;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode, header};
use chrono::NaiveDate;
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BindingPolicy, Endpoint, EndpointContext, EndpointContract, EndpointOutput,
    EndpointRegistration, EndpointResponse, HttpMethod, NativeApiBuilder, Parameter,
    ParameterSource, Problem, RequestInput,
};
use raddle_axum::{ApiError, Permission, Principal};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::{Layer, Registry};
use uuid::Uuid;

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
struct Shipment(Uuid);

impl FromStr for Shipment {
    type Err = uuid::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
struct Count(u32);

impl FromStr for Count {
    type Err = std::num::ParseIntError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
enum Sort {
    Name,
    Date,
}

impl FromStr for Sort {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.eq_ignore_ascii_case("Name") {
            Ok(Self::Name)
        } else if value.eq_ignore_ascii_case("Date") {
            Ok(Self::Date)
        } else {
            Err(())
        }
    }
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
struct Bound {
    shipment: Option<Shipment>,
    start: Option<NaiveDate>,
    sort: Sort,
    counts: Option<Vec<Count>>,
    labels: Vec<String>,
    tier: Sort,
    token: Option<Uuid>,
    note: String,
    subject: String,
}

struct Probe<const N: u8>(Arc<AtomicUsize>);

impl<const N: u8> Endpoint for Probe<N> {
    type Input = Bound;
    type Resource = Bound;
    type Error = Infallible;

    async fn before_bind(&self, input: &mut RequestInput) -> Result<(), Problem> {
        let _: Sort = input.parameters.header("x-Tier", Sort::Date)?;
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn bind(&self, input: &mut RequestInput) -> Result<Bound, Problem> {
        let p = &input.parameters;
        Ok(Bound {
            shipment: p.path("Shipment")?,
            start: p.query_optional("start-date", None)?,
            sort: p.query("sort.by", Sort::Date)?,
            counts: p.query_optional_many("counts[]", Some(vec![Count(7)]))?,
            labels: p.query_many("labels")?,
            tier: p.header("x-tier", Sort::Date)?,
            token: p.header_optional("x-token", None)?,
            note: p.header("x-note", "default".to_owned())?,
            subject: String::new(),
        })
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        mut bound: Bound,
    ) -> Result<EndpointOutput<Bound>, Infallible> {
        bound.subject = context.principal().unwrap().subject().to_owned();
        Ok(EndpointResponse::Json(bound).into())
    }
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    if headers
        .get(header::AUTHORIZATION)
        .is_some_and(|v| v == "Bearer fixture")
    {
        Principal::try_new("authenticated-tenant", "verified", [Permission::Invoke])
    } else {
        Err(ApiError::unauthorized())
    }
}

fn contract(name: &str, policy: BindingPolicy) -> EndpointContract {
    use ParameterSource::{Header, Path, Query};

    let mut contract =
        EndpointContract::new(HttpMethod::Get, &format!("/{name}/{{Shipment?}}"), name);
    contract.query_policy = policy;
    contract.header_policy = policy;
    contract.parameters = vec![
        Parameter::typed::<Shipment>("Shipment", Path, false),
        Parameter::typed::<Option<NaiveDate>>("start-date", Query, false),
        Parameter::typed::<Sort>("sort.by", Query, false).default("Date"),
        Parameter::typed::<Option<Vec<Count>>>("counts[]", Query, false).default(json!([7])),
        Parameter::typed::<Vec<String>>("labels", Query, false),
        Parameter::typed::<Sort>("x-tier", Header, false).default("Date"),
        Parameter::typed::<Option<Uuid>>("x-token", Header, false),
        Parameter::typed::<String>("x-note", Header, false).default("default"),
        Parameter::typed::<String>("x-tag", Header, true),
    ];
    contract
}

struct Warnings(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> Layer<S> for Warnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let metadata = event.metadata();
        if metadata.target() == "raddle_axum::native::query_binding"
            && *metadata.level() == tracing::Level::WARN
        {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

async fn problem(response: reqwest::Response, name: &str) {
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/problem+json"
    );
    let problem = response.json::<Value>().await.unwrap();
    assert!(
        problem["errors"][name].is_array(),
        "expected error for {name}: {problem}"
    );
}

fn resolve<'a>(document: &'a Value, schema: &'a Value) -> &'a Value {
    schema["$ref"].as_str().map_or(schema, |reference| {
        document
            .pointer(reference.strip_prefix('#').unwrap())
            .unwrap()
    })
}

fn parameter<'a>(document: &'a Value, operation: &'a Value, name: &str) -> (bool, &'a Value) {
    let parameter = operation["parameters"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["name"] == name)
        .unwrap();
    (
        parameter["required"].as_bool().unwrap(),
        resolve(document, &parameter["schema"]),
    )
}

#[tokio::test]
async fn mounted_types_retain_defaults_reject_nonempty_malformed_values_and_match_openapi() {
    let logs = Arc::new(AtomicUsize::new(0));
    let subscriber = Registry::default().with(Warnings(Arc::clone(&logs)));
    let _guard = tracing::subscriber::set_default(subscriber);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::default();
    let strict = EndpointRegistration::prepare(
        &mut runtime,
        contract("strict", BindingPolicy::Strict),
        Probe::<0>(Arc::clone(&calls)),
    )
    .unwrap();
    let lenient = EndpointRegistration::prepare(
        &mut runtime,
        contract("lenient", BindingPolicy::Lenient),
        Probe::<1>(Arc::clone(&calls)),
    )
    .unwrap();
    let extra = EndpointRegistration::prepare(
        &mut runtime,
        contract("another", BindingPolicy::Lenient),
        Probe::<2>(Arc::clone(&calls)),
    )
    .unwrap();
    assert_eq!(logs.load(Ordering::Relaxed), 0);
    let mut builder = NativeApiBuilder::new(runtime.build(), authenticate);
    builder
        .endpoint(strict)
        .unwrap()
        .endpoint(lenient)
        .unwrap()
        .endpoint(extra)
        .unwrap();
    let api = builder.build();
    assert_eq!(logs.load(Ordering::Relaxed), 1);
    let mut control_runtime = RuntimeBuilder::default();
    let strict_only = EndpointRegistration::prepare(
        &mut control_runtime,
        contract("strict-control", BindingPolicy::Strict),
        Probe::<0>(Arc::clone(&calls)),
    )
    .unwrap();
    let mut raw = contract("raw-control", BindingPolicy::Lenient);
    raw.parameters
        .retain(|p| p.source != ParameterSource::Query || p.name == "labels");
    let raw =
        EndpointRegistration::prepare(&mut control_runtime, raw, Probe::<1>(Arc::clone(&calls)))
            .unwrap();
    let mut control = NativeApiBuilder::new(control_runtime.build(), authenticate);
    control
        .endpoint(strict_only)
        .unwrap()
        .endpoint(raw)
        .unwrap();
    drop(control.build());
    assert_eq!(logs.load(Ordering::Relaxed), 1);

    let spec = api.specification().clone();
    let operation = &spec["paths"]["/strict/{Shipment}"]["get"];
    let (required, schema) = parameter(&spec, operation, "Shipment");
    assert!(required);
    assert_eq!(schema["format"], "uuid");
    assert!(
        spec["paths"]["/strict"]["get"]["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .all(|param| param["name"] != "Shipment")
    );
    let (required, schema) = parameter(&spec, operation, "start-date");
    assert!(!required);
    assert_eq!(schema["format"], "date");
    assert_eq!(schema["type"], json!(["string", "null"]));
    let (required, schema) = parameter(&spec, operation, "counts[]");
    assert!(!required);
    assert_eq!(schema["type"], json!(["array", "null"]));
    assert_eq!(schema["default"], json!([7]));
    assert_eq!(resolve(&spec, &schema["items"])["type"], "integer");
    let (required, schema) = parameter(&spec, operation, "x-tier");
    assert!(!required);
    assert_eq!(schema["enum"], json!(["Name", "Date"]));
    assert_eq!(schema["default"], "Date");
    assert_eq!(parameter(&spec, operation, "x-token").1["format"], "uuid");
    assert!(parameter(&spec, operation, "x-tag").0);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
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
    let get = |path: &str| {
        client
            .get(format!("{url}{path}"))
            .bearer_auth("fixture")
            .header("x-tag", "yes")
    };
    problem(
        client
            .get(format!("{url}/strict"))
            .bearer_auth("fixture")
            .send()
            .await
            .unwrap(),
        "x-tag",
    )
    .await;
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let response = get("/strict")
        .header("X-TIER", "invalid")
        .send()
        .await
        .unwrap();
    problem(response, "x-Tier").await;
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    problem(
        get("/strict")
            .header("x-tier", "Name")
            .header("x-tier", "Date")
            .send()
            .await
            .unwrap(),
        "x-Tier",
    )
    .await;
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(
        client
            .get(format!("{url}/strict"))
            .header("x-tag", "yes")
            .header("x-subject", "forged")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    let empty: Bound = get("/strict?start-date=&sort.by=&counts[]=&labels=&labels=two")
        .header("x-tier", "")
        .header("x-token", "")
        .header("x-note", "")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(empty.start, None);
    assert_eq!(empty.sort, Sort::Date);
    assert_eq!(empty.counts, Some(vec![Count(7)]));
    assert_eq!(empty.labels, ["", "two"]);
    assert_eq!(empty.token, None);
    assert_eq!(empty.tier, Sort::Date);
    assert!(empty.note.is_empty());

    let id = Uuid::from_u128(17);
    let body: Bound = get(&format!(
        "/strict/{id}?start-date=2026-07-01&sort.by=nAmE&counts[]=2&counts[]=&counts[]=5"
    ))
    .header("X-Tier", "name")
    .header("x-token", id.to_string())
    .header("x-note", "one")
    .header("x-note", "two")
    .header("x-subject", "forged")
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(body.shipment, Some(Shipment(id)));
    assert_eq!(body.start, NaiveDate::from_ymd_opt(2026, 7, 1));
    assert_eq!(body.sort, Sort::Name);
    assert_eq!(body.tier, Sort::Name);
    assert_eq!(body.counts, Some(vec![Count(2), Count(5)]));
    assert_eq!(body.token, Some(id));
    assert_eq!(body.note, "one,two");
    assert_eq!(body.subject, "verified");

    let mut schema = operation["responses"]["200"]["content"]["application/json"]["schema"].clone();
    schema["components"] = spec["components"].clone();
    assert!(
        jsonschema::validator_for(&schema)
            .unwrap()
            .is_valid(&serde_json::to_value(&body).unwrap())
    );
    assert_eq!(
        get(&format!("/strict/bad?Shipment={id}"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    for (query, name) in [
        ("start-date=2026-02-30", "start-date"),
        ("sort.by=sideways", "sort.by"),
        ("counts[]=2&counts[]=bad", "counts[]"),
        ("counts[]=2,5", "counts[]"),
    ] {
        problem(get(&format!("/strict?{query}")).send().await.unwrap(), name).await;
    }
    problem(
        get("/strict")
            .header("x-token", "invalid")
            .send()
            .await
            .unwrap(),
        "x-token",
    )
    .await;
    let missing: Bound = get("/strict?sort_by=Name")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(missing.shipment, None);
    assert_eq!(missing.sort, Sort::Date);
    assert_eq!(missing.counts, Some(vec![Count(7)]));
    assert_eq!(missing.note, "default");

    let partial: Bound = get("/lenient?start-date=bad&counts[]=2&counts[]=bad&counts[]=5")
        .header("x-tier", "Name")
        .header("x-tier", "Date")
        .header("x-token", "invalid")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(partial.start, None);
    assert_eq!(partial.counts, Some(vec![Count(2), Count(5)]));
    assert_eq!(partial.tier, Sort::Date);
    assert_eq!(partial.token, None);
    let invalid: Bound = get("/lenient?counts[]=bad&counts[]=&sort.by=sideways")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(invalid.counts, Some(vec![Count(7)]));
    assert_eq!(invalid.sort, Sort::Date);
    assert_eq!(logs.load(Ordering::Relaxed), 1);
    stop.send(()).unwrap();
    server.await.unwrap();
}
