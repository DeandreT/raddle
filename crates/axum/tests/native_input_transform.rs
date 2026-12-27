//! A replacement reaches downstream checks only on the configured endpoint.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Parameter, ParameterSource, Parameters,
    Problem, RequestInput, Validation,
};
use raddle_axum::{ApiError, Permission, Principal};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::oneshot;

#[derive(Deserialize, JsonSchema)]
struct Body {
    name: String,
    owner: String,
}

#[derive(Serialize, JsonSchema)]
struct Record {
    name: String,
    owner: String,
    sequence: u32,
}

type Observed = Arc<Mutex<Vec<&'static str>>>;

struct Route<const TRANSFORM: bool>(Observed);

impl<const TRANSFORM: bool> Endpoint for Route<TRANSFORM> {
    type Input = Record;
    type Resource = Record;
    type Error = Infallible;

    async fn before_bind(&self, _: &mut RequestInput) -> Result<(), Problem> {
        self.0.lock().unwrap().push("before_bind");
        Ok(())
    }

    async fn bind(&self, request: &mut RequestInput) -> Result<Record, Problem> {
        let Body { name, owner } = request
            .json()
            .await?
            .ok_or_else(|| Problem::invalid("body"))?;
        self.0.lock().unwrap().push("bind");
        Ok(Record {
            name,
            owner,
            sequence: 0,
        })
    }

    async fn transform_input(
        &self,
        context: &mut EndpointContext,
        parameters: &Parameters,
        input: Record,
    ) -> Result<Record, Problem> {
        if !TRANSFORM {
            return Ok(input);
        }
        self.0.lock().unwrap().push("transform");
        let owner = context.principal().unwrap().subject().to_owned();
        if parameters.header("x-defer", false)? {
            return Err(Problem::new(StatusCode::LOCKED).detail("Request is deferred"));
        }
        let sequence = parameters.required_path::<u32>("sequence")?;
        let prefix = parameters.query("label-prefix", String::new())?;
        tokio::task::yield_now().await;
        Ok(Record {
            name: format!("{prefix}{}", input.name),
            owner,
            sequence,
        })
    }

    async fn authorize(
        &self,
        context: &mut EndpointContext,
        input: &Record,
    ) -> Result<(), Problem> {
        self.0.lock().unwrap().push("authorize");
        if TRANSFORM && input.owner != context.principal().unwrap().subject() {
            return Err(Problem::new(StatusCode::FORBIDDEN));
        }
        Ok(())
    }

    async fn validate(&self, _: &mut EndpointContext, input: &Record) -> Validation {
        self.0.lock().unwrap().push("validate");
        if TRANSFORM && input.sequence == 0 {
            return Validation::Reject(Problem::invalid("sequence"));
        }
        Validation::NoProblems
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        input: Record,
    ) -> Result<EndpointOutput<Record>, Infallible> {
        self.0.lock().unwrap().push("handle");
        Ok(EndpointResponse::Json(input).into())
    }

    async fn finally(&self, _: &mut EndpointContext, _: StatusCode) {
        self.0.lock().unwrap().push("finally");
    }

    fn body_schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(Body)).unwrap()
    }
}

#[tokio::test]
async fn immutable_native_input_can_be_replaced_or_stopped_before_authorization_and_validation() {
    let activity: Observed = Arc::new(Mutex::new(Vec::new()));
    let mut replaced =
        EndpointContract::new(HttpMethod::Post, "/replacement/{sequence}", "replacement");
    replaced.body = BodyMode::Json {
        optional: false,
        max_bytes: 1024,
    };
    replaced.parameters = vec![
        Parameter::typed::<u32>("sequence", ParameterSource::Path, true),
        Parameter::typed::<String>("label-prefix", ParameterSource::Query, false),
        Parameter::typed::<bool>("x-defer", ParameterSource::Header, false).default(false),
    ];
    let mut ordinary = EndpointContract::new(HttpMethod::Post, "/ordinary", "ordinary");
    ordinary.body = replaced.body.clone();
    let mut runtime = RuntimeBuilder::try_new(1).unwrap();
    let replaced =
        EndpointRegistration::prepare(&mut runtime, replaced, Route::<true>(Arc::clone(&activity)))
            .unwrap();
    let ordinary = EndpointRegistration::prepare(
        &mut runtime,
        ordinary,
        Route::<false>(Arc::clone(&activity)),
    )
    .unwrap();
    let mut api = NativeApiBuilder::new(
        runtime.build(),
        |_: &HeaderMap| -> Result<Principal, ApiError> {
            Principal::try_new("tenant", "verified", [Permission::Invoke])
        },
    );
    api.endpoint(replaced).unwrap().endpoint(ordinary).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel();
    let router = api.build().router();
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
    let post = |path: &str| {
        client
            .post(format!("{base}{path}"))
            .json(&json!({"name":"item","owner":"caller-value"}))
    };
    let phases = || std::mem::take(&mut *activity.lock().unwrap());

    let response = post("/replacement/42?label-prefix=native-")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"name":"native-item","owner":"verified","sequence":42})
    );
    assert_eq!(
        phases(),
        [
            "before_bind",
            "bind",
            "transform",
            "authorize",
            "validate",
            "handle",
            "finally"
        ]
    );

    let blocked = post("/replacement/42")
        .header("x-defer", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), 423);
    assert_eq!(
        blocked.json::<Value>().await.unwrap()["detail"],
        "Request is deferred"
    );
    assert_eq!(phases(), ["before_bind", "bind", "transform", "finally"]);

    let invalid = post("/replacement/0").send().await.unwrap();
    assert_eq!(invalid.status(), 400);
    assert!(invalid.json::<Value>().await.unwrap()["errors"]["sequence"].is_array());
    assert_eq!(
        phases(),
        [
            "before_bind",
            "bind",
            "transform",
            "authorize",
            "validate",
            "finally"
        ]
    );

    let response = post("/ordinary")
        .header("x-defer", "true")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"name":"item","owner":"caller-value","sequence":0})
    );
    assert_eq!(
        phases(),
        [
            "before_bind",
            "bind",
            "authorize",
            "validate",
            "handle",
            "finally"
        ]
    );
    stop.send(()).unwrap();
    server.await.unwrap();
}
