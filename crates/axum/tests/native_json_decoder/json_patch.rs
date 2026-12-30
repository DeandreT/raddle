use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointEffect, EndpointOutput,
    EndpointRegistration, EndpointResponse, HttpMethod, JsonPatch, NativeApiBuilder,
    PatchOperation, Problem, RequestInput,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{StandardAmount, authenticate};

const PATCH: &str = "application/json-patch+json";
const JSON: &str = "application/json";

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Order {
    count: u32,
    items: Vec<String>,
    labels: BTreeMap<String, String>,
}

type Store = Arc<Mutex<(Order, usize)>>;
struct Edit<const COMPAT: bool>(Store);

impl<const COMPAT: bool> Endpoint for Edit<COMPAT> {
    type Input = JsonPatch<Order>;
    type Resource = Order;
    type Error = Problem;

    async fn bind(&self, request: &mut RequestInput) -> Result<Self::Input, Problem> {
        let patch = if COMPAT {
            request.json().await?
        } else {
            request.json_or_422().await?
        };
        patch.ok_or_else(|| Problem::invalid("body"))
    }

    async fn authorize(&self, _: &mut EndpointContext, patch: &Self::Input) -> Result<(), Problem> {
        use PatchOperation::*;
        // Deny replacement or copying of ancestors of the protected member too.
        let forbidden = |path: &str| {
            matches!(path, "" | "/labels" | "/labels/private")
                || path.starts_with("/labels/private/")
        };
        for op in patch.operations() {
            let denied = match op {
                Move { from, path } | Copy { from, path } => forbidden(from) || forbidden(path),
                Add { path, .. } | Remove { path } | Replace { path, .. } | Test { path, .. } => {
                    forbidden(path)
                }
            };
            if denied {
                return Err(Problem::new(StatusCode::FORBIDDEN));
            }
        }
        Ok(())
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        patch: Self::Input,
    ) -> Result<EndpointOutput<Order>, Problem> {
        let next = patch.apply(&self.0.lock().unwrap().0, 256)?;
        let store = self.0.clone();
        let saved = next.clone();
        let commit: EndpointEffect = Box::new(move |_| {
            Box::pin(async move {
                let mut row = store.lock().unwrap();
                row.0 = saved;
                row.1 += 1;
                Ok(())
            })
        });
        Ok((EndpointResponse::Json(next), vec![commit]).into())
    }

    fn map_error(&self, problem: Problem) -> Problem {
        problem
    }
}

fn contract(path: &str, name: &str) -> EndpointContract {
    let mut contract = EndpointContract::new(HttpMethod::Patch, path, name);
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 1024,
    };
    contract
}

fn store() -> Store {
    Arc::new(Mutex::new((
        Order {
            count: 1,
            items: vec!["a".into(), "b".into()],
            labels: BTreeMap::new(),
        },
        0,
    )))
}

#[test]
fn patch_preserves_null_and_root_semantics_and_bounds_growth() {
    let apply = |data: Value, ops: Value| {
        serde_json::from_value::<JsonPatch<Value>>(ops)
            .unwrap()
            .apply(&data, 256)
    };
    let changed = apply(
        json!({"a":1}),
        json!([
            {"op":"replace","path":"","value":{"a":[null,1]}},
            {"op":"test","path":"","value":{"a":[null,1.0]}},
            {"op":"add","path":"/a/1","value":null},
            {"op":"remove","path":"/a/0"}
        ]),
    )
    .unwrap();
    assert_eq!(changed, json!({"a":[null,1]}));
    let exact = json!([9007199254740991_u64, 9007199254740993_u64]);
    let check = json!([{"op":"test","path":"","value":[9007199254740991.0,9007199254740993_u64]}]);
    assert_eq!(apply(exact.clone(), check).unwrap(), exact);
    assert!(
        apply(
            json!([9007199254740993_u64]),
            json!([
                {"op":"test","path":"/0","value":9007199254740992.0}
            ])
        )
        .is_err()
    );
    let copies = vec![json!({"op":"copy","from":"","path":"/-"}); 10];
    assert_eq!(
        apply(json!([1]), Value::Array(copies)).unwrap_err().status,
        422
    );
    let tests = vec![json!({"op":"test","path":"","value":null}); 129];
    assert!(serde_json::from_value::<JsonPatch<Value>>(Value::Array(tests)).is_err());
}

#[tokio::test]
async fn both_media_are_reserved_regardless_of_registration_order() {
    for media in [JSON, PATCH] {
        for patch_first in [true, false] {
            let mut runtime = RuntimeBuilder::default();
            let patch = EndpointRegistration::prepare_json_patch(
                &mut runtime,
                contract("/edit", "edit"),
                Edit::<false>(store()),
            )
            .unwrap();
            let mut other = contract("/edit", "other");
            other.accepts = Some(media.into());
            let ordinary =
                EndpointRegistration::prepare(&mut runtime, other, StandardAmount::<2>).unwrap();
            let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
            let result = if patch_first {
                api.endpoint(patch).unwrap().endpoint(ordinary)
            } else {
                api.endpoint(ordinary).unwrap().endpoint(patch)
            };
            assert!(
                result
                    .err()
                    .unwrap()
                    .errors
                    .contains_key("ambiguous route/method/media/version")
            );
        }
    }
}

#[tokio::test]
async fn cancelling_an_incomplete_patch_leaves_the_next_request_usable() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let state = store();
    let mut runtime = RuntimeBuilder::default();
    let endpoint = EndpointRegistration::prepare_json_patch(
        &mut runtime,
        contract("/edit", "edit"),
        Edit::<false>(state.clone()),
    )
    .unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(endpoint).unwrap();
    let router = api.build().router();
    let request = |body| {
        Request::patch("/edit")
            .header("authorization", "Bearer fixture-reader")
            .header("content-type", PATCH)
            .header("transfer-encoding", "chunked")
            .body(body)
            .unwrap()
    };
    let (started, reading) = tokio::sync::oneshot::channel();
    let waiting = futures_util::stream::once(async move {
        started.send(()).unwrap();
        std::future::pending::<Result<String, std::io::Error>>().await
    });
    tokio::select! {
        result = router.clone().oneshot(request(Body::from_stream(waiting))) => {
            panic!("unexpected response: {:?}", result.unwrap().status());
        }
        result = tokio::time::timeout(Duration::from_secs(5), reading) => result.unwrap().unwrap(),
    }
    assert_eq!(state.lock().unwrap().1, 0);
    let retry = request(Body::from(
        r#"[{"op":"replace","path":"/count","value":9}]"#,
    ));
    let response = tokio::time::timeout(Duration::from_secs(5), router.oneshot(retry))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(state.lock().unwrap().1, 1);
}

#[tokio::test]
async fn registered_patch_applies_in_order_and_recovers_without_rejected_effects() {
    let state = store();
    let mut runtime = RuntimeBuilder::default();
    let stable = EndpointRegistration::prepare_json_patch(
        &mut runtime,
        contract("/edit", "edit"),
        Edit::<false>(state.clone()),
    )
    .unwrap();
    let compat = EndpointRegistration::prepare_json_patch(
        &mut runtime,
        contract("/compat", "compat"),
        Edit::<true>(state.clone()),
    )
    .unwrap();
    let mut sibling = contract("/ordinary", "ordinary");
    sibling.accepts = Some(JSON.into());
    let ordinary =
        EndpointRegistration::prepare(&mut runtime, sibling, StandardAmount::<3>).unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(stable)
        .unwrap()
        .endpoint(compat)
        .unwrap()
        .endpoint(ordinary)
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
    let send = |path: &str, media: &str, body: &str| {
        client
            .patch(format!("{base}/{path}"))
            .bearer_auth("fixture-reader")
            .header("content-type", media)
            .body(body.to_owned())
            .send()
    };
    let spec: Value = client
        .get(format!("{base}/openapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let operation = &spec["paths"]["/edit"]["patch"];
    let content = &operation["requestBody"]["content"];
    assert_eq!(operation["requestBody"]["required"], true);
    assert_eq!(content.as_object().unwrap().len(), 2);
    assert_eq!(content[PATCH], content[JSON]);
    let reference = content[PATCH]["schema"]["$ref"].as_str().unwrap();
    let schema = spec.pointer(reference.strip_prefix('#').unwrap()).unwrap();
    assert_eq!(schema["type"], "array");
    assert_eq!(schema["maxItems"], 128);
    assert!(operation["responses"]["422"]["content"]["application/problem+json"].is_object());
    assert_eq!(
        operation["responses"]["422"]["content"]["application/problem+json"]["schema"]["anyOf"][1]
            ["properties"]["errors"]["type"],
        "array"
    );
    assert!(spec["paths"]["/ordinary"]["patch"]["requestBody"]["content"][PATCH].is_null());

    let first = r#"[
        {"op":"test","path":"/count","value":1.0},
        {"op":"add","path":"/labels/a~1b~0c","value":"tag"},
        {"op":"copy","from":"/labels/a~1b~0c","path":"/items/-"},
        {"op":"move","from":"/items/0","path":"/items/2"},
        {"op":"remove","path":"/items/0"},
        {"op":"add","path":"/items/1","value":"x"},
        {"op":"replace","path":"/count","value":2}
    ]"#;
    let response = send("edit", "application/json-patch+json; charset=utf-8", first)
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let actual: Order = response.json().await.unwrap();
    assert_eq!(actual.items, ["tag", "x", "a"]);
    assert_eq!(actual.count, 2);
    assert_eq!(actual.labels["a/b~c"], "tag");
    let before = state.lock().unwrap().clone();
    assert_eq!(before, (actual, 1));

    let unauthenticated = client
        .patch(format!("{base}/edit"))
        .header("content-type", PATCH)
        .body("{")
        .send()
        .await
        .unwrap();
    assert_eq!(unauthenticated.status(), 401);
    for (path, media, body, expected) in [
        ("edit", PATCH, "{", 422),
        ("compat", JSON, "{", 400),
        ("compat", PATCH, r#"[{"op":"add","path":"/count"}]"#, 400),
        ("edit", "application/other+json", first, 415),
        ("ordinary", PATCH, first, 415),
        (
            "edit",
            PATCH,
            r#"[{"op":"copy","from":"/labels/private","path":"/items/-"}]"#,
            403,
        ),
        (
            "edit",
            JSON,
            r#"[{"op":"replace","path":"/labels","value":{}}]"#,
            403,
        ),
    ] {
        let response = send(path, media, body).await.unwrap();
        assert_eq!(response.status(), expected);
        let problem = response.json::<Value>().await.unwrap();
        assert_eq!(problem["status"], expected);
        assert_ne!(problem["title"], "The JSON patch could not be applied");
    }
    assert_eq!(
        send("edit", PATCH, &" ".repeat(1025))
            .await
            .unwrap()
            .status(),
        413
    );
    let oversized = json!([{"op":"add","path":"/items/-","value":"x".repeat(256)}]);
    assert_eq!(
        send("edit", PATCH, &oversized.to_string())
            .await
            .unwrap()
            .status(),
        422
    );

    // Preserve the wire digits. A false match reaches a valid u32 write and effect.
    for (target, expected) in [
        ("9007199254740992", "9007199254740993.0"),
        ("9007199254740993", "9007199254740992.0"),
        ("9007199254740993.0", "9007199254740992"),
        ("-9007199254740992", "-9007199254740993.0"),
    ] {
        let body = format!(
            r#"[
                {{"op":"replace","path":"/count","value":{target}}},
                {{"op":"test","path":"/count","value":{expected}}},
                {{"op":"replace","path":"/count","value":99}}
            ]"#
        );
        let response = send("edit", PATCH, &body).await.unwrap();
        assert_eq!(response.status(), 422);
        let problem = response.json::<Value>().await.unwrap();
        assert_eq!(problem["type"], "urn:raddle:json-patch:application");
        assert!(
            problem["detail"]
                .as_str()
                .unwrap()
                .starts_with("Operation 2:")
        );
        assert_eq!(*state.lock().unwrap(), before);
    }

    for body in [
        r#"[{"op":"remove","path":"/items/01"}]"#,
        r#"[{"op":"remove","path":"/labels/bad~2escape"}]"#,
        r#"[{"op":"move","from":"/items","path":"/items/0"}]"#,
        r#"[{"op":"replace","path":"/count","value":"secret"}]"#,
        r#"[{"op":"add","path":"/secret","value":1}]"#,
        r#"[{"op":"add","path":"/items/-","value":"x"},{"op":"test","path":"/count","value":"secret"},{"op":"remove","path":"/count"}]"#,
        r#"[{"op":"remove","path":"/items/0"},{"op":"replace","path":"/items/99","value":"secret"}]"#,
    ] {
        for path in ["edit", "compat"] {
            let response = send(path, JSON, body).await.unwrap();
            assert_eq!(response.status(), 422);
            assert_eq!(
                response.headers()["content-type"],
                "application/problem+json"
            );
            let problem = response.json::<Value>().await.unwrap();
            assert_eq!(problem["status"], 422);
            assert_eq!(problem["type"], "urn:raddle:json-patch:application");
            assert_eq!(problem["title"], "The JSON patch could not be applied");
            assert_eq!(problem["errors"][0], problem["detail"]);
            assert!(
                problem["detail"]
                    .as_str()
                    .unwrap()
                    .starts_with("Operation ")
            );
            assert!(!problem.to_string().contains("secret"));
        }
    }
    assert_eq!(*state.lock().unwrap(), before);
    let corrected =
        r#"[{"op":"test","path":"/count","value":2},{"op":"replace","path":"/count","value":3}]"#;
    let recovered = send("edit", JSON, corrected).await.unwrap();
    assert_eq!(recovered.status(), 200);
    assert_eq!(recovered.json::<Order>().await.unwrap().count, 3);
    assert_eq!(state.lock().unwrap().1, 2);
    let ordinary = send(
        "ordinary",
        JSON,
        r#"{"displayName":"Snow","totalCents":41}"#,
    )
    .await
    .unwrap();
    assert_eq!(ordinary.status(), 200);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}
