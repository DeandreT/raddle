//! Collision-safe schema bundles and unique concrete-route operation identities.
#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Request};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    ApiVersion, BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput,
    EndpointRegistration, EndpointResponse, HttpMethod, NativeApiBuilder, Parameter,
    ParameterSource, Problem, ReplayMode, ReplayPolicy, ReplayScope, RequestInput, VersionReader,
    Versioning,
};
use raddle_axum::{Api, ApiError, Permission, Principal};
use schemars::JsonSchema;
use serde::Serialize;
use serde_json::{Value, json};
use tower::ServiceExt;

#[derive(Default, Serialize, JsonSchema)]
struct Meta {
    active: bool,
}
#[derive(Default, Serialize, JsonSchema)]
struct Nested {
    meta: Meta,
}
#[derive(Default, Serialize, JsonSchema)]
struct Flat {
    label: String,
}
struct Typed<R>(PhantomData<R>);
impl<R: Default + Serialize + JsonSchema + Send + Sync + 'static> Endpoint for Typed<R> {
    type Input = ();
    type Resource = R;
    type Error = Infallible;
    async fn bind(&self, _input: &mut RequestInput) -> Result<(), Problem> {
        Ok(())
    }
    async fn handle(
        &self,
        _context: &mut EndpointContext,
        (): (),
    ) -> Result<EndpointOutput<R>, Infallible> {
        Ok(EndpointResponse::Json(R::default()).into())
    }
}
fn auth(_: &HeaderMap) -> Result<Principal, ApiError> {
    Principal::try_new("tenant", "subject", [Permission::Invoke])
}
fn response_validator(api: &Api, path: &str) -> jsonschema::Validator {
    let mut schema = api.specification()["paths"][path]["get"]["responses"]["200"]["content"]["application/json"]["schema"].clone();
    schema["components"] = api.specification()["components"].clone();
    jsonschema::validator_for(&schema).unwrap()
}
async fn get(api: &Api, path: &str) -> Value {
    let response = api
        .router()
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn endpoint_descriptors_use_mounted_variants_without_verifying_or_connecting() {
    let database = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg = sqlx::postgres::PgConnectOptions::new()
        .host("127.0.0.1")
        .port(database.local_addr().unwrap().port())
        .password("fixture-password-not-in-descriptor");
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy_with(pg);
    let mut runtime = RuntimeBuilder::default();
    let mut reads = EndpointContract::new(HttpMethod::Get, "/{version}/items/{id?}", "read");
    reads.prefixes.endpoint = Some("/edge".into());
    reads.parameters = vec![Parameter::typed::<u32>("id", ParameterSource::Path, false)];
    reads.versioning = Some(Versioning {
        supported: vec![ApiVersion::new("1.0"), ApiVersion::new("2.0")],
        mapped: vec![],
        readers: vec![VersionReader::UrlSegment],
        default: Some("1.0".into()),
        neutral: false,
    });
    let reads =
        EndpointRegistration::prepare(&mut runtime, reads, Typed::<Flat>(PhantomData)).unwrap();
    let mut writes = EndpointContract::new(HttpMethod::Post, "/orders", "write");
    writes.body = BodyMode::Json {
        optional: false,
        max_bytes: 1024,
    };
    writes.replay = Some(ReplayPolicy {
        store: raddle_postgres::Store::new(pool.clone()),
        scope: ReplayScope {
            tenant: true,
            user: false,
            endpoint: true,
        },
        mode: ReplayMode::SameTransaction,
        required: true,
        ttl: Duration::from_secs(60),
    });
    let writes =
        EndpointRegistration::prepare(&mut runtime, writes, Typed::<Nested>(PhantomData)).unwrap();
    let duplicate = EndpointRegistration::prepare(
        &mut runtime,
        EndpointContract::new(HttpMethod::Get, "/not-mounted", "read"),
        Typed::<Meta>(PhantomData),
    )
    .unwrap();
    let verifications = Arc::new(AtomicUsize::new(0));
    let counter = verifications.clone();
    let mut builder = NativeApiBuilder::new(runtime.build(), move |headers: &HeaderMap| {
        counter.fetch_add(1, Ordering::Relaxed);
        auth(headers)
    });
    builder.endpoint(reads).unwrap().endpoint(writes).unwrap();
    assert!(builder.endpoint(duplicate).is_err());

    let manifest: Vec<_> = builder.endpoint_descriptors().collect();
    let json = serde_json::to_value(&manifest).unwrap();
    assert_eq!(manifest, builder.endpoint_descriptors().collect::<Vec<_>>());
    assert_eq!(manifest.len(), 5);
    assert_eq!(
        manifest
            .iter()
            .filter(|entry| entry.name == "read")
            .map(|entry| (entry.route.as_str(), entry.version.as_deref().unwrap()))
            .collect::<Vec<_>>(),
        [
            ("/edge/1.0/items", "1.0"),
            ("/edge/1.0/items/{id}", "1.0"),
            ("/edge/2.0/items", "2.0"),
            ("/edge/2.0/items/{id}", "2.0"),
        ]
    );
    assert_eq!(json[0]["declared_route"], "/{version}/items/{id?}");
    assert_eq!(json[0]["method"], "GET");
    assert_eq!(json[0]["resource"], "Flat");
    assert!(json[0]["replay"].is_null());
    assert_eq!(json[4]["body_reader"], "json");
    assert_eq!(json[4]["requires_invoke_permission"], true);
    assert_eq!(json[4]["resource"], "Nested");
    assert_eq!(json[4]["replay"], "same_transaction");
    assert_eq!(json[4]["forwarding"], json!([]));
    assert!(!json.to_string().contains("fixture-password"));
    let api = builder.build();
    assert_eq!(
        api.specification()["paths"]["/orders"]["post"]["operationId"],
        json[4]["operation_id"]
    );
    assert_eq!(verifications.load(Ordering::Relaxed), 0);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, api.router())
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::new();
    let response = client
        .get(format!("{base}/edge/1.0/items/7"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.json::<Value>().await.unwrap(), json!({"label":""}));
    assert_eq!(verifications.load(Ordering::Relaxed), 1);
    assert_eq!(
        client
            .get(format!("{base}/not-mounted"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), database.accept())
            .await
            .is_err()
    );
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    pool.close().await;
}

#[tokio::test]
async fn endpoint_root_and_another_endpoints_nested_definition_never_overwrite_in_either_order() {
    for reverse in [false, true] {
        let mut runtime = RuntimeBuilder::default();
        let nested = EndpointRegistration::prepare(
            &mut runtime,
            EndpointContract::new(HttpMethod::Get, "/items", "items"),
            Typed::<Nested>(PhantomData),
        )
        .unwrap();
        let flat = EndpointRegistration::prepare(
            &mut runtime,
            EndpointContract::new(HttpMethod::Get, "/items-meta", "items_Meta"),
            Typed::<Flat>(PhantomData),
        )
        .unwrap();
        let mut builder = NativeApiBuilder::new(runtime.build(), auth);
        if reverse {
            builder.endpoint(flat).unwrap().endpoint(nested).unwrap();
        } else {
            builder.endpoint(nested).unwrap().endpoint(flat).unwrap();
        }
        let api = builder.build();
        let nested = response_validator(&api, "/items");
        let flat = response_validator(&api, "/items-meta");
        assert!(nested.is_valid(&get(&api, "/items").await));
        assert!(flat.is_valid(&get(&api, "/items-meta").await));
        assert!(!nested.is_valid(&json!({"meta":{"label":"wrong"}})));
        assert!(!flat.is_valid(&json!({"active":false})));
    }
}

fn versioned_api(reader: Option<VersionReader>) -> Api {
    let mut runtime = RuntimeBuilder::default();
    let path = if matches!(reader, Some(VersionReader::UrlSegment)) {
        "/v{version}/items/{id?}"
    } else {
        "/items/{id?}"
    };
    // URL versions must occupy a whole segment in the native route contract.
    let path = path.replace("v{version}", "{version}");
    let mut contract = EndpointContract::new(HttpMethod::Get, &path, "optional");
    contract.parameters = vec![Parameter::typed::<u32>("id", ParameterSource::Path, false)];
    if let Some(reader) = reader {
        contract.versioning = Some(Versioning {
            supported: vec![ApiVersion::new("1.0"), ApiVersion::new("2.0")],
            mapped: vec![],
            readers: vec![reader],
            default: Some("1.0".into()),
            neutral: false,
        });
    }
    let registration =
        EndpointRegistration::prepare(&mut runtime, contract, Typed::<Flat>(PhantomData)).unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), auth);
    builder.endpoint(registration).unwrap();
    builder.build()
}

#[tokio::test]
async fn optional_paths_have_stable_unique_operation_ids_with_url_and_non_url_versions() {
    for reader in [
        None,
        Some(VersionReader::UrlSegment),
        Some(VersionReader::Header("x-version".into())),
    ] {
        let api = versioned_api(reader.clone());
        let repeated = versioned_api(reader.clone());
        assert_eq!(api.specification(), repeated.specification());
        let paths = api.specification()["paths"].as_object().unwrap();
        let mut ids = HashSet::new();
        let operation_schema = json!({"type":"object","required":["operationId","responses"],"properties":{"operationId":{"type":"string","minLength":1},"responses":{"type":"object"},"parameters":{"type":"array","items":{"type":"object","required":["name","in","schema"]}}}});
        let validator = jsonschema::validator_for(&operation_schema).unwrap();
        for (path, item) in paths {
            if path == "/openapi.json" {
                continue;
            }
            let operation = &item["get"];
            assert!(validator.is_valid(operation));
            assert!(
                ids.insert(operation["operationId"].as_str().unwrap()),
                "duplicate operationId for {path}"
            );
            for parameter in operation["parameters"].as_array().unwrap() {
                if parameter["in"] == "path" {
                    assert!(path.contains(&format!("{{{}}}", parameter["name"].as_str().unwrap())));
                    assert_eq!(parameter["required"], true);
                }
            }
        }
        assert_eq!(
            ids.len(),
            if matches!(reader, Some(VersionReader::UrlSegment)) {
                4
            } else {
                2
            }
        );
        let prefix = if matches!(reader, Some(VersionReader::UrlSegment)) {
            "/1.0"
        } else {
            ""
        };
        assert_eq!(
            get(&api, &format!("{prefix}/items")).await,
            json!({"label":""})
        );
        assert_eq!(
            get(&api, &format!("{prefix}/items/42")).await,
            json!({"label":""})
        );
        for path in paths.keys().filter(|path| path.as_str() != "/openapi.json") {
            assert!(response_validator(&api, path).is_valid(&json!({"label":""})));
        }
    }
}

fn shared_versioned_api(reverse: bool, reader: VersionReader) -> Api {
    let mut runtime = RuntimeBuilder::default();
    let path = if matches!(reader, VersionReader::UrlSegment) {
        "/{version}/items/{id?}"
    } else {
        "/items/{id?}"
    };
    let contract = |name: &str, version: &str| {
        let mut contract = EndpointContract::new(HttpMethod::Get, path, name);
        contract.parameters = vec![Parameter::typed::<u32>("id", ParameterSource::Path, false)];
        contract.versioning = Some(Versioning {
            supported: vec![ApiVersion::new("1.0"), ApiVersion::new("2.0")],
            mapped: vec![version.into()],
            readers: vec![reader.clone()],
            default: None,
            neutral: false,
        });
        contract
    };
    let zeta = EndpointRegistration::prepare(
        &mut runtime,
        contract("zeta", "1.0"),
        Typed::<Flat>(PhantomData),
    )
    .unwrap();
    let alpha = EndpointRegistration::prepare(
        &mut runtime,
        contract("alpha", "2.0"),
        Typed::<Nested>(PhantomData),
    )
    .unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), auth);
    if reverse {
        builder.endpoint(alpha).unwrap().endpoint(zeta).unwrap();
    } else {
        builder.endpoint(zeta).unwrap().endpoint(alpha).unwrap();
    }
    builder.build()
}

fn operation_ids(api: &Api) -> BTreeMap<(String, String), String> {
    let mut operations = BTreeMap::new();
    let mut ids = HashSet::new();
    for (path, item) in api.specification()["paths"].as_object().unwrap() {
        for (method, operation) in item.as_object().unwrap() {
            let id = operation["operationId"].as_str().unwrap().to_owned();
            assert!(ids.insert(id.clone()), "duplicate ID at {method} {path}");
            operations.insert((path.clone(), method.clone()), id);
        }
    }
    operations
}

#[tokio::test]
async fn differently_named_disjoint_version_variants_choose_the_same_ids_in_both_registration_orders()
 {
    for reader in [
        VersionReader::Header("x-version".into()),
        VersionReader::Query("v".into()),
        VersionReader::UrlSegment,
    ] {
        let forward = shared_versioned_api(false, reader.clone());
        let reverse = shared_versioned_api(true, reader.clone());
        let ids = operation_ids(&forward);
        assert_eq!(ids, operation_ids(&reverse));
        assert_eq!(
            ids.len(),
            if matches!(reader, VersionReader::UrlSegment) {
                6
            } else {
                4
            }
        );
        if !matches!(reader, VersionReader::UrlSegment) {
            for ((path, _), id) in &ids {
                if path != "/openapi.json" {
                    assert!(id.starts_with("alpha."));
                }
            }
        }
        for api in [&forward, &reverse] {
            for (version, body) in [
                ("1.0", json!({"label":""})),
                ("2.0", json!({"meta":{"active":false}})),
            ] {
                for suffix in ["", "/42"] {
                    let path = if matches!(reader, VersionReader::UrlSegment) {
                        format!("/{version}/items{suffix}")
                    } else {
                        format!("/items{suffix}")
                    };
                    let mut request = Request::builder();
                    let path = match &reader {
                        VersionReader::Header(name) => {
                            request = request.header(name.as_str(), version);
                            path
                        }
                        VersionReader::Query(name) => format!("{path}?{name}={version}"),
                        _ => path,
                    };
                    let response = api
                        .router()
                        .oneshot(request.uri(path).body(Body::empty()).unwrap())
                        .await
                        .unwrap();
                    assert_eq!(response.status(), 200);
                    let actual: Value = serde_json::from_slice(
                        &axum::body::to_bytes(response.into_body(), 4096)
                            .await
                            .unwrap(),
                    )
                    .unwrap();
                    assert_eq!(actual, body);
                }
            }
        }
    }
}
