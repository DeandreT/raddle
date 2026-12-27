//! Offline command behavior over the application's mounted endpoint registry.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::ffi::OsString;
use std::io::ErrorKind;
use std::time::Duration;

use axum::http::HeaderMap;
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    ApiVersion, BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput,
    EndpointRegistration, HttpMethod, NativeApiBuilder, Problem, ReplayMode, ReplayPolicy,
    ReplayScope, RequestInput, ResponseKind, VersionReader, Versioning,
};
use raddle_axum::{ApiError, Principal};
use raddle_postgres::Store;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::net::TcpListener;

#[derive(Deserialize, Serialize, JsonSchema)]
struct Item {
    details: Details,
}

#[derive(Deserialize, Serialize, JsonSchema)]
struct Details {
    label: String,
}

struct Registration<const N: u8>;

impl<const N: u8> Endpoint for Registration<N> {
    type Input = ();
    type Resource = Item;
    type Error = Infallible;

    async fn bind(&self, _: &mut RequestInput) -> Result<(), Problem> {
        panic!("offline generation must not bind requests");
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        (): (),
    ) -> Result<EndpointOutput<Item>, Infallible> {
        panic!("offline generation must not execute application handlers");
    }

    fn body_schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(Item)).unwrap()
    }
}

#[tokio::test]
async fn lists_and_filters_mounted_documents_without_touching_configured_postgres() {
    let database = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pool = PgPoolOptions::new().connect_lazy_with(
        PgConnectOptions::new()
            .host("127.0.0.1")
            .port(database.local_addr().unwrap().port()),
    );
    let mut runtime = RuntimeBuilder::default();
    let mut write = EndpointContract::new(HttpMethod::Post, "/v/{version}/items", "write-items");
    write.body = BodyMode::Json {
        optional: false,
        max_bytes: 1024,
    };
    write.responses = vec![ResponseKind::Json];
    write.replay = Some(ReplayPolicy {
        store: Store::new(pool),
        scope: ReplayScope {
            tenant: true,
            user: true,
            endpoint: true,
        },
        mode: ReplayMode::SameTransaction,
        required: true,
        ttl: Duration::from_secs(60),
    });
    write.versioning = Some(Versioning {
        supported: vec![ApiVersion::new("1"), ApiVersion::new("2")],
        mapped: vec![],
        readers: vec![VersionReader::UrlSegment],
        default: None,
        neutral: false,
    });
    let mut sibling = write.clone();
    sibling.path = "/v/{version}/archive".into();
    sibling.name = "write-archive".into();
    let write = EndpointRegistration::prepare(&mut runtime, write, Registration::<0>).unwrap();
    let sibling = EndpointRegistration::prepare(&mut runtime, sibling, Registration::<1>).unwrap();
    let unversioned = EndpointRegistration::prepare(
        &mut runtime,
        EndpointContract::new(HttpMethod::Get, "/info", "info"),
        Registration::<2>,
    )
    .unwrap();
    let mut api = NativeApiBuilder::new(
        runtime.build(),
        |_: &HeaderMap| -> Result<Principal, ApiError> {
            panic!("offline generation must not call authentication")
        },
    );
    api.endpoint(write)
        .unwrap()
        .endpoint(sibling)
        .unwrap()
        .endpoint(unversioned)
        .unwrap();

    let run = |args: &[&str]| {
        let mut out = Vec::new();
        api.run_openapi_command(args.iter().copied().map(OsString::from), &mut out)?;
        Ok::<_, std::io::Error>(out)
    };
    assert_eq!(
        run(&["--list"]).unwrap(),
        b"all\nunversioned\nversion:1\nversion:2\n"
    );
    let selected = run(&["--document", "version:2", "--route", "/ITEMS"]).unwrap();
    let document: Value = serde_json::from_slice(&selected).unwrap();
    assert_eq!(document["info"]["version"], "2");
    let paths = document["paths"].as_object().unwrap();
    assert_eq!(paths.keys().collect::<Vec<_>>(), ["/v/2/items"]);
    let body = &paths["/v/2/items"]["post"]["requestBody"]["content"]["application/json"]["schema"];
    let mut body = body.clone();
    body["components"] = document["components"].clone();
    let schema = jsonschema::validator_for(&body).unwrap();
    assert!(schema.is_valid(&json!({"details":{"label":"present"}})));
    assert!(!schema.is_valid(&json!({"details":{"label":7}})));
    let all: Value = serde_json::from_slice(&run(&[]).unwrap()).unwrap();
    for path in [
        "/v/1/items",
        "/v/2/items",
        "/v/1/archive",
        "/v/2/archive",
        "/info",
    ] {
        assert!(all["paths"][path].is_object(), "{path}");
    }
    let omitted = all["paths"]["/v/2/archive"]["post"]["requestBody"]["content"]
        ["application/json"]["schema"]["$ref"]
        .as_str()
        .unwrap()
        .strip_prefix('#')
        .unwrap();
    assert!(all.pointer(omitted).is_some());
    assert!(document.pointer(omitted).is_none());
    let neutral: Value =
        serde_json::from_slice(&run(&["--document", "unversioned"]).unwrap()).unwrap();
    assert_eq!(
        neutral["paths"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["/info"]
    );
    assert_eq!(
        run(&["--document", "version:3"]).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        run(&["--route", "/missing"]).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), database.accept())
            .await
            .is_err()
    );
}
