//! Mounted route selection, wire links and OpenAPI identity use one registry.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use raddle::{Request, RuntimeBuilder};
use raddle_axum::native::{
    Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Parameter, ParameterSource, Problem,
    RequestInput, RoutePrefixes,
};
use raddle_axum::{ApiError, Permission, Principal};
use schemars::JsonSchema;
use serde_json::Value;
use tokio::sync::oneshot;

struct LookUp(String);

impl Request for LookUp {
    type Reply = String;
    type Error = Infallible;
}

#[derive(JsonSchema)]
struct Key(String);

impl FromStr for Key {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.starts_with("sku:") && value.len() > 4 {
            Ok(Self(value.to_owned()))
        } else {
            Err(())
        }
    }
}

struct EndpointProbe<const N: u8>(Arc<AtomicUsize>);

impl<const N: u8> Endpoint for EndpointProbe<N> {
    type Input = Option<Key>;
    type Resource = String;
    type Error = Infallible;

    async fn before_bind(&self, _: &mut RequestInput) -> Result<(), Problem> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn bind(&self, input: &mut RequestInput) -> Result<Self::Input, Problem> {
        input.parameters.path("key")
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        key: Option<Key>,
    ) -> Result<EndpointOutput<String>, Infallible> {
        Ok(EndpointResponse::Json(key.map_or("no key".to_owned(), |key| key.0)).into())
    }
}

fn prepare<const N: u8>(
    runtime: &mut RuntimeBuilder,
    contract: EndpointContract,
    activity: &Arc<AtomicUsize>,
) -> EndpointRegistration<EndpointProbe<N>> {
    EndpointRegistration::prepare(runtime, contract, EndpointProbe(Arc::clone(activity))).unwrap()
}

#[tokio::test]
async fn mounted_selection_and_named_links_share_the_same_identity_as_openapi() {
    let mounted_calls = Arc::new(AtomicUsize::new(0));
    let excluded_calls = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|message: LookUp| async move { Ok(format!("message:{}", message.0)) })
        .unwrap();

    let mut report = EndpointContract::new(HttpMethod::Get, "/report", "catalog.report");
    report.operation_id = Some("search:v1/report".into());
    let report = prepare::<0>(&mut runtime, report, &mounted_calls);
    let mut item = EndpointContract::new(HttpMethod::Get, "/item/{key?}", "catalog.item");
    item.parameters
        .push(Parameter::typed::<Key>("key", ParameterSource::Path, false));
    item.operation_id = Some("catalog:item/v1".into());
    item.prefixes = RoutePrefixes {
        global: Some("/global".into()),
        namespace: vec![(2, "/namespace".into())],
        endpoint: Some("/public".into()),
    };
    let item = prepare::<1>(&mut runtime, item, &mounted_calls);
    let hidden = prepare::<2>(
        &mut runtime,
        EndpointContract::new(HttpMethod::Get, "/hidden", "catalog.internal.hidden"),
        &excluded_calls,
    );
    let mut collision = EndpointContract::new(HttpMethod::Get, "/collision", "catalog.collision");
    collision.operation_id = Some("search:v1/report".into());
    let collision = prepare::<3>(&mut runtime, collision, &excluded_calls);
    let duplicate = prepare::<4>(
        &mut runtime,
        EndpointContract::new(HttpMethod::Get, "/duplicate", "catalog.report"),
        &excluded_calls,
    );
    let mut reserved = EndpointContract::new(HttpMethod::Get, "/reserved", "catalog.reserved");
    reserved.operation_id = Some("openapi".into());
    let reserved = prepare::<5>(&mut runtime, reserved, &excluded_calls);

    let runtime = runtime.build();
    let mut builder = NativeApiBuilder::new(
        runtime.clone(),
        |_: &HeaderMap| -> Result<Principal, ApiError> {
            Principal::try_new("tenant", "subject", [Permission::Invoke])
        },
    );
    let selected = |contract: &EndpointContract| {
        contract.name.starts_with("catalog.") && !contract.name.starts_with("catalog.internal.")
    };
    builder
        .endpoint_if(hidden, selected)
        .unwrap()
        .endpoint_if(report, selected)
        .unwrap()
        .endpoint_if(item, selected)
        .unwrap();
    for error in [
        builder.endpoint(collision).err(),
        builder.endpoint(reserved).err(),
    ] {
        assert!(error.unwrap().errors.contains_key("duplicate operation ID"));
    }
    assert!(
        builder
            .endpoint(duplicate)
            .err()
            .unwrap()
            .errors
            .contains_key("duplicate route name")
    );
    let descriptors: Vec<_> = builder.endpoint_descriptors().collect();
    let api = builder.build();
    assert_eq!(descriptors.len(), 3);
    for endpoint in &descriptors {
        assert_eq!(
            api.specification()["paths"][&endpoint.route]["get"]["operationId"],
            endpoint.operation_id,
        );
    }
    let spec = api.specification();
    assert_eq!(
        spec["paths"]["/report"]["get"]["operationId"],
        "search:v1/report"
    );
    let item_id = |path: &str| spec["paths"][path]["get"]["operationId"].as_str().unwrap();
    assert!(item_id("/public/item").starts_with("catalog:item/v1."));
    assert_ne!(item_id("/public/item"), item_id("/public/item/{key}"));
    for path in ["/collision", "/duplicate", "/reserved", "/hidden"] {
        assert!(spec["paths"].get(path).is_none());
    }
    for name in [
        "catalog.internal.hidden",
        "Catalog.item",
        "catalog.collision",
    ] {
        assert_eq!(
            api.native_link(name, &BTreeMap::new()).unwrap_err().status,
            404
        );
    }
    assert_eq!(
        api.native_link("catalog.item", &BTreeMap::new()).unwrap(),
        "/public/item"
    );
    let link = api
        .native_link("catalog.item", &BTreeMap::from([("key", "sku:a + b")]))
        .unwrap();
    assert_eq!(link, "/public/item/sku%3Aa%20%2B%20b");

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
    let body: Value = client
        .get(format!("{url}{link}"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(body, "sku:a + b");
    assert_eq!(mounted_calls.load(Ordering::Relaxed), 1);
    for path in [
        "/hidden",
        "/collision",
        "/reserved",
        "/duplicate",
        "/public/item/not-a-key",
    ] {
        assert_eq!(
            client
                .get(format!("{url}{path}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
    }
    assert_eq!(
        runtime.invoke(LookUp("independent".into())).await.unwrap(),
        "message:independent"
    );
    assert_eq!(excluded_calls.load(Ordering::Relaxed), 0);
    stop.send(()).unwrap();
    server.await.unwrap();
}
