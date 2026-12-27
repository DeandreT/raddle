//! The mounted HTTP trigger report connects the exact typed invocation to its route.
#![cfg(all(
    feature = "event-model-http",
    feature = "event-model-monitor",
    feature = "scripted-requests"
))]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode, header};
use raddle::wire::WireMessage;
use raddle::{Request, RuntimeBuilder};
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpForwarding, HttpForwardingMode, HttpForwardingPhase, HttpMethod,
    NativeApiBuilder, Problem, RequestInput, ResponseKind,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_messaging::{
    BusBuilder, LocalQueue, MessageBus, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_testkit::event_model::runtime::http;
use raddle_testkit::event_model::runtime::{Contract, Declared, Registered, Role, describe};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

const NAME: &str = "orders.mounted-query";
const ROUTE: &str = "/native/order-query";
const SLICE: &str = "orders.order-lookup";

#[derive(Serialize, Deserialize)]
struct Query(u32);
impl WireMessage for Query {
    const NAME: &'static str = "orders.find";
    const VERSION: u32 = 4;
}
impl Request for Query {
    type Reply = Card;
    type Error = Problem;
}

#[derive(Serialize, Deserialize)]
struct PriorQuery;

impl WireMessage for PriorQuery {
    const NAME: &'static str = Query::NAME;
    const VERSION: u32 = 3;
}

impl Request for PriorQuery {
    type Reply = Card;
    type Error = Problem;
}

#[derive(Serialize, Deserialize, JsonSchema)]
struct Card {
    amount: u32,
}
impl WireMessage for Card {
    const NAME: &'static str = "orders.card";
    const VERSION: u32 = 7;
}

#[derive(Serialize, Deserialize)]
struct Audit(u32);
impl WireMessage for Audit {
    const NAME: &'static str = "orders.audit";
    const VERSION: u32 = 2;
}

impl Request for Audit {
    type Reply = Card;
    type Error = Problem;
}

struct Trigger(MessageBus);

impl Endpoint for Trigger {
    type Input = Query;
    type Resource = Card;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<Query, Problem> {
        input
            .json()
            .await?
            .ok_or_else(|| Problem::new(StatusCode::BAD_REQUEST))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        query: Query,
    ) -> Result<EndpointOutput<Card>, Problem> {
        let principal = context
            .principal()
            .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
        let origin = TrustedOrigin::authenticated(principal.tenant(), principal.subject(), None)
            .map_err(|_| Problem::new(StatusCode::INTERNAL_SERVER_ERROR))?;
        let audit = Audit(query.0);
        let response = self
            .0
            .invoke(query, origin.clone())
            .await
            .map_err(|_| Problem::new(StatusCode::SERVICE_UNAVAILABLE))?;
        let mut output = EndpointOutput::from(EndpointResponse::Json(response));
        let bus = self.0.clone();
        output.effects.push(Box::new(move |_| {
            Box::pin(async move {
                bus.publish(&audit, origin)
                    .await
                    .map_err(|_| Problem::new(StatusCode::SERVICE_UNAVAILABLE))
            })
        }));
        Ok(output)
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }

    fn forwarding(&self) -> Vec<HttpForwarding> {
        vec![
            HttpForwarding::of::<Query>(HttpForwardingMode::Invoke, HttpForwardingPhase::Handler),
            HttpForwarding::of::<Audit>(HttpForwardingMode::Publish, HttpForwardingPhase::Effect),
        ]
    }
}

#[tokio::test]
async fn mounted_http_trigger_export_joins_exact_role_and_preserves_resource_and_effect() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let invocations = Arc::clone(&events);
    let mut model = RuntimeBuilder::default();
    model
        .handle(move |Query(amount)| {
            invocations.lock().unwrap().push(("query", amount));
            async move { Ok(Card { amount: amount * 2 }) }
        })
        .unwrap();
    model
        .handle(|_: PriorQuery| async { Ok(Card { amount: 0 }) })
        .unwrap();
    model
        .handle(|_: Audit| async { Ok(Card { amount: 0 }) })
        .unwrap();
    let runtime = model.build();
    let declared = [Declared {
        slice: SLICE,
        module: "orders",
        role: Role::Query {
            input: Contract::of::<Query>().unwrap(),
            read_model: Contract::of::<Card>().unwrap(),
        },
    }];
    let registered = [Registered::query::<Query>(&runtime, SLICE, "orders")
        .unwrap()
        .unwrap()];
    let roles = describe(&declared, &registered, Some("orders")).unwrap();
    assert!(roles[0].disagreement.is_none());
    let unrelated = [
        Registered::query::<PriorQuery>(&runtime, "orders.old-query", "orders")
            .unwrap()
            .unwrap(),
        Registered::query::<Audit>(&runtime, "orders.audit", "orders")
            .unwrap()
            .unwrap(),
    ];
    let unrelated = describe(&[], &unrelated, None).unwrap();

    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut bus = BusBuilder::new(runtime);
    bus.local("audit", queue).unwrap();
    bus.route::<Audit>("audit").unwrap();
    let effects = Arc::clone(&events);
    bus.handle("audit", move |Audit(amount), context| {
        assert_eq!(context.origin().tenant(), "verified");
        assert_eq!(context.origin().source(), "observer");
        assert_eq!(context.envelope().contract(), "orders.audit");
        assert_eq!(context.envelope().version(), 2);
        effects.lock().unwrap().push(("audit", amount));
        async { Ok(()) }
    })
    .unwrap();
    let mut http = RuntimeBuilder::default();
    let mut contract = EndpointContract::new(HttpMethod::Post, ROUTE, NAME);
    contract.operation_id = Some("findOrder".into());
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 100,
    };
    contract.responses = vec![ResponseKind::Json];
    let endpoint =
        EndpointRegistration::prepare(&mut http, contract, Trigger(bus.build())).unwrap();
    let mut api = NativeApiBuilder::new(http.build(), |headers: &HeaderMap| {
        if headers
            .get(header::AUTHORIZATION)
            .is_some_and(|token| token == "Bearer fixture")
        {
            Principal::try_new("verified", "observer", [Permission::Invoke])
        } else {
            Err(ApiError::unauthorized())
        }
    });
    api.endpoint(endpoint).unwrap();
    for role in &unrelated {
        assert!(http::describe(&api, NAME, role).is_empty());
    }
    assert!(http::describe(&api, "orders.not-mounted", &roles[0]).is_empty());
    let unregistered = describe(&declared, &[], None).unwrap();
    assert!(http::describe(&api, NAME, &unregistered[0]).is_empty());
    let triggers = http::describe(&api, NAME, &roles[0]);
    let [trigger] = triggers.as_slice() else {
        panic!("expected exactly one mounted trigger")
    };
    let descriptor = &trigger.endpoint;
    assert_eq!(trigger.slice, SLICE);
    assert_eq!(
        (
            &descriptor.name[..],
            descriptor.method,
            &descriptor.route[..]
        ),
        (NAME, "POST", ROUTE)
    );
    assert_eq!(descriptor.resource.as_deref(), Some("Card"));
    let export = serde_json::to_value(trigger).unwrap();
    assert_eq!(
        export["registered"],
        json!({
            "module": "orders",
            "role": {
                "kind": "query",
                "input": {"name": "orders.find", "version": 4},
                "read_model": {"name": "orders.card", "version": 7}
            }
        })
    );
    assert_eq!(
        export["endpoint"]["forwarding"],
        json!([
            {"contract":"orders.find","version":4,"mode":"invoke","phase":"handler"},
            {"contract":"orders.audit","version":2,"mode":"publish","phase":"effect"}
        ])
    );
    let api = api.build();
    assert_eq!(
        api.specification()["paths"][ROUTE]["post"]["operationId"],
        descriptor.operation_id
    );
    assert_eq!(api.native_link(NAME, &BTreeMap::new()).unwrap(), ROUTE);
    assert!(events.lock().unwrap().is_empty());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}{ROUTE}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, api.router())
            .with_graceful_shutdown(async move {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    assert_eq!(
        client.post(&url).json(&12).send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert!(events.lock().unwrap().is_empty());
    let response = client
        .post(&url)
        .bearer_auth("fixture")
        .json(&12)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap(),
        json!({"amount": 24})
    );
    assert_eq!(&*events.lock().unwrap(), &[("query", 12), ("audit", 12)]);
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap();
}
