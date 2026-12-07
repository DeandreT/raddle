//! Explicit application forwarding through mounted HTTP endpoints and the native bus.
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode, header};
use raddle::wire::WireMessage;
use raddle::{Request, RuntimeBuilder};
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpForwarding, HttpForwardingMode, HttpForwardingPhase, HttpMethod,
    NativeApiBuilder, Problem, RequestInput, ResponseKind, Validation,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageBus, QueueMode, QueueSettings, TrustedOrigin,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize, Serialize)]
struct Work(u32);

impl WireMessage for Work {
    const NAME: &'static str = "fixture.http-work";
    const VERSION: u32 = 1;
}

#[derive(Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
struct Reply {
    result: u32,
}

impl WireMessage for Reply {
    const NAME: &'static str = "fixture.http-work-reply";
    const VERSION: u32 = 1;
}

impl Request for Work {
    type Reply = Reply;
    type Error = Problem;
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    match headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer writer") => Principal::try_new("verified", "operator", [Permission::Invoke]),
        Some("Bearer reader") => Principal::try_new("verified", "reader", [Permission::Invoke]),
        _ => Err(ApiError::unauthorized()),
    }
}

#[derive(Clone, Copy)]
enum Mode {
    Invoke,
    Send,
    Publish,
}

struct Forward<const ROUTE: u8> {
    bus: MessageBus,
    mode: Mode,
}

fn map_delivery(error: BusError) -> Problem {
    match error {
        BusError::NoRoute => Problem::new(StatusCode::NOT_FOUND),
        _ => Problem::new(StatusCode::SERVICE_UNAVAILABLE),
    }
}

impl<const ROUTE: u8> Endpoint for Forward<ROUTE> {
    type Input = Work;
    type Resource = Reply;
    type Error = Problem;

    async fn bind(&self, request: &mut RequestInput) -> Result<Work, Problem> {
        request
            .json()
            .await?
            .ok_or_else(|| Problem::new(StatusCode::BAD_REQUEST))
    }

    async fn authorize(&self, context: &mut EndpointContext, _: &Work) -> Result<(), Problem> {
        match context.principal().map(Principal::subject) {
            Some("operator") => Ok(()),
            _ => Err(Problem::new(StatusCode::FORBIDDEN)),
        }
    }

    async fn validate(&self, _: &mut EndpointContext, work: &Work) -> Validation {
        if !(1..=100).contains(&work.0) {
            return Validation::Reject(Problem::new(StatusCode::UNPROCESSABLE_ENTITY));
        }
        Validation::NoProblems
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        work: Work,
    ) -> Result<EndpointOutput<Reply>, Problem> {
        let principal = context
            .principal()
            .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
        let origin = TrustedOrigin::authenticated(principal.tenant(), principal.subject(), None)
            .map_err(|_| Problem::new(StatusCode::INTERNAL_SERVER_ERROR))?;
        let response = match self.mode {
            Mode::Invoke => {
                let message = Work(work.0);
                let reply = self
                    .bus
                    .invoke(message, origin.clone())
                    .await
                    .map_err(|_| Problem::new(StatusCode::CONFLICT))?;
                let bus = self.bus.clone();
                let mut output = EndpointOutput::from(EndpointResponse::Json(reply));
                output.effects.push(Box::new(move |_| {
                    Box::pin(async move { bus.publish(&work, origin).await.map_err(map_delivery) })
                }));
                return Ok(output);
            }
            Mode::Send => {
                self.bus.send(&work, origin).await.map_err(map_delivery)?;
                EndpointResponse::Status(StatusCode::ACCEPTED)
            }
            Mode::Publish => {
                self.bus
                    .publish(&work, origin)
                    .await
                    .map_err(map_delivery)?;
                EndpointResponse::Status(StatusCode::ACCEPTED)
            }
        };
        Ok(response.into())
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }

    fn forwarding(&self) -> Vec<HttpForwarding> {
        use HttpForwardingMode::{Invoke, Publish, Send};
        use HttpForwardingPhase::{Effect, Handler};

        match self.mode {
            Mode::Invoke => vec![
                HttpForwarding::of::<Work>(Invoke, Handler),
                HttpForwarding::of::<Work>(Publish, Effect),
            ],
            Mode::Send => vec![HttpForwarding::of::<Work>(Send, Handler)],
            Mode::Publish => vec![HttpForwarding::of::<Work>(Publish, Handler)],
        }
    }
}

fn prepare<const ROUTE: u8>(
    runtime: &mut RuntimeBuilder,
    name: &str,
    mode: Mode,
    bus: &MessageBus,
) -> EndpointRegistration<Forward<ROUTE>> {
    let mut contract = EndpointContract::new(HttpMethod::Post, &format!("/{name}"), name);
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 32,
    };
    contract.responses = vec![if matches!(mode, Mode::Invoke) {
        ResponseKind::Json
    } else {
        ResponseKind::Status
    }];
    EndpointRegistration::prepare(
        runtime,
        contract,
        Forward::<ROUTE> {
            bus: bus.clone(),
            mode,
        },
    )
    .unwrap()
}

#[tokio::test]
async fn http_forwarding_applies_shared_policies_and_preserves_send_publish_distinction() {
    let mut requests = RuntimeBuilder::default();
    requests
        .handle(|work: Work| async move {
            if work.0 == 6 {
                Err(Problem::new(StatusCode::CONFLICT))
            } else {
                Ok(Reply { result: work.0 * 2 })
            }
        })
        .unwrap();
    let mut bus = BusBuilder::new(requests.build());
    let unrouted = BusBuilder::new(RuntimeBuilder::default().build()).build();
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    bus.local("work", queue).unwrap();
    bus.route::<Work>("work").unwrap();
    let deliveries = Arc::new(Mutex::new(Vec::new()));
    let received = deliveries.clone();
    bus.handle("work", move |work: Work, context| {
        let received = received.clone();
        async move {
            received.lock().unwrap().push((
                work.0,
                context.origin().tenant().to_owned(),
                context.origin().source().to_owned(),
            ));
            Ok(())
        }
    })
    .unwrap();
    let bus = bus.build();

    let mut runtime = RuntimeBuilder::default();
    // The runtime registers one endpoint per concrete type.
    let invoke = prepare::<0>(&mut runtime, "invoke", Mode::Invoke, &bus);
    let send = prepare::<1>(&mut runtime, "send", Mode::Send, &bus);
    let publish = prepare::<2>(&mut runtime, "publish", Mode::Publish, &bus);
    let send_unrouted = prepare::<3>(&mut runtime, "send-unrouted", Mode::Send, &unrouted);
    let publish_unrouted = prepare::<4>(&mut runtime, "publish-unrouted", Mode::Publish, &unrouted);
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(invoke).unwrap();
    api.endpoint(send).unwrap();
    api.endpoint(publish).unwrap();
    api.endpoint(send_unrouted).unwrap();
    api.endpoint(publish_unrouted).unwrap();

    let descriptors: Vec<_> = api.endpoint_descriptors().collect();
    let provenance = |mode, phase| json!({"contract": Work::NAME, "version": Work::VERSION, "mode": mode, "phase": phase});
    let api = api.build();
    for descriptor in &descriptors {
        assert_eq!(
            api.specification()["paths"][&descriptor.route]["post"]["operationId"],
            descriptor.operation_id
        );
        assert_eq!(descriptor.route, descriptor.declared_route);
        assert!(descriptor.requires_invoke_permission);
        assert!(descriptor.replay.is_none());
        let forwarding = match descriptor.name.as_str() {
            "invoke" => {
                assert_eq!(descriptor.resource.as_deref(), Some("Reply"));
                json!([
                    provenance("invoke", "handler"),
                    provenance("publish", "effect")
                ])
            }
            "send" | "send-unrouted" => json!([provenance("send", "handler")]),
            "publish" | "publish-unrouted" => json!([provenance("publish", "handler")]),
            other => panic!("unexpected mounted endpoint {other}"),
        };
        assert_eq!(
            serde_json::to_value(&descriptor.forwarding).unwrap(),
            forwarding
        );
    }
    assert_eq!(descriptors.len(), 5);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, api.router())
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let post = |name: &str| {
        client
            .post(format!("http://{address}/{name}"))
            .header("X-Tenant", "untrusted")
            .header("X-User", "untrusted")
    };
    for name in ["invoke", "send", "publish"] {
        assert_eq!(
            post(name).json(&5).send().await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            post(name)
                .bearer_auth("reader")
                .json(&5)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            post(name)
                .bearer_auth("writer")
                .json(&0)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
    assert_eq!(
        post("invoke")
            .bearer_auth("writer")
            .json(&6)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert!(deliveries.lock().unwrap().is_empty());

    let reply = post("invoke")
        .bearer_auth("writer")
        .json(&5)
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    assert_eq!(reply.json::<Reply>().await.unwrap(), Reply { result: 10 });
    for (name, value) in [("send", 7), ("publish", 8), ("publish-unrouted", 9)] {
        let response = post(name)
            .bearer_auth("writer")
            .json(&value)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert!(response.bytes().await.unwrap().is_empty());
    }
    assert_eq!(
        post("send-unrouted")
            .bearer_auth("writer")
            .json(&9)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let expected = [5, 7, 8].map(|value| (value, "verified".to_owned(), "operator".to_owned()));
    assert_eq!(deliveries.lock().unwrap().as_slice(), expected.as_slice());
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}
