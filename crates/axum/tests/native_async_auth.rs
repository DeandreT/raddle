//! Authentication and resource authorization at an actual native HTTP socket.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode, header};
use futures_util::future::BoxFuture;
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    AuthenticationFailure, Endpoint, EndpointContext, EndpointContract, EndpointOutput,
    EndpointRegistration, EndpointResponse, HttpMethod, NativeApiBuilder, Parameter,
    ParameterSource, Problem, RequestInput,
};
use raddle_axum::{Permission, Principal};
use schemars::JsonSchema;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::Notify;

#[derive(Default)]
struct Gate {
    entered: Notify,
    verified: Notify,
}

fn verify(
    headers: &HeaderMap,
    gate: Arc<Gate>,
) -> BoxFuture<'_, Result<Principal, AuthenticationFailure>> {
    Box::pin(async move {
        let permission = match headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
        {
            Some("Bearer fixture-await") => {
                gate.entered.notify_one();
                gate.verified.notified().await;
                Permission::Invoke
            }
            Some("Bearer fixture-member") => Permission::Invoke,
            Some("Bearer fixture-inspect") => Permission::Inspect,
            Some("Bearer fixture-unavailable") => return Err(AuthenticationFailure::Unavailable),
            _ => return Err(AuthenticationFailure::InvalidCredentials),
        };
        Principal::try_new("verified-tenant", "reader", [permission])
            .map_err(|_| AuthenticationFailure::InvalidCredentials)
    })
}

#[derive(Serialize, JsonSchema)]
struct Reply {
    tenant: Option<String>,
}

struct Viewer<const ANONYMOUS: bool> {
    binds: Arc<AtomicUsize>,
    handled: Arc<AtomicUsize>,
}

impl<const ANONYMOUS: bool> Endpoint for Viewer<ANONYMOUS> {
    type Input = Option<String>;
    type Resource = Reply;
    type Error = Problem;

    async fn bind(&self, request: &mut RequestInput) -> Result<Self::Input, Problem> {
        self.binds.fetch_add(1, Ordering::Relaxed);
        request.parameters.path("tenant")
    }

    async fn authorize(
        &self,
        context: &mut EndpointContext,
        tenant: &Self::Input,
    ) -> Result<(), Problem> {
        if !ANONYMOUS && context.principal().map(Principal::tenant) != tenant.as_deref() {
            return Err(Problem::new(StatusCode::FORBIDDEN));
        }
        Ok(())
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        _: Self::Input,
    ) -> Result<EndpointOutput<Reply>, Problem> {
        self.handled.fetch_add(1, Ordering::Relaxed);
        Ok(EndpointResponse::Json(Reply {
            tenant: context.principal().map(|p| p.tenant().to_owned()),
        })
        .into())
    }
}

#[tokio::test]
async fn async_verification_precedes_binding_and_separates_challenge_denial_and_unavailability() {
    let mut runtime = RuntimeBuilder::default();
    let mut protected = EndpointContract::new(HttpMethod::Get, "/private/{tenant}", "protected");
    protected.parameters.push(Parameter::typed::<String>(
        "tenant",
        ParameterSource::Path,
        true,
    ));
    let mut public = EndpointContract::new(HttpMethod::Get, "/public", "public");
    public.anonymous = true;
    let binds = Arc::new(AtomicUsize::new(0));
    let handled = Arc::new(AtomicUsize::new(0));
    let protected = EndpointRegistration::prepare(
        &mut runtime,
        protected,
        Viewer::<false> {
            binds: Arc::clone(&binds),
            handled: Arc::clone(&handled),
        },
    )
    .unwrap();
    let public = EndpointRegistration::prepare(
        &mut runtime,
        public,
        Viewer::<true> {
            binds: Arc::clone(&binds),
            handled: Arc::clone(&handled),
        },
    )
    .unwrap();
    let gate = Arc::new(Gate::default());
    let verifier_gate = Arc::clone(&gate);
    let mut api = NativeApiBuilder::new_async(runtime.build(), move |headers| {
        verify(headers, Arc::clone(&verifier_gate))
    });
    api.endpoint(protected).unwrap().endpoint(public).unwrap();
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
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let protected = format!("{base}/private/verified-tenant");
    let pending = tokio::spawn(
        client
            .get(&protected)
            .bearer_auth("fixture-await")
            .header("x-tenant", "forged")
            .send(),
    );
    tokio::time::timeout(Duration::from_secs(2), gate.entered.notified())
        .await
        .unwrap();
    assert_eq!(binds.load(Ordering::Relaxed), 0);
    assert_eq!(handled.load(Ordering::Relaxed), 0);
    gate.verified.notify_one();
    let verified = pending.await.unwrap().unwrap();
    assert_eq!(verified.status(), 200);
    assert_eq!(
        verified.json::<Value>().await.unwrap(),
        json!({"tenant":"verified-tenant"})
    );

    let missing = client.get(&protected).send().await.unwrap();
    assert_eq!(missing.status(), 401);
    assert_eq!(missing.headers()[header::WWW_AUTHENTICATE], "Bearer");
    let denied = client
        .get(&protected)
        .bearer_auth("fixture-inspect")
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 403);
    assert!(!denied.headers().contains_key(header::WWW_AUTHENTICATE));
    assert_eq!(binds.load(Ordering::Relaxed), 1);
    let wrong_tenant = client
        .get(format!("{base}/private/other-tenant"))
        .bearer_auth("fixture-member")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_tenant.status(), 403);
    assert_eq!(binds.load(Ordering::Relaxed), 2);
    assert_eq!(handled.load(Ordering::Relaxed), 1);

    for url in [&protected, &format!("{base}/public")] {
        let failed = client
            .get(url)
            .bearer_auth("fixture-unavailable")
            .send()
            .await
            .unwrap();
        assert_eq!(failed.status(), 503);
        assert!(!failed.headers().contains_key(header::WWW_AUTHENTICATE));
        let problem = failed.json::<Value>().await.unwrap();
        assert_eq!(problem["status"], 503);
        assert!(problem.get("detail").is_none());
    }
    assert_eq!(binds.load(Ordering::Relaxed), 2);
    let anonymous = client.get(format!("{base}/public")).send().await.unwrap();
    assert_eq!(anonymous.status(), 200);
    assert_eq!(
        anonymous.json::<Value>().await.unwrap(),
        json!({"tenant":null})
    );
    assert_eq!(handled.load(Ordering::Relaxed), 2);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}
