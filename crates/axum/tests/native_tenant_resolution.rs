//! Tenant selection, independent membership, and persistence at mounted HTTP routes.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use axum::http::HeaderName;
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::native::{
    AuthenticationFailure, CacheEligibility, Endpoint, EndpointContext, EndpointContract,
    EndpointOutput, EndpointRegistration, EndpointResponse, HttpMethod, NativeApiBuilder,
    OutputCache, OutputCachePolicy, Parameter, ParameterSource, Problem, ReplayMode, ReplayPolicy,
    ReplayScope, RequestInput, Tenancy, TenantAccess, TenantResolution, TenantSource,
};
use raddle_axum::{Permission, Principal};
use raddle_postgres::{Delivery, DeliveryKind, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::{Notify, oneshot};
use uuid::Uuid;

const BUDGET: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
struct Selected {
    tenant: Option<String>,
    home: Option<String>,
    call: u32,
}

impl WireMessage for Selected {
    const NAME: &'static str = "http.tenant-selected";
    const VERSION: u32 = 1;
}

struct Route<const NUMBER: u8>(Arc<AtomicU32>);

impl<const NUMBER: u8> Endpoint for Route<NUMBER> {
    type Input = ();
    type Resource = Selected;
    type Error = Problem;

    async fn bind(&self, _: &mut RequestInput) -> Result<(), Problem> {
        Ok(())
    }

    async fn handle(
        &self,
        ctx: &mut EndpointContext,
        (): (),
    ) -> Result<EndpointOutput<Selected>, Problem> {
        let response = Selected {
            tenant: ctx.tenant().map(str::to_owned),
            home: ctx
                .principal()
                .map(|principal| principal.tenant().to_owned()),
            call: self.0.fetch_add(1, Ordering::SeqCst) + 1,
        };
        if NUMBER == 0 {
            let tenant = response.tenant.as_deref().unwrap();
            let work = Envelope::encode(&response).unwrap();
            ctx.scope()?
                .stage(
                    "http-tenant-test",
                    tenant,
                    &work,
                    &[Delivery::new(DeliveryKind::Remote, "outgoing", Utc::now())],
                )
                .await
                .unwrap();
        }
        Ok(EndpointResponse::Json(response).into())
    }
}

async fn authorize(principal: &Principal, tenant: &str) -> TenantAccess {
    tokio::task::yield_now().await;
    assert_eq!(principal.tenant(), "home");
    match tenant {
        "route" | "query" | "header-one" | "header-two" | "custom" | "domain" | "home"
        | "fallback" => TenantAccess::Allowed,
        "other" => TenantAccess::Denied,
        _ => TenantAccess::Unknown,
    }
}

fn register<const NUMBER: u8>(
    runtime: &mut RuntimeBuilder,
    contract: EndpointContract,
) -> EndpointRegistration<Route<NUMBER>> {
    EndpointRegistration::prepare(runtime, contract, Route(Arc::new(AtomicU32::new(0)))).unwrap()
}

async fn selected(response: reqwest::Response) -> Selected {
    assert_eq!(response.status(), 200);
    response.json().await.unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a disposable local PostgreSQL cluster via DATABASE_URL"]
async fn mounted_routes_authorize_selected_tenants_before_cache_replay_and_outbox(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let arrived = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let policy = TenantResolution::new(
        [
            TenantSource::route("account"),
            TenantSource::query("tenant"),
            TenantSource::header(HeaderName::from_static("x-tenant")),
            TenantSource::custom({
                let arrived = Arc::clone(&arrived);
                let resume = Arc::clone(&resume);
                move |request| {
                    let arrived = Arc::clone(&arrived);
                    let resume = Arc::clone(&resume);
                    Box::pin(async move {
                        if request.parameters.headers().contains_key("x-custom") {
                            arrived.notify_one();
                            resume.notified().await;
                            return Ok(Some("custom".to_owned()));
                        }
                        Ok(None)
                    })
                }
            }),
            TenantSource::subdomain("testing.local").unwrap(),
        ],
        |principal, tenant| Box::pin(authorize(principal, tenant)),
    )
    .unwrap();
    let mut required = EndpointContract::new(HttpMethod::Post, "/required/{account?}", "required");
    required.parameters.push(Parameter::typed::<String>(
        "account",
        ParameterSource::Path,
        false,
    ));
    required.tenancy = Tenancy::Required(policy.clone());
    required.replay = Some(ReplayPolicy {
        store,
        scope: ReplayScope {
            tenant: true,
            user: true,
            endpoint: true,
        },
        mode: ReplayMode::SameTransaction,
        ttl: Duration::from_secs(600),
        required: true,
    });
    let mut optional = EndpointContract::new(HttpMethod::Get, "/optional", "optional");
    optional.anonymous = true;
    optional.tenancy = Tenancy::Optional(policy.clone());
    let mut disabled = EndpointContract::new(HttpMethod::Get, "/global", "global");
    disabled.tenancy = Tenancy::Disabled;
    let mut default = EndpointContract::new(HttpMethod::Get, "/default", "default");
    default.tenancy = Tenancy::Required(
        TenantResolution::new(
            [
                TenantSource::fallback("fallback"),
                TenantSource::verified_principal(),
            ],
            |principal, tenant| Box::pin(authorize(principal, tenant)),
        )
        .unwrap(),
    );
    let mut verified = EndpointContract::new(HttpMethod::Get, "/verified", "verified");
    verified.tenancy = Tenancy::Required(
        TenantResolution::new(
            [
                TenantSource::verified_principal(),
                TenantSource::fallback("fallback"),
            ],
            |principal, tenant| Box::pin(authorize(principal, tenant)),
        )
        .unwrap(),
    );
    let mut cached = EndpointContract::new(HttpMethod::Get, "/cached", "cached");
    cached.tenancy = Tenancy::Required(policy);
    cached.output_cache = Some(OutputCachePolicy {
        store: OutputCache::new(8, 4096).unwrap(),
        ttl: Duration::from_secs(60),
        vary_query: vec![],
        vary_headers: vec![],
        tags: vec![],
        eligibility: CacheEligibility::AuthenticatedPartition,
    });
    let mut runtime = RuntimeBuilder::default();
    let required = register::<0>(&mut runtime, required);
    let optional = register::<1>(&mut runtime, optional);
    let disabled = register::<2>(&mut runtime, disabled);
    let default = register::<3>(&mut runtime, default);
    let verified = register::<4>(&mut runtime, verified);
    let cached = register::<5>(&mut runtime, cached);
    let mut api = NativeApiBuilder::new_async(runtime.build(), |headers| {
        Box::pin(async move {
            if headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                == Some("Bearer test")
            {
                return Principal::try_new("home", "member", [Permission::Invoke])
                    .map_err(|_| AuthenticationFailure::InvalidCredentials);
            }
            Err(AuthenticationFailure::InvalidCredentials)
        })
    });
    api.endpoint(required)
        .unwrap()
        .endpoint(optional)
        .unwrap()
        .endpoint(disabled)
        .unwrap()
        .endpoint(default)
        .unwrap()
        .endpoint(verified)
        .unwrap()
        .endpoint(cached)
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (shutdown, stop) = oneshot::channel();
    let router = api.build().router();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stop.await;
            })
            .await
    });
    let client = reqwest::Client::builder().timeout(BUDGET).build().unwrap();
    let post = |path: &str, key: &str| {
        client
            .post(format!("{base}{path}"))
            .bearer_auth("test")
            .header("idempotency-key", key)
    };
    let get = |path: &str| client.get(format!("{base}{path}")).bearer_auth("test");

    let via_path = selected(
        post("/required/route?tenant=query", "route")
            .header("x-tenant", "other")
            .header("x-custom", "unused")
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(via_path.tenant.as_deref(), Some("route"));
    assert_eq!(via_path.home.as_deref(), Some("home"));
    let via_query = selected(
        post("/required?tenant=query", "query")
            .header("x-tenant", "other")
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(via_query.tenant.as_deref(), Some("query"));
    let missing = post("/required", "missing").send().await.unwrap();
    assert_eq!(missing.status(), 400);
    assert_eq!(
        missing.json::<serde_json::Value>().await.unwrap()["detail"],
        "Tenant selection is required"
    );
    let unknown = post("/required/undefined?tenant=query", "unknown")
        .send()
        .await
        .unwrap();
    assert_eq!(unknown.status(), 404);
    assert_eq!(
        unknown.json::<serde_json::Value>().await.unwrap()["detail"],
        "Tenant is unknown"
    );
    assert_eq!(
        post("/required/other?tenant=query", "denied")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        post("/required?tenant=query&tenant=other", "duplicate")
            .header("x-tenant", "header-one")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(
        client
            .get(format!("{base}/optional?tenant=query"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        selected(client.get(format!("{base}/optional")).send().await.unwrap())
            .await
            .tenant,
        None
    );
    assert_eq!(
        selected(get("/global?tenant=other").send().await.unwrap())
            .await
            .tenant,
        None
    );
    assert_eq!(
        selected(get("/default").send().await.unwrap())
            .await
            .tenant
            .as_deref(),
        Some("fallback")
    );
    assert_eq!(
        selected(get("/verified").send().await.unwrap())
            .await
            .tenant
            .as_deref(),
        Some("home")
    );
    assert_eq!(
        selected(
            get("/optional")
                .header("host", "domain.testing.local")
                .send()
                .await
                .unwrap()
        )
        .await
        .tenant
        .as_deref(),
        Some("domain")
    );
    assert_eq!(
        selected(
            get("/optional")
                .header("x-forwarded-host", "domain.testing.local")
                .send()
                .await
                .unwrap()
        )
        .await
        .tenant,
        None
    );

    let waiting = post("/required", "async").header("x-custom", "hold").send();
    tokio::pin!(waiting);
    tokio::select! {
        _ = &mut waiting => panic!("endpoint completed before asynchronous tenant selection"),
        () = arrived.notified() => {}
    }
    resume.notify_one();
    assert_eq!(
        selected(waiting.await.unwrap()).await.tenant.as_deref(),
        Some("custom")
    );

    let mut outcomes = Vec::new();
    for tenant in ["header-one", "header-two", "header-one"] {
        outcomes.push(
            selected(
                post("/required", "shared")
                    .header("x-tenant", tenant)
                    .send()
                    .await
                    .unwrap(),
            )
            .await,
        );
    }
    assert_eq!(outcomes[0].tenant.as_deref(), Some("header-one"));
    assert_eq!(outcomes[1].tenant.as_deref(), Some("header-two"));
    assert_eq!(outcomes[0], outcomes[2]);
    assert_ne!(outcomes[0].call, outcomes[1].call);
    let mut cached_outcomes = Vec::new();
    for tenant in ["header-one", "header-two", "header-one"] {
        cached_outcomes.push(
            selected(
                get("/cached")
                    .header("x-tenant", tenant)
                    .send()
                    .await
                    .unwrap(),
            )
            .await,
        );
    }
    assert_eq!(cached_outcomes[0].tenant.as_deref(), Some("header-one"));
    assert_eq!(cached_outcomes[1].tenant.as_deref(), Some("header-two"));
    assert_eq!(cached_outcomes[0], cached_outcomes[2]);
    let persisted: Vec<(String, Uuid, Vec<u8>)> = sqlx::query_as(
        "SELECT tenant, message_id, envelope FROM raddle_jobs WHERE destination='outgoing' ORDER BY tenant",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(
        persisted
            .iter()
            .map(|(tenant, _, _)| tenant.as_str())
            .collect::<Vec<_>>(),
        ["custom", "header-one", "header-two", "query", "route"]
    );
    for (tenant, id, bytes) in persisted {
        let envelope = Envelope::from_slice(&bytes, Default::default()).unwrap();
        assert_eq!(envelope.id(), id);
        assert_eq!(
            envelope.decode::<Selected>().unwrap().tenant.as_deref(),
            Some(tenant.as_str())
        );
    }
    let replayed: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_http_responses WHERE key = 'shared'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(replayed, 2);
    shutdown.send(()).unwrap();
    tokio::time::timeout(BUDGET, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
}
