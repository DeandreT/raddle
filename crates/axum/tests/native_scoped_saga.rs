//! PostgreSQL saga state and outgoing continuation through native HTTP.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Problem, ReplayMode, ReplayPolicy, ReplayScope,
    RequestInput, ResponseKind,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_postgres::{
    CorrelationKey, Delivery, DeliveryKind, HandlerFailure, RetryPolicy, SagaInitialization,
    SagaState, Store, Worker,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
struct Reservation {
    id: String,
    completed: bool,
}

impl SagaState for Reservation {
    const NAME: &'static str = "fixture.reservation";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Complete(String);

impl WireMessage for Complete {
    const NAME: &'static str = "fixture.reservation-complete";
    const VERSION: u32 = 1;
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    let tenant = match headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer owner") => "owner",
        Some("Bearer other") => "other",
        _ => return Err(ApiError::unauthorized()),
    };
    Principal::try_new(tenant, "http-user", [Permission::Invoke])
}

fn internal(_: impl std::error::Error) -> Problem {
    Problem::new(StatusCode::INTERNAL_SERVER_ERROR)
}

struct Reserve<const EMPTY: bool>;

impl<const EMPTY: bool> Endpoint for Reserve<EMPTY> {
    type Input = String;
    type Resource = Reservation;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<String, Problem> {
        input
            .json()
            .await?
            .ok_or_else(|| Problem::new(StatusCode::BAD_REQUEST))
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        id: String,
    ) -> Result<EndpointOutput<Reservation>, Problem> {
        let initial = Reservation {
            id: id.clone(),
            completed: false,
        };
        let entity = initial.clone();
        let response = if EMPTY {
            EndpointResponse::Empty
        } else {
            EndpointResponse::Json(initial)
        };
        let mut output = EndpointOutput::from(response);
        output.effects.push(Box::new(move |context| {
            Box::pin(async move {
                let principal = context
                    .principal()
                    .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
                let tenant = principal.tenant().to_owned();
                let source = principal.subject().to_owned();
                let scope = context.scope()?;
                scope
                    .saga(&tenant, &id, || entity)
                    .await
                    .map_err(internal)?;
                let signal = Envelope::encode(&Complete(id)).map_err(internal)?;
                let due = Utc::now();
                scope
                    .stage(
                        &source,
                        &tenant,
                        &signal,
                        &[Delivery::new(DeliveryKind::Local, "complete", due)],
                    )
                    .await
                    .map_err(internal)?;
                Ok(())
            })
        }));
        Ok(output)
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }
}

struct View(PgPool);

impl Endpoint for View {
    type Input = String;
    type Resource = Reservation;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<String, Problem> {
        input.parameters.query("id", String::new())
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        id: String,
    ) -> Result<EndpointOutput<Reservation>, Problem> {
        let principal = context
            .principal()
            .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
        let state: Option<sqlx::types::Json<Reservation>> = sqlx::query_scalar(
            "SELECT state FROM raddle_sagas WHERE tenant=$1 AND kind=$2 AND correlation=$3",
        )
        .bind(principal.tenant())
        .bind(Reservation::NAME)
        .bind(id)
        .fetch_optional(&self.0)
        .await
        .map_err(internal)?;
        Ok(state
            .map_or(EndpointResponse::Missing, |state| {
                EndpointResponse::Json(state.0)
            })
            .into())
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }
}

fn registration<const EMPTY: bool>(
    runtime: &mut RuntimeBuilder,
    store: &Store,
    path: &str,
    name: &str,
) -> EndpointRegistration<Reserve<EMPTY>> {
    let mut contract = EndpointContract::new(HttpMethod::Post, path, name);
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 1024,
    };
    contract.responses = vec![if EMPTY {
        ResponseKind::Empty
    } else {
        ResponseKind::Json
    }];
    contract.replay = Some(ReplayPolicy {
        store: store.clone(),
        scope: ReplayScope {
            tenant: true,
            user: true,
            endpoint: true,
        },
        mode: ReplayMode::SameTransaction,
        required: true,
        ttl: Duration::from_secs(60),
    });
    EndpointRegistration::prepare(runtime, contract, Reserve::<EMPTY>).unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn native_http_saga_effects_and_body_commit_once_then_continue(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION fixture_saga_commit_failure() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'private saga diagnostic'; END; $$;
         CREATE CONSTRAINT TRIGGER fixture_saga_commit_failure AFTER INSERT ON raddle_sagas
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.correlation = 'blocked')
         EXECUTE FUNCTION fixture_saga_commit_failure();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut runtime = RuntimeBuilder::default();
    let with_body = registration::<false>(&mut runtime, &store, "/reserve", "reserve");
    let without_body = registration::<true>(&mut runtime, &store, "/quiet", "quiet");
    let mut read_contract = EndpointContract::new(HttpMethod::Get, "/view", "view");
    read_contract.responses = vec![ResponseKind::Json, ResponseKind::Missing];
    let view =
        EndpointRegistration::prepare(&mut runtime, read_contract, View(pool.clone())).unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(with_body)
        .unwrap()
        .endpoint(without_body)
        .unwrap()
        .endpoint(view)
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, api.build().router())
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let post = |path: &str, id: &str| {
        client
            .post(format!("http://{address}{path}"))
            .bearer_auth("owner")
            .header("Idempotency-Key", id)
            .header("X-Tenant", "other")
            .json(id)
    };
    let get = |token: &str, id: &str| {
        client
            .get(format!("http://{address}/view?id={id}"))
            .bearer_auth(token)
            .header("X-Tenant", "owner")
    };
    let counts = || {
        sqlx::query_as::<_, (i64, i64)>(
        "SELECT (SELECT count(*) FROM raddle_sagas), (SELECT count(*) FROM raddle_jobs WHERE tenant='owner' AND destination='complete')",
    ).fetch_one(&pool)
    };
    for _ in 0..2 {
        let response = post("/reserve", "with-body").send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response.json::<Reservation>().await.unwrap(),
            Reservation {
                id: "with-body".into(),
                completed: false
            }
        );
    }
    assert_eq!(counts().await.unwrap(), (1, 1));
    let quiet = post("/quiet", "without-body").send().await.unwrap();
    assert_eq!(quiet.status(), 204);
    assert!(quiet.bytes().await.unwrap().is_empty());
    let blocked = post("/reserve", "blocked").send().await.unwrap();
    assert_eq!(blocked.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        !blocked
            .text()
            .await
            .unwrap()
            .contains("private saga diagnostic")
    );
    assert_eq!(counts().await.unwrap(), (2, 2));
    assert_eq!(
        get("other", "with-body").send().await.unwrap().status(),
        404
    );
    assert_eq!(get("owner", "blocked").send().await.unwrap().status(), 404);

    let mut worker = Worker::new(store, RetryPolicy::default());
    worker
        .handle_saga::<Complete, Reservation, _, _>(
            "complete",
            Codecs::default(),
            |message| CorrelationKey::new(&message.0).map_err(|_| HandlerFailure::Reject),
            SagaInitialization::ExistingOnly,
            |_, saga, _| {
                Box::pin(async move {
                    saga.state_mut().completed = true;
                    saga.finish();
                    Ok(())
                })
            },
        )
        .unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 2);
    for id in ["with-body", "without-body"] {
        let response = get("owner", id).send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response.json::<Reservation>().await.unwrap(),
            Reservation {
                id: id.into(),
                completed: true
            }
        );
    }
    assert_eq!(counts().await.unwrap(), (2, 2));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_sagas WHERE tenant='owner' AND completed AND revision=1"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        2
    );
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    pool.close().await;
}
