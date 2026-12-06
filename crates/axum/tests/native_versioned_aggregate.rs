//! Optimistic storage behavior through a mounted native HTTP endpoint.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode, header};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Codecs, WireMessage};
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, MissingEntity, NativeApiBuilder, Parameter, ParameterSource,
    Problem, ReplayMode, ReplayPolicy, ReplayScope, RequestInput, ResponseKind,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_postgres::Store;
use raddle_postgres::events::{Aggregate, EventError, EventStream, ExpectedRevision, Rehydrated};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::Barrier;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
enum CartEvent {
    Add(u32),
    Removed,
}

impl WireMessage for CartEvent {
    const NAME: &'static str = "fixture.cart.event";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Cart {
    units: u64,
    removed: bool,
}

impl Aggregate for Cart {
    const NAME: &'static str = "fixture.cart";
    const EPOCH: u32 = 1;
    type Event = CartEvent;

    fn apply(&mut self, event: CartEvent) -> Result<(), EventError> {
        match event {
            CartEvent::Add(units) => self.units += u64::from(units),
            CartEvent::Removed => self.removed = true,
        }
        Ok(())
    }
}

#[derive(Serialize, JsonSchema)]
struct View {
    units: u64,
    revision: u64,
}

#[derive(Deserialize, JsonSchema)]
struct Change {
    units: u32,
}

struct UpdateInput {
    id: Uuid,
    expected: u64,
    change: Change,
    current: Option<Rehydrated<Cart>>,
}

struct UpdateCart(Arc<Barrier>);

fn internal(_: impl std::error::Error) -> Problem {
    Problem::new(StatusCode::INTERNAL_SERVER_ERROR)
}

fn stream(context: &EndpointContext, id: Uuid) -> Result<EventStream, Problem> {
    let principal = context
        .principal()
        .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
    EventStream::for_aggregate::<Cart>(principal.tenant(), id).map_err(internal)
}

fn route_id(request: &RequestInput) -> Result<Uuid, Problem> {
    request
        .parameters
        .path::<Uuid>("id")?
        .filter(|id| !id.is_nil())
        .ok_or_else(|| Problem::new(StatusCode::NOT_FOUND))
}

impl Endpoint for UpdateCart {
    type Input = UpdateInput;
    type Resource = View;
    type Error = Problem;

    async fn bind(&self, request: &mut RequestInput) -> Result<UpdateInput, Problem> {
        let id = route_id(request)?;
        let expected = request
            .parameters
            .headers()
            .get(header::IF_MATCH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix('"')?.strip_suffix('"'))
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0 && *value <= i64::MAX as u64)
            .ok_or_else(|| Problem::new(StatusCode::PRECONDITION_REQUIRED))?;
        let change = request
            .json()
            .await?
            .ok_or_else(|| Problem::new(StatusCode::BAD_REQUEST))?;
        Ok(UpdateInput {
            id,
            expected,
            change,
            current: None,
        })
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        input: UpdateInput,
    ) -> Result<EndpointOutput<View>, Problem> {
        let mut current = input
            .current
            .ok_or_else(|| Problem::new(StatusCode::INTERNAL_SERVER_ERROR))?;
        if current.revision != input.expected {
            return Err(Problem::new(StatusCode::PRECONDITION_FAILED));
        }
        let stream = stream(context, input.id)?;
        if input.expected == 1 {
            self.0.wait().await;
        }
        let appended = context
            .scope()?
            .append_messages(
                &stream,
                ExpectedRevision::Exact(input.expected),
                &[CartEvent::Add(input.change.units)],
            )
            .await
            .map_err(|error| match error {
                EventError::RevisionConflict { .. } => {
                    Problem::new(StatusCode::PRECONDITION_FAILED)
                }
                _ => internal(error),
            })?;
        current
            .state
            .apply(CartEvent::Add(input.change.units))
            .map_err(internal)?;
        Ok(EndpointResponse::Json(View {
            units: current.state.units,
            revision: appended.revision,
        })
        .into())
    }

    fn body_schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(Change)).unwrap()
    }

    fn map_error(&self, problem: Problem) -> Problem {
        problem
    }
}

#[derive(Serialize, JsonSchema)]
struct History {
    revisions: Vec<u64>,
    units: u64,
}

struct ReadHistory(Store);

impl Endpoint for ReadHistory {
    type Input = Uuid;
    type Resource = History;
    type Error = Problem;

    async fn bind(&self, request: &mut RequestInput) -> Result<Uuid, Problem> {
        route_id(request)
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        id: Uuid,
    ) -> Result<EndpointOutput<History>, Problem> {
        let stream = stream(context, id)?;
        let mut scope = self.0.begin().await.map_err(internal)?;
        let Some(cart) = scope
            .rehydrate::<Cart>(&stream, &Codecs::default(), 16)
            .await
            .map_err(internal)?
        else {
            return Ok(EndpointResponse::Missing.into());
        };
        if cart.state.removed {
            return Ok(EndpointResponse::Missing.into());
        }
        let items = scope.load_events(&stream, 0, 16).await.map_err(internal)?;
        scope.rollback().await.map_err(internal)?;
        Ok(EndpointResponse::Json(History {
            revisions: items.into_iter().map(|event| event.revision).collect(),
            units: cart.state.units,
        })
        .into())
    }

    fn map_error(&self, problem: Problem) -> Problem {
        problem
    }
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    let tenant = match headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer fixture-a") => "account-a",
        Some("Bearer fixture-b") => "account-b",
        _ => return Err(ApiError::unauthorized()),
    };
    Principal::try_new(tenant, "buyer", [Permission::Invoke])
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn versioned_http_aggregate_write_has_one_winner_and_committed_history(pool: PgPool) {
    let store = Store::new(pool);
    store.migrate().await.unwrap();
    let id = Uuid::new_v4();
    let deleted = Uuid::new_v4();
    let primary = EventStream::for_aggregate::<Cart>("account-a", id).unwrap();
    let removed = EventStream::for_aggregate::<Cart>("account-a", deleted).unwrap();
    let mut initial = store.begin().await.unwrap();
    initial
        .append_messages(&primary, ExpectedRevision::NoStream, &[CartEvent::Add(10)])
        .await
        .unwrap();
    initial
        .append_messages(
            &removed,
            ExpectedRevision::NoStream,
            &[CartEvent::Add(1), CartEvent::Removed],
        )
        .await
        .unwrap();
    initial.commit(Utc::now()).await.unwrap();

    let path = Parameter::typed::<String>("id", ParameterSource::Path, true);
    let mut update = EndpointContract::new(HttpMethod::Put, "/carts/{id}", "update-cart");
    update.parameters.push(path.clone());
    update.body = BodyMode::Json {
        optional: false,
        max_bytes: 512,
    };
    update.replay = Some(ReplayPolicy {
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
    update
        .response_metadata
        .insert("412".into(), json!({"description":"Stale cart revision"}));
    let mut runtime = RuntimeBuilder::default();
    let lookup_store = store.clone();
    let update =
        EndpointRegistration::prepare(&mut runtime, update, UpdateCart(Arc::new(Barrier::new(2))))
            .unwrap()
            .require_entity(MissingEntity::NotFound, move |context, input| {
                let store = lookup_store.clone();
                Box::pin(async move {
                    let stream = stream(context, input.id)?;
                    let mut scope = store.begin().await.map_err(internal)?;
                    input.current = scope
                        .rehydrate::<Cart>(&stream, &Codecs::default(), 16)
                        .await
                        .map_err(internal)?
                        .filter(|cart| !cart.state.removed);
                    scope.rollback().await.map_err(internal)?;
                    Ok(input.current.is_some())
                })
            })
            .unwrap();
    let mut history = EndpointContract::new(HttpMethod::Get, "/carts/{id}/history", "cart-history");
    history.parameters.push(path);
    history.responses = vec![ResponseKind::Json, ResponseKind::Missing];
    let history = EndpointRegistration::prepare(&mut runtime, history, ReadHistory(store)).unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), authenticate);
    builder.endpoint(update).unwrap().endpoint(history).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, builder.build().router())
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let write = |id, token, key, units: u32| {
        client
            .put(format!("{base}/carts/{id}"))
            .bearer_auth(token)
            .header(header::IF_MATCH, "\"1\"")
            .header("idempotency-key", key)
            .json(&json!({"units":units}))
            .send()
    };
    let (saved, refused) = tokio::join!(
        write(id, "fixture-a", "first", 2),
        write(id, "fixture-a", "second", 3)
    );
    let (saved, refused) = (saved.unwrap(), refused.unwrap());
    let (saved, refused, winner, units) = if saved.status() == 200 {
        (saved, refused, "first", 2)
    } else {
        (refused, saved, "second", 3)
    };
    assert_eq!(saved.status(), 200);
    assert_eq!(refused.status(), 412);
    assert_eq!(
        saved.json::<Value>().await.unwrap(),
        json!({"units":10+units,"revision":2})
    );
    let replay = write(id, "fixture-a", winner, units).await.unwrap();
    assert_eq!(replay.status(), 200);
    assert_eq!(
        replay.json::<Value>().await.unwrap(),
        json!({"units":10+units,"revision":2})
    );

    for (target, actor, key) in [
        (id, "fixture-b", "other-tenant"),
        (deleted, "fixture-a", "removed"),
    ] {
        let reply = write(target, actor, key, 4).await.unwrap();
        assert_eq!(reply.status(), 404);
        assert!(reply.bytes().await.unwrap().is_empty());
    }
    let history = client
        .get(format!("{base}/carts/{id}/history"))
        .bearer_auth("fixture-a")
        .send()
        .await
        .unwrap();
    assert_eq!(
        history.json::<Value>().await.unwrap(),
        json!({"units":10+units,"revisions":[1,2]})
    );
    let hidden = client
        .get(format!("{base}/carts/{id}/history"))
        .bearer_auth("fixture-b")
        .send()
        .await
        .unwrap();
    assert_eq!(hidden.status(), 404);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[derive(Deserialize, JsonSchema)]
struct RevisionWrite {
    revision: u64,
    units: u32,
}

struct ConflictRoute<const EXCLUSIVE: bool> {
    store: Store,
    writers: Option<Arc<Barrier>>,
}

impl<const EXCLUSIVE: bool> Endpoint for ConflictRoute<EXCLUSIVE> {
    type Input = (Uuid, RevisionWrite);
    type Resource = u64;
    type Error = EventError;

    async fn bind(&self, request: &mut RequestInput) -> Result<Self::Input, Problem> {
        Ok((
            route_id(request)?,
            request
                .json()
                .await?
                .ok_or_else(|| Problem::invalid("body"))?,
        ))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        (id, write): Self::Input,
    ) -> Result<EndpointOutput<u64>, EventError> {
        let tenant = context
            .principal()
            .ok_or(EventError::Invalid("missing principal"))?
            .tenant();
        let stream = EventStream::for_aggregate::<Cart>(tenant, id)?;
        let mut scope = self.store.begin().await?;
        if let Some(writers) = &self.writers {
            writers.wait().await;
        }
        if EXCLUSIVE {
            sqlx::query(
                "SELECT 1 FROM raddle_event_streams WHERE tenant = $1 AND stream_id = $2 FOR UPDATE NOWAIT",
            )
            .bind(tenant)
            .bind(id)
            .execute(scope.connection())
            .await?;
        }
        let result = scope
            .append_messages(
                &stream,
                ExpectedRevision::Exact(write.revision),
                &[CartEvent::Add(write.units)],
            )
            .await?;
        scope.commit(Utc::now()).await?;
        Ok(EndpointResponse::Json(result.revision).into())
    }

    fn map_error(&self, error: EventError) -> Problem {
        let code = match &error {
            EventError::RevisionConflict { .. } => "revision_conflict",
            EventError::Database(sqlx::Error::Database(error))
                if EXCLUSIVE && error.code().as_deref() == Some("55P03") =>
            {
                "stream_locked"
            }
            _ => return internal(error),
        };
        let mut problem =
            Problem::new(StatusCode::CONFLICT).detail("The cart could not be updated");
        problem.extensions.insert("code".into(), json!(code));
        problem
    }

    fn body_schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(RevisionWrite)).unwrap()
    }
}

fn conflict_contract(name: &str) -> EndpointContract {
    let mut contract = EndpointContract::new(HttpMethod::Put, &format!("/{name}/{{id}}"), name);
    contract
        .parameters
        .push(Parameter::typed::<Uuid>("id", ParameterSource::Path, true));
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 512,
    };
    contract
}

async fn assert_conflict(response: reqwest::Response, code: &str) {
    assert_eq!(response.status(), 409);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/problem+json"
    );
    let body = response.json::<Value>().await.unwrap();
    assert_eq!(
        body,
        json!({
            "type": "about:blank", "title": "Conflict", "status": 409,
            "detail": "The cart could not be updated", "code": code,
        })
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a new disposable PostgreSQL cluster via DATABASE_URL"]
async fn native_conflict_factory_maps_revision_races_and_real_exclusive_lock_refusal(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let id = Uuid::new_v4();
    let stream = EventStream::for_aggregate::<Cart>("account-a", id).unwrap();
    let mut seed = store.begin().await.unwrap();
    seed.append_messages(&stream, ExpectedRevision::NoStream, &[CartEvent::Add(1)])
        .await
        .unwrap();
    seed.commit(Utc::now()).await.unwrap();

    let mut runtime = RuntimeBuilder::default();
    let optimistic = EndpointRegistration::prepare(
        &mut runtime,
        conflict_contract("optimistic"),
        ConflictRoute::<false> {
            store: store.clone(),
            writers: Some(Arc::new(Barrier::new(2))),
        },
    )
    .unwrap();
    let exclusive = EndpointRegistration::prepare(
        &mut runtime,
        conflict_contract("exclusive"),
        ConflictRoute::<true> {
            store: store.clone(),
            writers: None,
        },
    )
    .unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(optimistic)
        .unwrap()
        .endpoint(exclusive)
        .unwrap();
    let api = api.build();
    for path in ["/optimistic/{id}", "/exclusive/{id}"] {
        assert_eq!(
            api.specification()["paths"][path]["put"]["responses"]["409"]["content"]["application/problem+json"]
                ["schema"]["$ref"],
            "#/components/schemas/Problem"
        );
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, api.router())
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let write = |route: &str, revision: u64| {
        client
            .put(format!("{base}/{route}/{id}"))
            .bearer_auth("fixture-a")
            .json(&json!({"revision":revision,"units":1}))
            .send()
    };
    let (first, second) = tokio::join!(write("optimistic", 1), write("optimistic", 1));
    let (first, second) = (first.unwrap(), second.unwrap());
    let (winner, loser) = if first.status() == 200 {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(winner.status(), 200);
    assert_eq!(winner.json::<u64>().await.unwrap(), 2);
    assert_conflict(loser, "revision_conflict").await;

    let mut held = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM raddle_event_streams WHERE tenant=$1 AND stream_id=$2 FOR UPDATE")
        .bind("account-a")
        .bind(id)
        .execute(&mut *held)
        .await
        .unwrap();
    assert_conflict(write("exclusive", 2).await.unwrap(), "stream_locked").await;
    held.rollback().await.unwrap();
    let recovered = write("exclusive", 2)
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(recovered.json::<u64>().await.unwrap(), 3);

    // A real non-conflict store error must not be relabeled as a retryable 409.
    assert_eq!(write("exclusive", 0).await.unwrap().status(), 500);
    let mut read = store.begin().await.unwrap();
    let history = read.load_events(&stream, 0, 16).await.unwrap();
    read.rollback().await.unwrap();
    assert_eq!(
        history
            .iter()
            .map(|event| event.revision)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    stop.send(()).unwrap();
    server.await.unwrap();
    pool.close().await;
}
