//! Explicit native request metadata flowing into a committed event and delivery.
#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{Next, from_fn};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::native::{
    BindingPolicy, BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput,
    EndpointRegistration, EndpointResponse, HttpMethod, NativeApiBuilder, Problem, ReplayMode,
    ReplayPolicy, ReplayScope, RequestInput, ResponseKind,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_postgres::events::{EventStream, ExpectedRevision};
use raddle_postgres::{Delivery, DeliveryKind, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::span::{Attributes, Id, Record};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::{Layer, Registry};
use uuid::Uuid;

const CORRELATION: &str = "x-correlation-id";

#[derive(Deserialize, Serialize)]
struct Reserve {
    stream: Uuid,
    seats: u32,
}

#[derive(Deserialize, Serialize)]
struct Reserved {
    actor: String,
    seats: u32,
}

impl WireMessage for Reserved {
    const NAME: &'static str = "fixture.http-reserved";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Confirm(u32);

impl WireMessage for Confirm {
    const NAME: &'static str = "fixture.http-confirm";
    const VERSION: u32 = 1;
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    match headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer fixture-writer") => {
            Principal::try_new("account-a", "member-a", [Permission::Invoke])
        }
        _ => Err(ApiError::unauthorized()),
    }
}

fn internal(_: impl std::error::Error) -> Problem {
    Problem::new(StatusCode::INTERNAL_SERVER_ERROR)
}

struct RecordReservation;

#[derive(Default)]
struct RequestTrace {
    active: HashMap<Id, TraceFields>,
    finished: Vec<TraceFields>,
}

#[derive(Default)]
struct TraceFields {
    values: HashMap<&'static str, String>,
    committed: bool,
}

impl Visit for TraceFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.values.insert(field.name(), format!("{value:?}"));
    }
}

struct CollectRequestTrace(Arc<Mutex<RequestTrace>>);

impl<S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>> Layer<S>
    for CollectRequestTrace
{
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, _: Context<'_, S>) {
        if attributes.metadata().name() == "native_http_request" {
            let mut fields = TraceFields::default();
            attributes.record(&mut fields);
            self.0.lock().unwrap().active.insert(id.clone(), fields);
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, _: Context<'_, S>) {
        if let Some(fields) = self.0.lock().unwrap().active.get_mut(id) {
            values.record(fields);
        }
    }

    fn on_event(&self, event: &tracing::Event<'_>, context: Context<'_, S>) {
        if event.metadata().target() == "fixture_reservation_committed" {
            let span = context.event_span(event).unwrap();
            assert_eq!(span.name(), "native_http_request");
            self.0
                .lock()
                .unwrap()
                .active
                .get_mut(&span.id())
                .unwrap()
                .committed = true;
        }
    }

    fn on_close(&self, id: Id, _: Context<'_, S>) {
        let mut traces = self.0.lock().unwrap();
        if let Some(fields) = traces.active.remove(&id) {
            traces.finished.push(fields);
        }
    }
}

struct DeliveryWriter<'a> {
    principal: &'a Principal,
    scope: &'a mut Scope<'static>,
}

impl DeliveryWriter<'_> {
    async fn confirm(&mut self, follow_up: &Envelope) -> Result<(), Problem> {
        self.scope
            .stage(
                self.principal.subject(),
                self.principal.tenant(),
                follow_up,
                &[Delivery::new(DeliveryKind::Local, "confirm", Utc::now())],
            )
            .await
            .map_err(internal)?;
        Ok(())
    }
}

impl Endpoint for RecordReservation {
    type Input = (Reserve, Uuid);
    type Resource = ();
    type Error = Problem;

    async fn bind(&self, request: &mut RequestInput) -> Result<Self::Input, Problem> {
        let correlation = request
            .parameters
            .header_optional(CORRELATION, None)?
            .filter(|id: &Uuid| !id.is_nil())
            .ok_or_else(|| Problem::new(StatusCode::BAD_REQUEST))?;
        let body = request
            .json()
            .await?
            .ok_or_else(|| Problem::new(StatusCode::BAD_REQUEST))?;
        Ok((body, correlation))
    }

    async fn authorize(
        &self,
        context: &mut EndpointContext,
        (reservation, correlation): &Self::Input,
    ) -> Result<(), Problem> {
        assert!(
            context.scope().is_err(),
            "the request opened a business session before authorization"
        );
        if reservation.seats == 0 {
            return Err(Problem::new(StatusCode::FORBIDDEN));
        }
        context.record_trace_correlation(*correlation);
        Ok(())
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        (reservation, correlation): Self::Input,
    ) -> Result<EndpointOutput<()>, Problem> {
        let principal = context
            .principal()
            .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?
            .clone();
        let stream = EventStream::new(principal.tenant(), reservation.stream, "reservations", 1)
            .map_err(internal)?;
        let event = Envelope::encode(&Reserved {
            actor: principal.subject().to_owned(),
            seats: reservation.seats,
        })
        .and_then(|envelope| envelope.correlated(correlation, Uuid::new_v4()))
        .map_err(internal)?;
        let follow_up = Envelope::encode(&Confirm(reservation.seats))
            .and_then(|envelope| envelope.correlated(correlation, event.id()))
            .map_err(internal)?;
        let scope = context.scope()?;
        scope
            .append_events(&stream, ExpectedRevision::NoStream, &[event])
            .await
            .map_err(internal)?;
        DeliveryWriter {
            principal: &principal,
            scope,
        }
        .confirm(&follow_up)
        .await?;
        Ok(EndpointResponse::Empty.into())
    }

    async fn after_commit(&self, context: &mut EndpointContext) -> Result<(), Problem> {
        assert!(
            context.scope().is_err(),
            "the committed business session remained available"
        );
        assert_eq!(context.principal().unwrap().subject(), "member-a");
        tracing::debug!(target: "fixture_reservation_committed", "reservation committed");
        Ok(())
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn mounted_http_authorizes_before_session_and_nested_writer_uses_the_same_transaction(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let mut contract = EndpointContract::new(HttpMethod::Post, "/reserve", "reserve");
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 1024,
    };
    contract.header_policy = BindingPolicy::Strict;
    contract.responses = vec![ResponseKind::Empty];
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
    let mut runtime = RuntimeBuilder::default();
    let endpoint =
        EndpointRegistration::prepare(&mut runtime, contract, RecordReservation).unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(endpoint).unwrap();
    let traces = Arc::new(Mutex::new(RequestTrace::default()));
    let trace_subscriber =
        tracing::Dispatch::new(Registry::default().with(CollectRequestTrace(Arc::clone(&traces))));
    let router = api
        .build()
        .router()
        .layer(from_fn(move |request: Request, next: Next| {
            let trace_subscriber = trace_subscriber.clone();
            async move { next.run(request).with_subscriber(trace_subscriber).await }
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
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
    let reservation = Reserve {
        stream: Uuid::new_v4(),
        seats: 5,
    };
    let correlation = Uuid::new_v4();
    let post_body = |body: &Reserve| {
        client
            .post(format!("http://{address}/reserve"))
            .header("Idempotency-Key", "reservation")
            .header("x-user", "spoofed-user")
            .header("x-tenant", "spoofed-tenant")
            .json(body)
    };
    let post = || post_body(&reservation);
    // A request that needs a session cannot acquire one until these are dropped.
    let mut occupied = Vec::new();
    for _ in 0..pool.options().get_max_connections() {
        occupied.push(pool.acquire().await.unwrap());
    }
    assert_eq!(
        post()
            .header(CORRELATION, correlation.to_string())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        post()
            .bearer_auth("fixture-writer")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let unauthorized_resource = Reserve {
        stream: reservation.stream,
        seats: 0,
    };
    assert_eq!(
        post_body(&unauthorized_resource)
            .bearer_auth("fixture-writer")
            .header(CORRELATION, correlation.to_string())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        post()
            .bearer_auth("fixture-writer")
            .header(CORRELATION, "invalid")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        post()
            .bearer_auth("fixture-writer")
            .header(CORRELATION, correlation.to_string())
            .header(CORRELATION, Uuid::new_v4().to_string())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    drop(occupied);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_events")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    for _ in 0..2 {
        let response = post()
            .bearer_auth("fixture-writer")
            .header(CORRELATION, correlation.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert!(response.bytes().await.unwrap().is_empty());
    }
    let mut scope = store.begin().await.unwrap();
    let stream = EventStream::new("account-a", reservation.stream, "reservations", 1).unwrap();
    let records = scope.load_events(&stream, 0, 4).await.unwrap();
    let [record] = records.as_slice() else {
        panic!("expected one committed event")
    };
    let event = record.envelope.decode::<Reserved>().unwrap();
    assert_eq!(event.actor, "member-a");
    assert_eq!(event.seats, 5);
    assert_eq!(record.envelope.correlation_id(), Some(correlation));
    assert!(record.envelope.causation_id().is_some());
    let spoofed =
        EventStream::new("spoofed-tenant", reservation.stream, "reservations", 1).unwrap();
    assert!(scope.load_events(&spoofed, 0, 4).await.unwrap().is_empty());
    scope.rollback().await.unwrap();
    let jobs = sqlx::query_as::<_, (String, String, Vec<u8>)>(
        "SELECT tenant, source, envelope FROM raddle_jobs WHERE destination='confirm'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let [(tenant, source, bytes)] = jobs.as_slice() else {
        panic!("expected one committed delivery")
    };
    assert_eq!(tenant, "account-a");
    assert_eq!(source, "member-a");
    let follow_up = Envelope::from_slice(bytes, Default::default()).unwrap();
    assert_eq!(follow_up.decode::<Confirm>().unwrap().0, 5);
    assert_eq!(follow_up.correlation_id(), Some(correlation));
    assert_eq!(follow_up.causation_id(), Some(record.envelope.id()));
    let transaction: (String, String, String) = sqlx::query_as(
        "SELECT e.xmin::text, j.xmin::text, r.xmin::text
         FROM raddle_events AS e, raddle_jobs AS j, raddle_http_responses AS r
         WHERE e.stream_id=$1 AND j.destination='confirm' AND r.key='reservation'",
    )
    .bind(reservation.stream)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        transaction.0, transaction.1,
        "nested delivery writer did not share the event transaction"
    );
    assert_eq!(
        transaction.0, transaction.2,
        "response replay did not share the transaction"
    );
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    pool.close().await;
    let traces = traces.lock().unwrap();
    let committed: Vec<_> = traces
        .finished
        .iter()
        .filter(|trace| trace.committed)
        .collect();
    let [committed] = committed.as_slice() else {
        panic!("exactly one request must commit");
    };
    assert_eq!(committed.values["endpoint"], "\"reserve\"");
    assert_eq!(committed.values["method"], "\"POST\"");
    assert_eq!(committed.values["authenticated"], "true");
    assert_eq!(committed.values["correlation_id"], correlation.to_string());
    assert_eq!(
        traces
            .finished
            .iter()
            .filter(|trace| trace.values.contains_key("correlation_id"))
            .count(),
        2,
        "only the authorized request and its replay may record the selected ID"
    );
}
