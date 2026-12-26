//! A mounted application uses the authorized tenant, not the identity's home
//! tenant, for both business history and remote custody.
#![allow(clippy::unwrap_used)]

use axum::http::{HeaderMap, HeaderName, StatusCode};
use chrono::Utc;
use raddle::{
    RuntimeBuilder,
    wire::{Envelope, WireMessage},
};
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Problem, ReplayMode, ReplayPolicy, ReplayScope,
    RequestInput, Tenancy, TenantAccess, TenantResolution, TenantSource,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_postgres::events::{EventError, EventStream, ExpectedRevision};
use raddle_postgres::{Delivery, DeliveryKind, Store};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::PgPool;
use std::time::Duration;
use uuid::Uuid;

const BUDGET: Duration = Duration::from_secs(10);

#[derive(Deserialize, Serialize)]
struct Note(String);

impl WireMessage for Note {
    const NAME: &'static str = "fixture.note-created";
    const VERSION: u32 = 1;
}

#[derive(Deserialize)]
enum Command {
    Add(String),
    Read,
    Refuse(String),
}

struct Notes(Uuid);

impl Endpoint for Notes {
    type Input = Command;
    type Resource = Vec<String>;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<Command, Problem> {
        input.json().await?.ok_or_else(|| Problem::invalid("body"))
    }

    async fn handle(
        &self,
        ctx: &mut EndpointContext,
        command: Command,
    ) -> Result<EndpointOutput<Vec<String>>, Problem> {
        let tenant = ctx.tenant().unwrap().to_owned();
        let stream = EventStream::new(&tenant, self.0, "notes", 1).unwrap();
        let scope = ctx.scope()?;
        // This application chooses its isolation level for the shared scope.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(scope.connection())
            .await
            .unwrap();
        let identity =
            "SELECT pg_backend_pid(), txid_current(), current_setting('transaction_isolation')";
        let handler: (i32, i64, String) = sqlx::query_as(identity)
            .fetch_one(scope.connection())
            .await
            .unwrap();
        assert_eq!(handler.2, "serializable");
        let refuse = matches!(command, Command::Refuse(_));
        if let Command::Add(text) | Command::Refuse(text) = command {
            let expected = if refuse {
                ExpectedRevision::Exact(1)
            } else {
                ExpectedRevision::NoStream
            };
            let note = Note(text);
            let event = Envelope::encode(&note).unwrap();
            let outgoing = Envelope::encode(&note)
                .unwrap()
                .correlated(self.0, event.id())
                .unwrap();
            match scope.append_events(&stream, expected, &[event]).await {
                Ok(append) => assert_eq!(append.revision, if refuse { 2 } else { 1 }),
                Err(EventError::RevisionConflict {
                    expected: ExpectedRevision::NoStream,
                    actual: 1,
                }) => {
                    return Err(Problem::new(StatusCode::CONFLICT).detail("Stream already exists"));
                }
                Err(error) => panic!("unexpected append failure: {error}"),
            }
            let writer = ctx.scope()?;
            let jobs = writer
                .stage(
                    "notes",
                    &tenant,
                    &outgoing,
                    &[Delivery::new(DeliveryKind::Remote, "notify", Utc::now())],
                )
                .await
                .unwrap();
            let [job_id] = jobs.as_slice() else {
                panic!("expected one staged delivery");
            };
            let staged: Uuid = sqlx::query_scalar(
                "SELECT id FROM raddle_jobs WHERE tenant=$1 AND message_id=$2
                 AND source='notes' AND kind='remote' AND destination='notify'",
            )
            .bind(&tenant)
            .bind(outgoing.id())
            .fetch_one(writer.connection())
            .await
            .unwrap();
            assert_eq!(staged, *job_id);
            assert_ne!(staged, outgoing.id());
            let outbox: (i32, i64, String) = sqlx::query_as(identity)
                .fetch_one(writer.connection())
                .await
                .unwrap();
            assert_eq!(handler, outbox);
            if refuse {
                return Err(Problem::new(StatusCode::CONFLICT).detail("Refused after staging"));
            }
        }
        let records = ctx.scope()?.load_events(&stream, 0, 4).await.unwrap();
        let notes: Vec<String> = records
            .iter()
            .map(|r| r.envelope.decode::<Note>().unwrap().0)
            .collect();
        Ok(EndpointResponse::Json(notes).into())
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn authorized_notes_and_remote_outbox_commit_or_rollback_together(pool: PgPool) {
    tokio::time::timeout(Duration::from_secs(120), exercise(pool))
        .await
        .unwrap();
}

async fn exercise(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let stream = Uuid::new_v4();
    let mut contract = EndpointContract::new(HttpMethod::Post, "/notes", "notes");
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 1024,
    };
    contract.tenancy = Tenancy::Required(
        TenantResolution::new(
            [
                TenantSource::query("tenant"),
                TenantSource::header(HeaderName::from_static("x-tenant")),
            ],
            |principal, tenant| {
                Box::pin(async move {
                    if matches!(
                        (principal.subject(), tenant),
                        ("alice", "green") | ("bob", "blue")
                    ) {
                        TenantAccess::Allowed
                    } else {
                        TenantAccess::Denied
                    }
                })
            },
        )
        .unwrap(),
    );
    // No idempotency key: enroll the normal business scope without a replay hit.
    contract.replay = Some(ReplayPolicy {
        store,
        scope: ReplayScope {
            tenant: true,
            user: true,
            endpoint: true,
        },
        mode: ReplayMode::SameTransaction,
        required: false,
        ttl: BUDGET,
    });
    let mut runtime = RuntimeBuilder::default();
    let endpoint = EndpointRegistration::prepare(&mut runtime, contract, Notes(stream)).unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), |headers: &HeaderMap| {
        let member = match headers.get("authorization").and_then(|v| v.to_str().ok()) {
            Some("Bearer green-member") => "alice",
            Some("Bearer blue-member") => "bob",
            _ => return Err(ApiError::unauthorized()),
        };
        Principal::try_new("home", member, [Permission::Invoke])
    });
    api.endpoint(endpoint).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/notes", listener.local_addr().unwrap());
    let router = api.build().router();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(BUDGET)
        .build()
        .unwrap();
    let post = |member: &str, tenant: &str| {
        let request = client.post(&url).bearer_auth(format!("{member}-member"));
        if member == "green" {
            request.query(&[("tenant", tenant)])
        } else {
            request.header("x-tenant", tenant)
        }
    };
    for (tenant, text) in [("green", "fern"), ("blue", "sky")] {
        let response = post(tenant, tenant)
            .json(&json!({"Add":text}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.json::<Vec<String>>().await.unwrap(), [text]);
    }
    assert_eq!(
        post("green", "blue")
            .json("Read")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let committed = history(&pool, stream).await;
    // A stale create fails before staging. The independent refusal appends at
    // the correct revision and stages a job before returning an error.
    for (command, detail) in [
        (json!({"Add":"stale"}), "Stream already exists"),
        (json!({"Refuse":"lost"}), "Refused after staging"),
    ] {
        let response = post("green", "green").json(&command).send().await.unwrap();
        assert_eq!(response.status(), 409);
        assert_eq!(
            response.json::<serde_json::Value>().await.unwrap()["detail"],
            detail
        );
        assert_eq!(history(&pool, stream).await, committed);
    }
    for (tenant, text) in [("green", "fern"), ("blue", "sky")] {
        let response = post(tenant, tenant).json("Read").send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.json::<Vec<String>>().await.unwrap(), [text]);
    }
    server.abort();
    assert!(
        tokio::time::timeout(BUDGET, server)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
}

async fn history(pool: &PgPool, stream: Uuid) -> Vec<(Uuid, Uuid, Uuid)> {
    type Row = (String, Uuid, Uuid, Uuid, Vec<u8>, bool);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT e.tenant, e.event_id, j.id, j.message_id, j.envelope, e.xmin = j.xmin
         FROM raddle_events e JOIN raddle_jobs j ON e.tenant=j.tenant
         WHERE e.stream_id=$1 AND e.revision=1 AND j.kind='remote' AND j.destination='notify' AND j.status='ready'
         ORDER BY e.tenant",
    )
    .bind(stream)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    let mut ids = Vec::new();
    for ((tenant, event_id, job_id, message_id, bytes, same_tx), (owner, text)) in
        rows.into_iter().zip([("blue", "sky"), ("green", "fern")])
    {
        assert!(same_tx);
        assert_eq!(tenant, owner);
        let message = Envelope::from_slice(&bytes, Default::default()).unwrap();
        assert_eq!(message.id(), message_id);
        assert_eq!(message.correlation_id(), Some(stream));
        assert_eq!(message.causation_id(), Some(event_id));
        assert_eq!(message.decode::<Note>().unwrap().0, text);
        assert_ne!(job_id, message_id);
        ids.push((event_id, job_id, message_id));
    }
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM raddle_events), (SELECT count(*) FROM raddle_jobs)",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(counts, (2, 2));
    ids
}
