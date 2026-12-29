//! Two independent HTTP requests race after admission, using a real business scope.
#![allow(clippy::unwrap_used)]

use axum::{
    body::Body,
    http::{HeaderMap, Request, StatusCode},
};
use chrono::Utc;
use raddle::{
    RuntimeBuilder,
    wire::{Envelope, WireMessage},
};
use raddle_axum::{
    ApiError, Permission, Principal,
    native::{
        BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput,
        EndpointRegistration, EndpointResponse, HttpMethod, MissingEntity, NativeApiBuilder,
        Problem, ReplayMode, ReplayPolicy, ReplayScope, RequestInput, ResponseCache, ResponseKind,
        Validation,
    },
};
use raddle_postgres::{Delivery, DeliveryKind, Store};
use serde::{Deserialize, Serialize, Serializer};
use sqlx::PgPool;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Notify, oneshot},
};
use tower::ServiceExt;

#[derive(Serialize, Deserialize)]
struct Notice(String);
impl WireMessage for Notice {
    const NAME: &'static str = "replay.notice";
    const VERSION: u32 = 1;
}

#[derive(schemars::JsonSchema)]
struct Answer(String);
impl Serialize for Answer {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0 == "broken" {
            return Err(serde::ser::Error::custom("private serializer detail"));
        }
        if self.0 == "large" {
            return serializer.serialize_str(&"x".repeat(1_048_576));
        }
        serializer.serialize_str(&self.0)
    }
}

#[derive(Default)]
struct Gates {
    entered: Notify,
    resume: Notify,
    calls: AtomicUsize,
    unanswered_hooks: AtomicUsize,
}
struct Write(Arc<Gates>);
impl Write {
    async fn pause(&self) {
        self.0.entered.notify_one();
        self.0.resume.notified().await;
    }
}

impl Endpoint for Write {
    type Input = String;
    type Resource = Answer;
    type Error = Problem;
    async fn bind(&self, input: &mut RequestInput) -> Result<String, Problem> {
        input.json().await?.ok_or_else(|| Problem::invalid("body"))
    }
    async fn validate(&self, ctx: &mut EndpointContext, _: &String) -> Validation {
        if ctx.headers.get("x-path").is_some_and(|h| h == "validation") {
            self.pause().await;
            return Validation::Reject(Problem::new(StatusCode::NOT_FOUND));
        }
        Validation::NoProblems
    }
    async fn handle(
        &self,
        ctx: &mut EndpointContext,
        item: String,
    ) -> Result<EndpointOutput<Answer>, Problem> {
        self.0.calls.fetch_add(1, Ordering::SeqCst);
        let path = ctx.headers["x-path"].to_str().unwrap().to_owned();
        ctx.response_headers.insert("x-live", path.parse().unwrap());
        let scope = ctx.scope()?;
        let notice = Envelope::encode(&Notice(path.clone())).unwrap();
        sqlx::query("INSERT INTO work(item,path,id) VALUES ($1,$2,$3)")
            .bind(&item)
            .bind(&path)
            .bind(notice.id())
            .execute(scope.connection())
            .await
            .unwrap();
        // Staging locks the tenant quota until commit. Let the winner commit
        // first, then stage the loser's outbox entry before late arbitration.
        if path == "loser" {
            self.pause().await;
        }
        scope
            .stage(
                "endpoint",
                "tenant",
                &notice,
                &[Delivery::new(DeliveryKind::Remote, "remote", Utc::now())],
            )
            .await
            .unwrap();
        if path == "refuse" {
            return Err(Problem::invalid("work"));
        }
        if path == "rollback" {
            scope.mark_rollback_only();
        }
        Ok(EndpointResponse::Json(Answer(path)).into())
    }
    fn map_error(&self, error: Problem) -> Problem {
        error
    }
    async fn after_commit(&self, ctx: &mut EndpointContext) -> Result<(), Problem> {
        if ctx.headers["x-path"] == "broken" {
            self.0.unanswered_hooks.fetch_add(1, Ordering::SeqCst);
            ctx.response_headers
                .insert("x-hook", "private".parse().unwrap());
            return Err(Problem::invalid("private hook detail"));
        }
        if ctx.headers["x-path"] == "after" {
            return Err(Problem::new(StatusCode::BAD_GATEWAY));
        }
        Ok(())
    }
}

fn contract(store: &Store, mode: ReplayMode, required: bool) -> EndpointContract {
    let mut c = EndpointContract::new(HttpMethod::Post, "/work", "late-work");
    c.body = BodyMode::Json {
        optional: false,
        max_bytes: 4096,
    };
    c.responses = vec![ResponseKind::Json];
    c.replay = Some(ReplayPolicy {
        store: store.clone(),
        mode,
        required,
        ttl: Duration::from_secs(600),
        scope: ReplayScope {
            tenant: true,
            user: true,
            endpoint: true,
        },
    });
    c
}

#[tokio::test]
async fn late_replay_rejects_inherited_caching_mixed_responses_and_optional_keys() {
    let store = Store::new(PgPool::connect_lazy_with(
        sqlx::postgres::PgConnectOptions::new(),
    ));
    let gates = Arc::new(Gates::default());
    let mut runtime = RuntimeBuilder::default();
    let mode = ReplayMode::LateTransaction;
    let mut cached_runtime = RuntimeBuilder::default();
    let cached = EndpointRegistration::prepare(
        &mut cached_runtime,
        contract(&store, mode, true),
        Write(gates.clone()),
    )
    .unwrap();
    let mut cached_api = NativeApiBuilder::new(cached_runtime.build(), |_: &HeaderMap| {
        Err(ApiError::unauthorized())
    });
    cached_api
        .default_response_cache(ResponseCache {
            max_age: Some(Duration::from_secs(60)),
            public: false,
            vary: Vec::new(),
        })
        .unwrap();
    assert!(cached_api.endpoint(cached).is_err());
    let mut mixed = contract(&store, mode, true);
    mixed.responses.push(ResponseKind::Text);
    for invalid in [mixed, contract(&store, mode, false)] {
        assert!(
            EndpointRegistration::prepare(&mut runtime, invalid, Write(gates.clone())).is_err()
        );
    }
}

#[tokio::test]
async fn postgres_replay_rejects_repeated_keys_and_checks_required_entities_before_storage() {
    let pool = PgPool::connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
    pool.close().await;
    let store = Store::new(pool);
    for (mode, required) in [
        (ReplayMode::LateTransaction, true),
        (ReplayMode::SameTransaction, false),
        (ReplayMode::SeparateClaim, false),
    ] {
        let mut runtime = RuntimeBuilder::default();
        let lookups = Arc::new(AtomicUsize::new(0));
        let observed = lookups.clone();
        let registration = EndpointRegistration::prepare(
            &mut runtime,
            contract(&store, mode, required),
            Write(Arc::new(Gates::default())),
        )
        .unwrap()
        .require_entity(MissingEntity::NotFound, move |ctx, input| {
            observed.fetch_add(1, Ordering::SeqCst);
            assert!(ctx.scope().is_err());
            Box::pin(async move {
                match input.as_str() {
                    "missing" => Ok(false),
                    "error" => Err(Problem::new(StatusCode::BAD_GATEWAY)),
                    _ => Ok(true),
                }
            })
        })
        .unwrap();
        let mut builder = NativeApiBuilder::new(runtime.build(), |_: &HeaderMap| {
            Principal::try_new("tenant", "user", [Permission::Invoke])
        });
        builder.endpoint(registration).unwrap();
        let app = builder.build().router();
        // The closed pool returns 503 only if the request reaches storage.
        for (index, (item, keys, expected)) in [
            ("missing", &["a"][..], 404),
            ("error", &["a"][..], 502),
            ("present", &["a", "a"][..], 400),
            ("present", &["a", "b"][..], 400),
            ("present", &[][..], if required { 400 } else { 503 }),
            ("present", &["a"][..], 503),
        ]
        .into_iter()
        .enumerate()
        {
            let mut request = Request::post("/work")
                .header("authorization", "Bearer verified")
                .header("content-type", "application/json");
            for key in keys {
                request = request.header("idempotency-key", *key);
            }
            let response = app
                .clone()
                .oneshot(
                    request
                        .body(Body::from(serde_json::to_vec(item).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{mode:?} {item} {keys:?}");
            assert_eq!(lookups.load(Ordering::SeqCst), index + 1);
        }
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn late_winner_replaces_loser_and_serialization_failure_keeps_unanswered_work(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE work(item text,path text,id uuid)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE required_item (item text PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO required_item VALUES ('same')")
        .execute(&pool)
        .await
        .unwrap();
    let lookup_pool = pool.clone();
    let lookups = Arc::new(AtomicUsize::new(0));
    let observed = lookups.clone();
    let gates = Arc::new(Gates::default());
    let mut runtime = RuntimeBuilder::default();
    let mode = ReplayMode::LateTransaction;
    let registration = EndpointRegistration::prepare(
        &mut runtime,
        contract(&store, mode, true),
        Write(gates.clone()),
    )
    .unwrap()
    .require_entity(MissingEntity::NotFound, move |ctx, input| {
        let pool = lookup_pool.clone();
        let observed = observed.clone();
        Box::pin(async move {
            assert!(ctx.scope().is_err());
            if input != "same" {
                return Ok(true);
            }
            observed.fetch_add(1, Ordering::SeqCst);
            if ctx.headers["x-path"] == "lookup-error" {
                return Err(Problem::new(StatusCode::BAD_GATEWAY));
            }
            Ok(
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM required_item WHERE item=$1)")
                    .bind(input.as_str())
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
            )
        })
    })
    .unwrap();
    let mut builder = NativeApiBuilder::new(
        runtime.build(),
        |h: &HeaderMap| -> Result<Principal, ApiError> {
            if !h.contains_key("authorization") {
                return Err(ApiError::unauthorized());
            }
            Principal::try_new("tenant", "user", [Permission::Invoke])
        },
    );
    builder.endpoint(registration).unwrap();
    let app = builder.build().router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/work", listener.local_addr().unwrap());
    let (stop, done) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = done.await;
            })
            .await
            .unwrap()
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(12))
        .build()
        .unwrap();
    let request = |key: &str, path: &str, item: &str| {
        client
            .post(&url)
            .bearer_auth("verified")
            .header("idempotency-key", key)
            .header("x-path", path)
            .json(item)
    };
    let counts = || async {
        sqlx::query_as::<_,(i64,i64,i64)>("SELECT (SELECT count(*) FROM work),(SELECT count(*) FROM raddle_jobs),(SELECT count(*) FROM raddle_http_responses)").fetch_one(&pool).await.unwrap()
    };
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("verified")
            .json("missing")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    for (key, loser, body, status) in [
        ("same", "loser", "same", 200),
        ("different", "loser", "other", 422),
        ("validation", "validation", "validation", 200),
    ] {
        let calls = gates.calls.load(Ordering::SeqCst);
        let pending = tokio::spawn(request(key, loser, body).send());
        tokio::time::timeout(Duration::from_secs(5), gates.entered.notified())
            .await
            .unwrap();
        let winner = request(key, "winner", key).send().await.unwrap();
        assert_eq!(winner.status(), 200);
        assert_eq!(winner.headers()["x-live"], "winner");
        let bytes = winner.bytes().await.unwrap();
        assert_eq!(&bytes[..], br#""winner""#);
        gates.resume.notify_one();
        let result = pending.await.unwrap().unwrap();
        assert_eq!(result.status(), status);
        assert!(!result.headers().contains_key("x-live"));
        if status == 200 {
            assert_eq!(result.bytes().await.unwrap(), bytes);
        }
        assert_eq!(
            gates.calls.load(Ordering::SeqCst) - calls,
            if loser == "loser" { 2 } else { 1 }
        );
    }
    assert_eq!(counts().await, (3, 3, 3));
    assert_eq!(lookups.load(Ordering::SeqCst), 2);
    let before = gates.calls.load(Ordering::SeqCst);
    let replay = request("same", "again", "same").send().await.unwrap();
    assert_eq!(replay.status(), 200);
    assert_eq!(replay.json::<String>().await.unwrap(), "winner");
    assert_eq!(
        sqlx::query("DELETE FROM required_item WHERE item='same'")
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    for (path, status) in [("deleted", 404), ("lookup-error", 502)] {
        let result = request("same", path, "same").send().await.unwrap();
        assert_eq!(result.status(), status);
        assert!(!result.headers().contains_key("x-live"));
    }
    assert_eq!(lookups.load(Ordering::SeqCst), 5);
    assert_eq!(gates.calls.load(Ordering::SeqCst), before);
    assert_eq!(counts().await, (3, 3, 3));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM work WHERE path!='winner'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    for (path, status) in [("refuse", 400), ("large", 500), ("rollback", 503)] {
        assert_eq!(
            request("broken", path, "broken")
                .send()
                .await
                .unwrap()
                .status(),
            status
        );
        assert_eq!(counts().await, (3, 3, 3));
    }
    let failure = request("broken", "broken", "broken").send().await.unwrap();
    assert_eq!(failure.status(), 500);
    assert!(!failure.headers().contains_key("x-live"));
    assert!(!failure.headers().contains_key("x-hook"));
    assert_eq!(gates.unanswered_hooks.load(Ordering::SeqCst), 1);
    assert!(!failure.text().await.unwrap().contains("private"));
    assert_eq!(counts().await, (4, 4, 4));
    let joint:i64=sqlx::query_scalar("SELECT count(*) FROM work w JOIN raddle_jobs j ON j.message_id=w.id JOIN raddle_http_responses r ON r.key=w.item WHERE w.path='broken' AND j.destination='remote' AND r.status IS NULL AND r.body IS NULL AND r.location IS NULL AND w.xmin=j.xmin AND j.xmin=r.xmin").fetch_one(&pool).await.unwrap();
    assert_eq!(joint, 1);
    let calls = gates.calls.load(Ordering::SeqCst);
    assert_eq!(
        request("broken", "winner", "broken")
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        request("broken", "winner", "changed")
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(gates.calls.load(Ordering::SeqCst), calls);
    assert_eq!(gates.unanswered_hooks.load(Ordering::SeqCst), 1);
    assert_eq!(
        request("other", "winner", "broken")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        request("after", "after", "after")
            .send()
            .await
            .unwrap()
            .status(),
        502
    );
    let replay = request("after", "winner", "after").send().await.unwrap();
    assert_eq!(replay.status(), 200);
    assert_eq!(replay.json::<String>().await.unwrap(), "after");
    assert_eq!(counts().await, (6, 6, 6));
    let mut rival = store.begin().await.unwrap();
    let key = raddle_postgres::http_responses::ResponseKey::new(
        Some("tenant"),
        Some("user"),
        Some("late-work"),
        "held",
    )
    .unwrap();
    assert!(matches!(
        raddle_postgres::http_responses::claim(
            &mut rival,
            &key,
            &[7; 32],
            Utc::now() + chrono::Duration::minutes(10),
        )
        .await
        .unwrap(),
        raddle_postgres::http_responses::ClaimResult::Claimed(_)
    ));
    let before = gates.calls.load(Ordering::SeqCst);
    let refused = tokio::time::timeout(
        Duration::from_secs(8),
        request("held", "winner", "held").send(),
    )
    .await
    .unwrap_or_else(|_| panic!("rollback must finish without releasing the rival"))
    .unwrap();
    assert_eq!(refused.status(), 503);
    assert!(!refused.headers().contains_key("x-live"));
    assert_eq!(gates.calls.load(Ordering::SeqCst), before + 1);
    assert_eq!(counts().await, (6, 6, 6));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_http_responses WHERE key='held'")
            .fetch_one(rival.connection())
            .await
            .unwrap(),
        1
    );
    rival.rollback().await.unwrap();
    assert_eq!(
        request("held", "winner", "held")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(counts().await, (7, 7, 7));
    stop.send(()).unwrap();
    server.await.unwrap();
}
