//! A mounted JSON page forwards the bytes rendered by PostgreSQL.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Response, StatusCode, header};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BindingPolicy, Endpoint, EndpointContext, EndpointContract, EndpointOutput,
    EndpointRegistration, EndpointResponse, HttpMethod, NativeApiBuilder, Parameter,
    ParameterSource, Problem, RequestInput, ResponseCache, ResponseKind,
};
use raddle_axum::{ApiError, Permission, Principal};
use serde_json::{Value, json};
use sqlx::PgPool;

const FIRST: &str = r#"{ "id":1, "value" : "first" }"#;
const SECOND: &str = r#"{ "value" : "second", "id":2 }"#;

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    let tenant = match headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer fixture-reader-a") => "account-a",
        Some("Bearer fixture-reader-b") => "account-b",
        _ => return Err(ApiError::unauthorized()),
    };
    Principal::try_new(tenant, "reader", [Permission::Invoke])
}

struct Documents {
    pool: PgPool,
    reads: Arc<AtomicUsize>,
}

impl Endpoint for Documents {
    type Input = u32;
    type Resource = ();
    type Error = Problem;

    async fn bind(&self, request: &mut RequestInput) -> Result<u32, Problem> {
        request.parameters.query("after", 0)
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        after: u32,
    ) -> Result<EndpointOutput<()>, Problem> {
        let principal = context
            .principal()
            .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
        self.reads.fetch_add(1, Ordering::Relaxed);
        let page: String = sqlx::query_scalar(
            "WITH page AS (
                SELECT id, payload, row_number() OVER (ORDER BY id) AS n
                FROM fixture_documents WHERE tenant = $1 AND id > $2 ORDER BY id LIMIT 3
             )
             SELECT json_build_object(
                'items', COALESCE(json_agg(payload ORDER BY id) FILTER (WHERE n <= 2), '[]'),
                'next', CASE WHEN count(*) > 2 THEN max(id) FILTER (WHERE n <= 2) END
             )::text FROM page",
        )
        .bind(principal.tenant())
        .bind(i64::from(after))
        .fetch_one(&self.pool)
        .await
        .map_err(|_| Problem::new(StatusCode::INTERNAL_SERVER_ERROR))?;
        let response = Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(page))
            .map_err(|_| Problem::new(StatusCode::INTERNAL_SERVER_ERROR))?;
        Ok(EndpointResponse::Started(response).into())
    }

    fn map_error(&self, problem: Problem) -> Problem {
        problem
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn postgres_json_pages_revalidate_the_current_authorized_bytes(pool: PgPool) {
    sqlx::query("CREATE TABLE fixture_documents (tenant TEXT, id BIGINT, payload JSON, PRIMARY KEY (tenant, id))")
        .execute(&pool).await.unwrap();
    for (id, payload) in [
        (1_i64, FIRST),
        (2, SECOND),
        (3, r#"{"id":3,"value":"third"}"#),
    ] {
        sqlx::query("INSERT INTO fixture_documents VALUES ('account-a', $1, $2::json)")
            .bind(id)
            .bind(payload)
            .execute(&pool)
            .await
            .unwrap();
    }
    let reads = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::default();
    let mut contract = EndpointContract::new(HttpMethod::Get, "/documents", "document-page");
    contract.query_policy = BindingPolicy::Strict;
    contract.parameters.push(Parameter::typed::<u32>(
        "after",
        ParameterSource::Query,
        false,
    ));
    contract.responses = vec![ResponseKind::Started];
    contract.conditional_json = true;
    contract.response_metadata.insert(
        "200".into(),
        json!({
            "description":"Document page",
            "content":{"application/json":{"schema":{
                "type":"object", "required":["items","next"],
                "properties":{
                    "items":{"type":"array","items":{"type":"object","required":["id","value"],
                        "properties":{"id":{"type":"integer"},"value":{"type":"string"}}}},
                    "next":{"type":["integer","null"]}
                }
            }}}
        }),
    );
    let endpoint = EndpointRegistration::prepare(
        &mut runtime,
        contract,
        Documents {
            pool: pool.clone(),
            reads: Arc::clone(&reads),
        },
    )
    .unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), authenticate);
    builder
        .default_response_cache(ResponseCache {
            max_age: None,
            public: false,
            vary: vec!["Accept".into()],
        })
        .unwrap();
    builder.endpoint(endpoint).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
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
    let base = format!("http://{address}");
    let page = || client.get(format!("{base}/documents"));
    let first = page().bearer_auth("fixture-reader-a").send().await.unwrap();
    assert_eq!(first.status(), 200);
    assert_eq!(first.headers()[header::CACHE_CONTROL], "private, no-cache");
    assert_eq!(first.headers()[header::VARY], "Authorization");
    let tag = first.headers()[header::ETAG].clone();
    let body = first.text().await.unwrap();
    assert!(body.contains(FIRST));
    assert!(body.contains(SECOND));
    let parsed: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed["next"], 2);
    assert_eq!(parsed["items"].as_array().unwrap().len(), 2);

    let not_modified = page()
        .bearer_auth("fixture-reader-a")
        .header(header::IF_NONE_MATCH, "\"other\"")
        .header(
            header::IF_NONE_MATCH,
            format!("W/{}", tag.to_str().unwrap()),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(not_modified.status(), 304);
    assert_eq!(not_modified.headers()[header::ETAG], tag);
    assert_eq!(
        not_modified.headers()[header::CACHE_CONTROL],
        "private, no-cache"
    );
    assert_eq!(not_modified.headers()[header::VARY], "Authorization");
    assert!(not_modified.bytes().await.unwrap().is_empty());
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    let unauthorized = page()
        .header(header::IF_NONE_MATCH, &tag)
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), 401);
    assert!(!unauthorized.headers().contains_key(header::ETAG));
    assert_eq!(reads.load(Ordering::Relaxed), 2);

    let other = page()
        .bearer_auth("fixture-reader-b")
        .header(header::IF_NONE_MATCH, &tag)
        .send()
        .await
        .unwrap();
    assert_eq!(other.status(), 200);
    assert_ne!(other.headers()[header::ETAG], tag);
    assert_eq!(
        other.json::<Value>().await.unwrap(),
        json!({"items":[],"next":null})
    );
    let rest = page()
        .query(&[("after", 2)])
        .bearer_auth("fixture-reader-a")
        .send()
        .await
        .unwrap();
    assert_eq!(
        rest.json::<Value>().await.unwrap(),
        json!({"items":[{"id":3,"value":"third"}],"next":null})
    );
    let empty = page()
        .query(&[("after", 3)])
        .bearer_auth("fixture-reader-a")
        .send()
        .await
        .unwrap();
    assert_eq!(
        empty.json::<Value>().await.unwrap(),
        json!({"items":[],"next":null})
    );

    sqlx::query("UPDATE fixture_documents SET payload = '{\"id\":1,\"value\":\"changed\"}' WHERE tenant = 'account-a' AND id = 1")
        .execute(&pool).await.unwrap();
    let changed = page()
        .bearer_auth("fixture-reader-a")
        .header(header::IF_NONE_MATCH, &tag)
        .send()
        .await
        .unwrap();
    assert_eq!(changed.status(), 200);
    assert_ne!(changed.headers()[header::ETAG], tag);
    assert_eq!(
        changed.json::<Value>().await.unwrap()["items"][0]["value"],
        "changed"
    );

    let spec: Value = client
        .get(format!("{base}/openapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let operation = &spec["paths"]["/documents"]["get"];
    assert!(operation["responses"]["200"]["content"]["application/json"]["schema"].is_object());
    assert!(operation["responses"]["304"]["content"].is_null());
    assert_eq!(
        operation["responses"]["304"]["headers"]["ETag"]["schema"]["type"],
        "string"
    );
    assert!(
        operation["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["name"] == "If-None-Match")
    );

    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}
