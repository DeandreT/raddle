//! Logical per-method keys are durable across all four gRPC shapes.
#![cfg(feature = "messaging")]
#![allow(clippy::unwrap_used)]

#[path = "../examples/support/telemetry.rs"]
mod telemetry;

use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use raddle::RuntimeBuilder;
use raddle_grpc::{Authenticated, GrpcBuilder, GrpcCall, LogicalRpcStore, Principal};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use telemetry::{
    LookupRequest, ReadRequest, Reading, Readings, TelemetryError, Upload, UploadSummary,
};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Code, Request};

const BUDGET: Duration = Duration::from_secs(8);

fn request<T>(body: T, key: Option<&'static str>) -> Request<T> {
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert("authorization", "Bearer fixture".parse().unwrap());
    request.set_timeout(BUDGET);
    if let Some(key) = key {
        request
            .metadata_mut()
            .insert("idempotency-key", key.parse().unwrap());
    }
    request
}

fn name(sensor: &str) -> ReadRequest {
    ReadRequest {
        sensor: sensor.into(),
        limit: 1,
    }
}

#[tokio::test]
#[ignore = "requires RADDLE_GRPC_TEST_PG_SOCKET for a disposable local PostgreSQL cluster"]
async fn logical_keys_release_validation_and_retain_unproven_handler_outcomes() {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(
            PgConnectOptions::new()
                .socket(std::env::var("RADDLE_GRPC_TEST_PG_SOCKET").unwrap())
                .username(&std::env::var("USER").unwrap())
                .database("postgres"),
        )
        .await
        .unwrap();
    let store = LogicalRpcStore::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE fixture_grpc_effects (sensor text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|_: Authenticated<LookupRequest>| async { Ok(Reading::default()) })
        .unwrap();
    let release = Arc::new(Notify::new());
    runtime
        .handle({
            let release = Arc::clone(&release);
            let pool = pool.clone();
            move |request: Authenticated<ReadRequest>| {
                let release = Arc::clone(&release);
                let pool = pool.clone();
                async move {
                    sqlx::query("INSERT INTO fixture_grpc_effects VALUES ($1)")
                        .bind(&request.message().sensor)
                        .execute(&pool)
                        .await
                        .unwrap();
                    let source: Readings = match request.message().sensor.as_str() {
                        "reject" => {
                            Box::pin(stream::iter([Ok(Reading::default()), Err(TelemetryError)]))
                        }
                        "reject-before-output" => Box::pin(stream::iter([Err(TelemetryError)])),
                        "park" => Box::pin(stream::iter([Ok(Reading::default())]).chain(
                            stream::once(async move {
                                release.notified().await;
                                Ok(Reading {
                                    sequence: 1,
                                    ..Default::default()
                                })
                            }),
                        )),
                        _ => Box::pin(stream::iter([Ok(Reading::default())])),
                    };
                    Ok(source)
                }
            }
        })
        .unwrap();
    runtime
        .handle(|request: Authenticated<Upload>| async move {
            let (_, _, mut input) = request.into_parts();
            let mut count = 0;
            while let Some(message) = input.next().await {
                let result = message.map_err(|_| TelemetryError)?;
                if result.sequence == 9 {
                    return Err(TelemetryError);
                }
                count += 1;
            }
            Ok(UploadSummary { received: count })
        })
        .unwrap();
    let grpc = GrpcBuilder::new(runtime.build(), |_: String| async {
        Ok(Principal::new(
            "logical-test",
            "sensor",
            &["telemetry.read", "telemetry.write"],
        )
        .unwrap())
    })
    .build();
    let mut service = telemetry::service(&grpc.typed()).unwrap();
    assert!(
        service
            .require_idempotency("Missing", "Idempotency-Key", BUDGET, store.clone())
            .is_err()
    );
    assert!(
        service
            .require_idempotency("Lookup", "authorization", BUDGET, store.clone())
            .is_err()
    );
    for method in ["Lookup", "Read", "Upload", "Exchange"] {
        service
            .require_idempotency(method, "Idempotency-Key", BUDGET * 2, store.clone())
            .unwrap();
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });
    let mut client =
        telemetry::telemetry_client::TelemetryClient::connect(format!("http://{address}"))
            .await
            .unwrap();
    assert_eq!(
        client
            .lookup(request(LookupRequest::default(), None))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let pre_dispatch = client
        .lookup(request(
            LookupRequest {
                sensor: "invalid\n".into(),
            },
            Some("same"),
        ))
        .await
        .unwrap_err();
    assert_eq!(pre_dispatch.code(), Code::InvalidArgument);
    assert!(!pre_dispatch.details().is_empty());
    // The explicit validation refusal released before answering.
    client
        .lookup(request(LookupRequest::default(), Some("same")))
        .await
        .unwrap();
    assert_eq!(
        client
            .lookup(request(LookupRequest::default(), Some("same")))
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );

    let mut held = client
        .read(request(name("park"), Some("same")))
        .await
        .unwrap()
        .into_inner();
    assert!(held.message().await.unwrap().is_some());
    assert_eq!(
        client
            .read(request(name("unused"), Some("same")))
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );
    release.notify_one();
    assert_eq!(held.message().await.unwrap().unwrap().sequence, 1);
    assert!(held.message().await.unwrap().is_none());

    let mut rejected = client
        .read(request(name("reject"), Some("redo")))
        .await
        .unwrap()
        .into_inner();
    assert!(rejected.message().await.unwrap().is_some());
    assert_eq!(
        rejected.message().await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        client
            .read(request(name("ok"), Some("redo")))
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );

    let reject = stream::iter([Reading {
        sequence: 9,
        ..Default::default()
    }]);
    assert_eq!(
        client
            .upload(request(reject, Some("same")))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        client
            .upload(request(stream::empty::<Reading>(), Some("same")))
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );

    let mut failed = client
        .exchange(request(
            stream::iter([name("bidi-effect"), name("reject-before-output")]),
            Some("same"),
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(failed.message().await.unwrap().is_some());
    assert_eq!(
        failed.message().await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    let mut call = GrpcCall::new("fixture", BUDGET).unwrap();
    let mut next = call.request(stream::iter([name("bidi-effect")]));
    next.metadata_mut()
        .insert("idempotency-key", "same".parse().unwrap());
    assert_eq!(
        call.stream(client.exchange(next))
            .await
            .err()
            .unwrap()
            .status()
            .code(),
        Code::AlreadyExists
    );
    let committed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM fixture_grpc_effects WHERE sensor = 'bidi-effect'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(committed, 1);

    let mut call = GrpcCall::new("fixture", BUDGET).unwrap();
    let mut interrupted = call.request(name("park"));
    interrupted
        .metadata_mut()
        .insert("idempotency-key", "uncertain".parse().unwrap());
    let mut interrupted = call
        .stream(client.read(interrupted))
        .await
        .unwrap()
        .into_inner();
    assert!(interrupted.message().await.unwrap().is_some());
    drop(interrupted);
    assert_eq!(
        client
            .read(request(name("ok"), Some("uncertain")))
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );
    sqlx::query("UPDATE raddle_grpc_logical_claims SET expires_at = clock_timestamp() - interval '1 second' WHERE tenant = 'logical-test' AND key = 'uncertain'")
        .execute(&pool).await.unwrap();
    assert_eq!(store.prune_expired().await.unwrap(), 1);

    let active: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM raddle_grpc_logical_claims WHERE tenant = 'logical-test'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(active, 5);
    drop(client);
    stop.send(()).unwrap();
    tokio::time::timeout(BUDGET, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
}
