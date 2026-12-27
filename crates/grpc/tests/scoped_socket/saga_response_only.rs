//! A scoped saga can reply to its caller without publishing an effect.

use super::{
    AuthenticationError, BUDGET, BoxFuture, BusBuilder, Change, Client, Code, GrpcBuilder,
    GrpcCall, HandlerOutput, Host, LocalOnlyFlush, LocalQueue, LookupRequest, MessageContext,
    Notice, PgPool, Principal, QueueMode, QueueSettings, Reading, Rejection, RuntimeBuilder,
    SagaRpc, SagaState, Scope, ScopedHandler, Server, State, Store, TcpListener, TcpListenerStream,
    oneshot, telemetry_server,
};
use sqlx::types::Json;
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
enum SagaFailure {
    #[error("reservation does not exist")]
    Missing,
    #[error("reservation is complete")]
    Complete,
    #[error("invalid reservation operation")]
    InvalidOperation,
    #[error("reservation query failed")]
    Query(#[from] sqlx::Error),
    #[error("reservation persistence failed")]
    Persistence(#[from] raddle_postgres::Error),
}

struct Reservation;

impl ScopedHandler<Change> for Reservation {
    type Resources = ();
    type Reply = Reading;
    type Error = SagaFailure;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), SagaFailure>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        request: &'a Change,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<Reading, ()>, SagaFailure>> {
        Box::pin(async move {
            let tenant = context.origin().tenant();
            let id = &request.id;
            let count = match request.action.as_str() {
                "inspect" => {
                    let Json(state): Json<State> = sqlx::query_scalar(
                        "SELECT state FROM raddle_sagas WHERE tenant=$1 AND kind=$2 AND correlation=$3",
                    )
                    .bind(tenant)
                    .bind(State::NAME)
                    .bind(id)
                    .fetch_optional(scope.connection())
                    .await?
                    .ok_or(SagaFailure::Missing)?;
                    state.count
                }
                "finish" => {
                    // Keep the row locked from the existing-only check through save.
                    // Scope::saga by itself would create a missing reservation.
                    let completed: bool = sqlx::query_scalar(
                        "SELECT completed FROM raddle_sagas
                         WHERE tenant=$1 AND kind=$2 AND correlation=$3 FOR UPDATE",
                    )
                    .bind(tenant)
                    .bind(State::NAME)
                    .bind(id)
                    .fetch_optional(scope.connection())
                    .await?
                    .ok_or(SagaFailure::Missing)?;
                    if completed {
                        return Err(SagaFailure::Complete);
                    }
                    let mut saga = scope.saga(tenant, id, State::default).await?;
                    saga.finish();
                    scope.save_saga(&mut saga).await?;
                    sqlx::query(
                        "INSERT INTO fixture_completions (tenant, reservation, caller)
                         VALUES ($1, $2, $3)",
                    )
                    .bind(tenant)
                    .bind(id)
                    .bind(context.origin().source())
                    .execute(scope.connection())
                    .await?;
                    saga.state().count
                }
                _ => return Err(SagaFailure::InvalidOperation),
            };
            Ok(HandlerOutput::reply(Reading {
                sensor: id.clone(),
                sequence: count,
                sample: Vec::new(),
            }))
        })
    }
}

async fn lookup(
    mut client: Client,
    token: &str,
    claimed_tenant: &'static str,
    body: &str,
) -> Result<Reading, raddle_grpc::RpcFailure> {
    let mut call = GrpcCall::new(token, BUDGET).unwrap();
    let mut request = call.request(LookupRequest {
        sensor: body.into(),
    });
    request.metadata_mut().insert(
        "tenant-id",
        tonic::metadata::MetadataValue::from_static(claimed_tenant),
    );
    request
        .metadata_mut()
        .insert("saga-id", "same-id".parse().unwrap());
    let reply = call.finish(client.lookup(request)).await?;
    assert!(reply.metadata().get("raddle-post-commit").is_none());
    Ok(reply.into_inner())
}

type Snapshot = Vec<(String, String, i64, bool, i32)>;

async fn snapshot(pool: &PgPool) -> Snapshot {
    sqlx::query_as(
        "SELECT tenant, correlation, revision, completed, (state->>'count')::integer
         FROM raddle_sagas WHERE kind=$1 ORDER BY tenant, correlation",
    )
    .bind(State::NAME)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a fresh disposable PostgreSQL cluster via DATABASE_URL"]
async fn registered_unary_saga_replies_only_to_its_caller_and_completes_existing_state(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE fixture_completions (
             tenant text NOT NULL, reservation text NOT NULL, caller text NOT NULL,
             PRIMARY KEY (tenant, reservation)
         )",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut scope = store.begin().await.unwrap();
    for (tenant, id, count) in [
        ("tenant-a", "same-id", 3),
        ("tenant-b", "same-id", 7),
        ("tenant-b", "only-b", 11),
    ] {
        scope.saga(tenant, id, || State { count }).await.unwrap();
    }
    scope.commit(chrono::Utc::now()).await.unwrap();
    let initial = snapshot(&pool).await;
    assert_eq!(initial.len(), 3);
    assert!(initial.iter().all(|row| !row.3));

    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 2,
    })
    .unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    runner.attach(&mut host, "reservation-rpc").unwrap();
    let runtime = RuntimeBuilder::default().build();
    let mut bus = BusBuilder::new(runtime.clone());
    bus.local("reservation", queue.clone()).unwrap();
    bus.execution_queue(queue).unwrap();
    bus.durable("notices", store.clone()).unwrap();
    bus.route::<Notice>("notices").unwrap();
    let registration = bus
        .scoped(
            "reservation",
            Arc::new(Reservation),
            store,
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    let stop_host = host.handle();
    let host_task = tokio::spawn(host.run());

    let mut errors = raddle_grpc::ErrorPolicy::default();
    errors.provide::<SagaFailure>(|error, _, _| {
        Some(match error {
            SagaFailure::Missing => Rejection::new(Code::NotFound, "reservation not found"),
            SagaFailure::Complete => {
                Rejection::new(Code::FailedPrecondition, "reservation already complete")
            }
            SagaFailure::InvalidOperation => {
                Rejection::new(Code::InvalidArgument, "invalid reservation operation")
            }
            SagaFailure::Query(_) | SagaFailure::Persistence(_) => {
                Rejection::new(Code::Internal, "reservation operation failed")
            }
        })
    });
    let grpc = GrpcBuilder::new(runtime, |token: String| async move {
        let (tenant, subject) = match token.as_str() {
            "fixture-a" => ("tenant-a", "caller-a"),
            "fixture-b" => ("tenant-b", "caller-b"),
            _ => return Err(AuthenticationError::Rejected),
        };
        Ok(Principal::new(tenant, subject, &["saga.access"]).unwrap())
    })
    .with_error_policy(errors)
    .build()
    .typed();
    let service = grpc
        .service(
            telemetry_server::TelemetryServer::new(SagaRpc {
                grpc: grpc.clone(),
                bus: bus.build(),
                registration,
                keyed_mappings: Arc::default(),
            })
            .max_decoding_message_size(raddle_grpc::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(raddle_grpc::MAX_MESSAGE_BYTES),
            &[("Lookup", "saga.access")],
        )
        .unwrap();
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
    let client = Client::connect(format!("http://{address}")).await.unwrap();
    let a = |body| lookup(client.clone(), "fixture-a", "tenant-b", body);
    let b = |body| lookup(client.clone(), "fixture-b", "tenant-a", body);

    let (read_a, read_b) = tokio::join!(a("same-id:inspect"), b("same-id:inspect"));
    let (read_a, read_b) = (read_a.unwrap(), read_b.unwrap());
    assert_eq!((read_a.sensor.as_str(), read_a.sequence), ("same-id", 3));
    assert_eq!((read_b.sensor.as_str(), read_b.sequence), ("same-id", 7));
    assert_eq!(snapshot(&pool).await, initial);

    for body in ["only-b:inspect", "only-b:finish", "absent:finish"] {
        let failure = a(body).await.unwrap_err();
        assert_eq!(failure.status().code(), Code::NotFound);
        assert_eq!(failure.status().message(), "reservation not found");
    }
    let missing_id = a(":finish").await.unwrap_err();
    assert_eq!(missing_id.status().code(), Code::InvalidArgument);
    assert!(missing_id.status().message().contains("request body"));
    assert_eq!(snapshot(&pool).await, initial);

    let (completed, neighbor) = tokio::join!(a("same-id:finish"), b("same-id:inspect"));
    assert_eq!(completed.unwrap(), read_a);
    assert_eq!(neighbor.unwrap(), read_b);
    assert_eq!(
        a("same-id:finish").await.unwrap_err().status().code(),
        Code::FailedPrecondition
    );
    assert_eq!(a("same-id:inspect").await.unwrap(), read_a);
    let mut expected = initial;
    expected[0].2 += 1;
    expected[0].3 = true;
    assert_eq!(snapshot(&pool).await, expected);

    let completions: Vec<(String, String, String)> =
        sqlx::query_as("SELECT tenant, reservation, caller FROM fixture_completions")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        completions,
        [("tenant-a".into(), "same-id".into(), "caller-a".into())]
    );
    let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(jobs, 0);

    stop.send(()).unwrap();
    tokio::time::timeout(BUDGET, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    stop_host.shutdown();
    tokio::time::timeout(BUDGET, host_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
}
