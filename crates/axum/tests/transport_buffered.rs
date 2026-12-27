//! Ordinary bus sends over two running Hosts and the native PostgreSQL batch route.
#![cfg(feature = "transport-buffered")]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{Next, from_fn};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::TransportError;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_axum::transport::{
    BatchEndpoint, BatchIngress, BatchQueue, BufferedTransport, INVOKE_PATH, InvokeClient,
    InvokeEndpoint, InvokeIngress, TransportClient,
};
use raddle_axum::{ApiError, Authenticated, Permission, Principal};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_messaging::{BusBuilder, BusError, MessageBus, MessageContext, TrustedOrigin};
use raddle_postgres::{RetryPolicy, Store, Worker};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(20);

#[derive(Serialize, Deserialize)]
struct Command(i32);
impl WireMessage for Command {
    const NAME: &'static str = "fixture.http-buffered";
    const VERSION: u32 = 1;
}

#[derive(Debug, Serialize, Deserialize)]
struct Answer(i32);
impl WireMessage for Answer {
    const NAME: &'static str = "fixture.http-single-reply";
    const VERSION: u32 = 1;
}
impl raddle::Request for Command {
    type Reply = Answer;
    type Error = std::convert::Infallible;
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    match headers.get("authorization").and_then(|h| h.to_str().ok()) {
        Some("Bearer fixture") => Principal::try_new("north", "sender", [Permission::Invoke]),
        _ => Err(ApiError::unauthorized()),
    }
}

fn route(alias: &str, transport: BufferedTransport) -> MessageBus {
    let mut routes = BusBuilder::new(RuntimeBuilder::default().build());
    routes.remote(alias, transport).unwrap();
    routes.route::<Command>(alias).unwrap();
    routes.build()
}

async fn dispatch(bus: &MessageBus, envelope: &Envelope) -> Result<(), BusError> {
    let origin = TrustedOrigin::authenticated("north", "sender", None).unwrap();
    bus.dispatch(
        MessageContext::new(origin, envelope.clone(), Utc::now()),
        true,
    )
    .await
}

#[sqlx::test(migrations = false)]
#[ignore = "requires DATABASE_URL for a disposable local PostgreSQL cluster"]
async fn host_groups_bus_dispatches_and_confirms_each_original_before_handling(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE effects(id uuid PRIMARY KEY, destination text, value integer);
         CREATE FUNCTION refuse_one() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF (convert_from(NEW.envelope, 'UTF8')::jsonb->>'payload')::int = 2 THEN
             RAISE EXCEPTION 'fixture refused commit';
           END IF;
           RETURN NEW;
         END; $$;
         CREATE CONSTRAINT TRIGGER refuse_one AFTER INSERT ON raddle_jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_one();",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut ingress = BatchIngress::new(authenticate);
    for alias in ["orders", "audit"] {
        let mut queue = BatchQueue::new(store.clone(), |p| p.subject() == "sender");
        queue.allow::<Command>().unwrap();
        ingress.queue(alias, queue).unwrap();
    }
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|request: Authenticated<Command>| async move {
            let (_, Command(value)) = request.into_parts();
            Ok(Answer(value + 1))
        })
        .unwrap();
    let mut inline = InvokeIngress::new(authenticate);
    inline
        .request::<Command>(runtime.build(), |_| true)
        .unwrap();
    let (observed, mut requests) = mpsc::unbounded_channel();
    let app = ingress
        .build()
        .unwrap()
        .merge(inline.build().unwrap())
        .layer(from_fn(move |request: Request, next: Next| {
            let observed = observed.clone();
            async move {
                let path = request.uri().path().to_owned();
                let (parts, body) = next.run(request).await.into_parts();
                let bytes = axum::body::to_bytes(body, 8192).await.unwrap();
                let ids = if path == INVOKE_PATH {
                    Vec::new()
                } else {
                    serde_json::from_slice::<raddle_axum::transport::IdentifiedBatchReceipts>(
                        &bytes,
                    )
                    .unwrap()
                    .message_ids
                };
                observed.send((path, parts.status, ids)).unwrap();
                axum::response::Response::from_parts(parts, axum::body::Body::from(bytes))
            }
        }));
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let socket = Arc::new(Mutex::new(Some(socket)));
    let mut receiver = Host::new(WAIT).unwrap();
    receiver
        .external_service("http-receiver", RestartPolicy::NEVER, move |mut context| {
            let socket = socket.lock().unwrap().take().unwrap();
            let app = app.clone();
            async move {
                context.set_ready(true);
                axum::serve(socket, app)
                    .with_graceful_shutdown(async move { context.cancelled().await })
                    .await
                    .map_err(|_| ServiceFailure::Permanent)
            }
        })
        .unwrap();
    let mut sender = Host::new(WAIT).unwrap();
    let delay = Duration::from_secs(10);
    let client = TransportClient::new(
        ["orders", "audit"].map(|name| {
            (
                name.to_owned(),
                BatchEndpoint::new(&base, name, "fixture", "north").unwrap(),
            )
        }),
        WAIT,
    )
    .unwrap();
    let buffered = client
        .buffered(&mut sender, "http-sender", 2, 2, delay)
        .unwrap();
    let orders = route("orders", buffered.clone());
    let audit = route("audit", buffered);
    let stop_sender = sender.handle();
    let stop_receiver = receiver.handle();
    let serving = tokio::spawn(receiver.run());
    let sending = tokio::spawn(sender.run());
    timeout(WAIT, async {
        while !stop_sender.snapshot().ready || !stop_receiver.snapshot().ready {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let [one, two, three, four, extra] =
        [1, 2, 3, 4, 5].map(|n| Envelope::encode(&Command(n)).unwrap());
    let burst = Instant::now();
    let (a, b, c, d, full) = tokio::join!(biased;
        dispatch(&orders, &one), dispatch(&audit, &three),
        dispatch(&orders, &two), dispatch(&audit, &four), dispatch(&orders, &extra)
    );
    assert!(burst.elapsed() < delay, "full batches waited for the timer");
    a.unwrap();
    b.unwrap();
    d.unwrap();
    assert!(matches!(
        c,
        Err(BusError::Transport(TransportError::Transient))
    ));
    assert!(matches!(
        full,
        Err(BusError::Transport(TransportError::Transient))
    ));
    let mut batches = [requests.try_recv().unwrap(), requests.try_recv().unwrap()];
    batches.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        batches,
        [
            (
                "/_raddle/batch/audit".into(),
                StatusCode::OK,
                vec![Some(three.id()), Some(four.id())]
            ),
            (
                "/_raddle/batch/orders".into(),
                StatusCode::SERVICE_UNAVAILABLE,
                vec![Some(one.id()), Some(two.id())]
            ),
        ]
    );
    assert!(requests.try_recv().is_err());
    let custody = || {
        sqlx::query_as::<_, (Uuid, String)>(
        "SELECT message_id,destination FROM raddle_jobs WHERE tenant='north' AND source='sender'"
    ).fetch_all(&pool)
    };
    let mut expected = BTreeMap::from([
        (one.id(), "orders".to_owned()),
        (three.id(), "audit".to_owned()),
        (four.id(), "audit".to_owned()),
    ]);
    assert_eq!(
        custody()
            .await
            .unwrap()
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
        expected
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM effects")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );

    sqlx::query("DROP TRIGGER refuse_one ON raddle_jobs")
        .execute(&pool)
        .await
        .unwrap();
    let start = Instant::now();
    dispatch(&orders, &two).await.unwrap();
    assert!(start.elapsed() >= delay);
    assert_eq!(
        requests.try_recv().unwrap(),
        (
            "/_raddle/batch/orders".into(),
            StatusCode::OK,
            vec![Some(two.id())]
        )
    );
    expected.insert(two.id(), "orders".into());
    assert_eq!(
        custody()
            .await
            .unwrap()
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
        expected
    );

    let invoke = InvokeClient::new(
        [(
            "orders".into(),
            InvokeEndpoint::new(&base, "fixture", "north").unwrap(),
        )],
        WAIT,
    )
    .unwrap();
    assert_eq!(
        invoke
            .invoke::<Answer>("orders", "north", &one)
            .await
            .unwrap()
            .0,
        2
    );
    assert_eq!(
        requests.try_recv().unwrap(),
        (INVOKE_PATH.into(), StatusCode::OK, vec![])
    );

    let mut worker = Worker::new(store, RetryPolicy::default());
    for destination in ["orders", "audit"] {
        worker
            .handle::<Command, _>(
                destination,
                Codecs::default(),
                move |Command(value), scope| {
                    Box::pin(async move {
                        let id = scope.envelope().unwrap().unwrap().id();
                        sqlx::query("INSERT INTO effects VALUES ($1,$2,$3)")
                            .bind(id)
                            .bind(destination)
                            .bind(value)
                            .execute(scope.connection())
                            .await
                            .unwrap();
                        Ok(())
                    })
                },
            )
            .unwrap();
    }
    for _ in 0..4 {
        assert_eq!(worker.run_once(1).await.unwrap(), 1);
    }
    assert_eq!(worker.run_once(1).await.unwrap(), 0);
    let effects: Vec<(Uuid, String, i32)> =
        sqlx::query_as("SELECT id,destination,value FROM effects ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        effects,
        [
            (one.id(), "orders".into(), 1),
            (two.id(), "orders".into(), 2),
            (three.id(), "audit".into(), 3),
            (four.id(), "audit".into(), 4)
        ]
    );

    // Both futures reach admission in the same poll before shutdown is signalled.
    let last = Envelope::encode(&Command(6)).unwrap();
    let drain = Instant::now();
    let (left, right, ()) = tokio::join!(biased;
        dispatch(&orders, &extra), dispatch(&audit, &last), async { stop_sender.shutdown() }
    );
    left.unwrap();
    right.unwrap();
    sending.await.unwrap().unwrap();
    assert!(drain.elapsed() < delay, "shutdown waited for the timer");
    expected.insert(extra.id(), "orders".into());
    expected.insert(last.id(), "audit".into());
    assert_eq!(
        custody()
            .await
            .unwrap()
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
        expected
    );
    assert!(matches!(
        dispatch(&orders, &one).await,
        Err(BusError::Transport(TransportError::Transient))
    ));
    stop_receiver.shutdown();
    serving.await.unwrap().unwrap();
}
