//! Correlated completion across real HTTP, TCP, two hosts and two PostgreSQL databases.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::io::Error as IoError;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Problem, RequestInput, ResponseKind,
};
use raddle_axum::{Permission, Principal};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::scoped::{LocalOnlyFlush, ScopedHandler};
use raddle_messaging::tracking::{ActivityKind, TrackingOptions};
use raddle_messaging::{
    BoxFuture, BusBuilder, DurableEndpoint, LocalQueue, MessageBus, MessageContext, QueueError,
    QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_postgres::events::{EventError, EventStream, ExpectedRevision};
use raddle_postgres::{Delivery, DeliveryKind, JobStatus, Scope, Store};
use raddle_tcp::{Consumer, Delivery as Disposition, Limits, Peer, Publisher, Receiver};
use raddle_testkit::http::{track_call, track_call_with};
use raddle_testkit::projection::{Checkpoint, CheckpointError, wait_for_checkpoints};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const BUDGET: Duration = Duration::from_secs(18);
const SAMPLE: Duration = Duration::from_millis(25);
const TENANT: &str = "tracked-tenant";
const VIEW: &str = "tracked-view";

#[derive(Serialize, Deserialize)]
struct Start {
    id: Uuid,
    scheduled: bool,
}

impl WireMessage for Start {
    const NAME: &'static str = "tracking.start";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Child(Uuid);

impl WireMessage for Child {
    const NAME: &'static str = "tracking.child";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Recorded;

impl WireMessage for Recorded {
    const NAME: &'static str = "tracking.recorded";
    const VERSION: u32 = 1;
}

struct Submit(MessageBus);

impl Endpoint for Submit {
    type Input = Start;
    type Resource = Uuid;
    type Error = IoError;

    async fn bind(&self, input: &mut RequestInput) -> Result<Start, Problem> {
        input.json().await?.ok_or_else(|| Problem::invalid("body"))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        input: Start,
    ) -> Result<EndpointOutput<Uuid>, IoError> {
        let principal = context
            .principal()
            .ok_or_else(|| IoError::other("missing principal"))?;
        let origin = TrustedOrigin::authenticated(
            principal.tenant(),
            "http",
            Some(principal.subject().into()),
        )
        .map_err(IoError::other)?;
        let envelope =
            Envelope::with_identity(input.id, Utc::now(), &input).map_err(IoError::other)?;
        self.0
            .dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
            .await
            .map_err(IoError::other)?;
        Ok(EndpointResponse::Accepted {
            resource: Some(input.id),
            location: format!("/work/{}", input.id),
        }
        .into())
    }
}

fn stream(tenant: &str, id: Uuid) -> Result<EventStream, EventError> {
    EventStream::new(tenant, id, "tracking.work", 1)
}

async fn start_job(store: Store, input: Start, context: MessageContext) -> Result<(), IoError> {
    let tenant = context.origin().tenant();
    let child = context
        .outgoing(
            Envelope::encode(&Child(input.id)).map_err(IoError::other)?,
            &BTreeSet::new(),
        )
        .map_err(IoError::other)?;
    let mut scope = store.begin().await.map_err(IoError::other)?;
    if input.scheduled {
        scope
            .stage(
                "http",
                tenant,
                &child,
                &[Delivery::new(
                    DeliveryKind::Local,
                    "scheduled",
                    Utc::now() + chrono::Duration::hours(1),
                )],
            )
            .await
            .map_err(IoError::other)?;
        return scope.commit(Utc::now()).await.map_err(IoError::other);
    }
    let event = context
        .outgoing(
            Envelope::encode(&Recorded).map_err(IoError::other)?,
            &BTreeSet::new(),
        )
        .map_err(IoError::other)?;
    scope
        .append_events(
            &stream(tenant, input.id).map_err(IoError::other)?,
            ExpectedRevision::NoStream,
            &[event],
        )
        .await
        .map_err(IoError::other)?;
    scope.commit(Utc::now()).await.map_err(IoError::other)?;
    let bus = context
        .bus()
        .ok_or_else(|| IoError::other("missing sender bus"))?;
    bus.dispatch(
        MessageContext::new(context.origin().clone(), child, Utc::now()),
        true,
    )
    .await
    .map_err(IoError::other)
}

#[derive(Default)]
struct Gate {
    written: Notify,
    release: Notify,
}

struct ApplyChild {
    selected: Uuid,
    gate: Arc<Gate>,
}

impl ScopedHandler<Child> for ApplyChild {
    type Resources = ();
    type Reply = ();
    type Error = EventError;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), EventError>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        child: &'a Child,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, EventError>> {
        Box::pin(async move {
            let event = context.outgoing(Envelope::encode(&Recorded)?, &BTreeSet::new())?;
            scope
                .append_events(
                    &stream(context.origin().tenant(), child.0)?,
                    ExpectedRevision::NoStream,
                    &[event],
                )
                .await?;
            if child.0 == self.selected {
                self.gate.written.notify_one();
                self.gate.release.notified().await;
            }
            Ok(HandlerOutput::reply(()))
        })
    }
}

struct Intake(MessageBus);

impl Consumer for Intake {
    async fn accept(&self, _: Peer, message: Envelope) -> Disposition {
        let origin = TrustedOrigin::authenticated(TENANT, "fixture-peer", None).unwrap();
        match self
            .0
            .dispatch(MessageContext::new(origin, message, Utc::now()), true)
            .await
        {
            Ok(()) => Disposition::Accepted,
            Err(_) => Disposition::Retry,
        }
    }
}

fn projection(host: &mut Host, store: Store, stream: EventStream) -> Arc<Notify> {
    let ready = Arc::new(Notify::new());
    let trigger = Arc::clone(&ready);
    host.service("projection", RestartPolicy::NEVER, move |mut service| {
        let (trigger, stream, store) = (Arc::clone(&trigger), stream.clone(), store.clone());
        async move {
            service.set_ready(true);
            tokio::select! {
                () = service.cancelled() => return Ok(()),
                () = trigger.notified() => {}
            }
            store
                .project_stream(VIEW, &stream, 4, |event, scope| {
                    Box::pin(async move {
                        sqlx::query(
                            "INSERT INTO tracked_view (event_id, correlation) VALUES ($1,$2)",
                        )
                        .bind(event.envelope.id())
                        .bind(event.envelope.correlation_id())
                        .execute(scope.connection())
                        .await?;
                        Ok(())
                    })
                })
                .await
                .map_err(|_| ServiceFailure::Permanent)?;
            service.cancelled().await;
            Ok(())
        }
    })
    .unwrap();
    ready
}

fn mount(bus: MessageBus) -> axum::Router {
    let mut runtime = RuntimeBuilder::default();
    let mut contract = EndpointContract::new(HttpMethod::Post, "/work", "tracked-work");
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 1024,
    };
    contract.responses = vec![ResponseKind::Accepted];
    let route = EndpointRegistration::prepare(&mut runtime, contract, Submit(bus)).unwrap();
    let mut api = NativeApiBuilder::new(runtime.build(), |_: &_| {
        Principal::try_new(TENANT, "fixture", [Permission::Invoke])
    });
    api.endpoint(route).unwrap();
    api.build().router()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn http_waits_for_correlated_commit_and_projection_without_counting_scheduled_work(
    pool: PgPool,
) {
    let primary = Store::new(pool.clone());
    primary.migrate().await.unwrap();
    let database = format!("tracked_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(&format!("CREATE DATABASE {database} TEMPLATE template0"))
        .execute(&pool)
        .await
        .unwrap();
    let opts = pool.connect_options().as_ref().clone().database(&database);
    let other = PgPoolOptions::new().connect_with(opts).await.unwrap();
    let ancillary = Store::new(other.clone());
    ancillary.migrate().await.unwrap();
    for db in [&pool, &other] {
        sqlx::query(
            "CREATE TABLE tracked_view (event_id UUID PRIMARY KEY, correlation UUID NOT NULL)",
        )
        .execute(db)
        .await
        .unwrap();
    }
    let original = Uuid::new_v4();
    let root_stream = stream(TENANT, original).unwrap();
    let gate = Arc::new(Gate::default());
    let mut first = Host::new(BUDGET).unwrap();
    let mut second = Host::new(BUDGET).unwrap();
    let first_projection = projection(&mut first, primary.clone(), root_stream.clone());
    let second_projection = projection(&mut second, ancillary.clone(), root_stream.clone());
    let (inflight, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    runner.attach(&mut first, "http-handler").unwrap();

    let mut receiver = BusBuilder::new(RuntimeBuilder::default().build());
    receiver.durable("child", ancillary.clone()).unwrap();
    receiver.route::<Child>("child").unwrap();
    let receiver = receiver.build();
    let mut worker =
        DurableEndpoint::new(ancillary.clone(), "child", 2, Default::default()).unwrap();
    worker.message_bus(receiver.clone());
    worker
        .handle::<Child, _>(
            Arc::new(ApplyChild {
                selected: original,
                gate: Arc::clone(&gate),
            }),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    let receiving = worker.control();
    receiving.pause();
    worker.attach(&mut second, SAMPLE).unwrap();
    let mut scheduled =
        DurableEndpoint::new(primary.clone(), "scheduled", 1, Default::default()).unwrap();
    scheduled
        .handle::<Child, _>(
            Arc::new(ApplyChild {
                selected: original,
                gate: Arc::clone(&gate),
            }),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    scheduled.attach(&mut first, SAMPLE).unwrap();

    let tcp = Receiver::bind("127.0.0.1:0".parse().unwrap(), Limits::default())
        .await
        .unwrap();
    let address = tcp.local_addr().unwrap();
    let publisher = Publisher::try_new(
        [(
            "wire".into(),
            raddle_tcp::Endpoint::try_new("127.0.0.1", address.port()).unwrap(),
        )]
        .into(),
        Limits::default(),
    )
    .unwrap();
    let stop = CancellationToken::new();
    let _cancel_on_drop = stop.clone().drop_guard();
    let tcp_task = tokio::spawn(tcp.run(Arc::new(Intake(receiver.clone())), stop.clone()));
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.local("root", inflight).unwrap();
    sender.remote("wire", publisher).unwrap();
    sender.route::<Start>("root").unwrap();
    sender.route::<Child>("wire").unwrap();
    sender.ignore_tracking(|endpoint, _| endpoint == "wire");
    sender
        .handle("root", {
            let primary = primary.clone();
            move |message, context| {
                let primary = primary.clone();
                async move {
                    start_job(primary, message, context)
                        .await
                        .map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
    let sender = sender.build();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_address = listener.local_addr().unwrap();
    let url = format!("http://{http_address}/work");
    let shutdown_http = stop.clone();
    let application = mount(sender.clone());
    let http_task = tokio::spawn(async move {
        axum::serve(listener, application)
            .with_graceful_shutdown(shutdown_http.cancelled_owned())
            .await
    });
    let (first_handle, second_handle) = (first.handle(), second.handle());
    let (first_task, second_task) = (tokio::spawn(first.run()), tokio::spawn(second.run()));

    let client = reqwest::Client::new();
    let scheduled_id = Uuid::new_v4();
    let default = track_call(
        &sender,
        BUDGET,
        client
            .post(&url)
            .json(&Start {
                id: scheduled_id,
                scheduled: true,
            })
            .send(),
    )
    .await
    .unwrap();
    default.completion.unwrap();
    assert_eq!(default.response.unwrap().status(), 202);
    let (state, attempts, future): (String, i32, bool) = sqlx::query_as(
        "SELECT status, attempts, available_at > clock_timestamp() FROM raddle_jobs WHERE tenant=$1 AND destination='scheduled'",
    ).bind(TENANT).fetch_one(&pool).await.unwrap();
    assert_eq!((state.as_str(), attempts, future), ("ready", 0, true));
    assert!(
        !default
            .history
            .records
            .iter()
            .any(|r| r.contract == Child::NAME)
    );

    let mut session = sender
        .track_activity_with(TrackingOptions::default().ignore(|alias, _| alias == "wire"))
        .unwrap();
    session.also_track(&receiver).unwrap();
    let neighbor = Uuid::new_v4();
    let neighbor_work = Envelope::encode(&Child(neighbor))
        .unwrap()
        .correlated(neighbor, neighbor)
        .unwrap();
    let neighbor_job = neighbor_work.id();
    let targets = [
        Checkpoint {
            name: "primary",
            revision: 1,
        },
        Checkpoint {
            name: "ancillary",
            revision: 1,
        },
        Checkpoint {
            name: "no-events",
            revision: 0,
        },
    ];
    let read = |name| {
        let db = match name {
            "primary" => &pool,
            "ancillary" => &other,
            _ => panic!("zero-event store must not be read"),
        };
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT revision FROM raddle_event_checkpoints WHERE projection=$1 AND tenant=$2 AND stream_id=$3",
            ).bind(VIEW).bind(TENANT).bind(original).fetch_optional(db).await
                .map(|value| value.map(|rev| rev as u64))
        }
    };
    let (received, http_received) = oneshot::channel();
    let acknowledged = Notify::new();
    let unrelated_committed = Notify::new();
    let lagging = Notify::new();
    let request = client.post(&url).json(&Start {
        id: original,
        scheduled: false,
    });
    let call = track_call_with(
        &session,
        BUDGET,
        async {
            let response = request.send().await?;
            received.send(()).unwrap();
            Ok::<_, reqwest::Error>(response)
        },
        async |condition| {
            let ack = condition
                .wait_for_at::<Child>(&sender, original, ActivityKind::Acknowledged)
                .await
                .map_err(IoError::other)?;
            assert_eq!(ack.causation_id, Some(original));
            assert_eq!(ack.endpoint, "wire");
            acknowledged.notify_one();
            let unrelated = condition
                .wait_for_at::<Child>(&receiver, neighbor, ActivityKind::Succeeded)
                .await
                .map_err(IoError::other)?;
            assert_eq!(unrelated.message_id, neighbor_job);
            unrelated_committed.notify_one();
            let selected = condition
                .wait_for_at::<Child>(&receiver, original, ActivityKind::Succeeded)
                .await
                .map_err(IoError::other)?;
            assert_eq!(selected.message_id, ack.message_id);
            assert_eq!(selected.causation_id, Some(original));
            let job = ancillary
                .inspect(TENANT, selected.delivery_id.unwrap())
                .await
                .map_err(IoError::other)?
                .unwrap();
            assert_eq!(job.status, JobStatus::Completed);
            first_projection.notify_one();
            wait_for_checkpoints(&targets[..1], condition.remaining(), SAMPLE, read)
                .await
                .map_err(IoError::other)?;
            assert!(matches!(
                wait_for_checkpoints(&targets, Duration::from_millis(350), SAMPLE, read).await,
                Err(CheckpointError::TimedOut(names)) if names == ["ancillary"]
            ));
            lagging.notify_one();
            wait_for_checkpoints(&targets, condition.remaining(), SAMPLE, read)
                .await
                .map_err(IoError::other)?;
            Ok::<_, IoError>(selected)
        },
    );
    tokio::pin!(call);
    let control = async {
        http_received.await.unwrap();
        acknowledged.notified().await;
        let source =
            TrustedOrigin::authenticated("neighbor-tenant", "fixture-neighbor", None).unwrap();
        receiver
            .dispatch(MessageContext::new(source, neighbor_work, Utc::now()), true)
            .await
            .unwrap();
        receiving.resume();
        gate.written.notified().await;
        unrelated_committed.notified().await;
    };
    tokio::select! {
        _ = &mut call => panic!("completed before the selected delivery committed"),
        () = control => {}
    }
    let uncommitted: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_events WHERE tenant=$1 AND stream_id=$2")
            .bind(TENANT)
            .bind(original)
            .fetch_one(&other)
            .await
            .unwrap();
    assert_eq!(uncommitted, 0);
    gate.release.notify_one();
    tokio::select! {
        _ = &mut call => panic!("completed before the ancillary checkpoint advanced"),
        () = lagging.notified() => {}
    }
    second_projection.notify_one();
    let result = call.await;
    let outcome = result.completion.unwrap();
    let response = result.response.unwrap();
    assert_eq!(response.status(), 202);
    assert_eq!(response.headers()["location"], format!("/work/{original}"));
    assert_eq!(response.json::<Uuid>().await.unwrap(), original);
    for (store, cause) in [(&primary, original), (&ancillary, outcome.message_id)] {
        let mut scope = store.begin().await.unwrap();
        let events = scope.load_events(&root_stream, 0, 4).await.unwrap();
        let [event] = events.as_slice() else {
            panic!("expected one correlated append")
        };
        assert_eq!(event.envelope.correlation_id(), Some(original));
        assert_eq!(event.envelope.causation_id(), Some(cause));
        let applied: (Uuid, Uuid) =
            sqlx::query_as("SELECT event_id, correlation FROM tracked_view")
                .fetch_one(scope.connection())
                .await
                .unwrap();
        assert_eq!(applied, (event.envelope.id(), original));
        scope.rollback().await.unwrap();
    }
    stop.cancel();
    first_handle.shutdown();
    second_handle.shutdown();
    tokio::time::timeout(BUDGET, async {
        http_task.await.unwrap().unwrap();
        tcp_task.await.unwrap().unwrap();
        first_task.await.unwrap().unwrap();
        second_task.await.unwrap().unwrap();
    })
    .await
    .unwrap();
    drop(tokio::net::TcpListener::bind(http_address).await.unwrap());
    drop(Receiver::bind(address, Limits::default()).await.unwrap());
    other.close().await;
    // All application tasks and this pool have joined. An already-closing
    // PostgreSQL backend can still exist briefly in this test-owned database.
    sqlx::raw_sql(&format!("DROP DATABASE {database} WITH (FORCE)"))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}
