//! The opt-in test helper around the native application HTTP and bus entry points.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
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
use raddle_host::Host;
use raddle_messaging::tracking::{ActivityKind, ExecuteError, WaitError};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageBus, MessageContext, QueueError, QueueMode,
    QueueSettings, TrustedOrigin,
};
use raddle_tcp::{Consumer, Delivery, Limits, Peer, Publisher, Receiver};
use raddle_testkit::http::{track_call, track_call_with};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const BUDGET: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
struct Start {
    id: Uuid,
    fail: bool,
}

impl WireMessage for Start {
    const NAME: &'static str = "test.http.start";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Child(bool);

impl WireMessage for Child {
    const NAME: &'static str = "test.http.child";
    const VERSION: u32 = 2;
}

struct Submit(MessageBus);

impl Endpoint for Submit {
    type Input = Start;
    type Resource = Uuid;
    type Error = BusError;

    async fn bind(&self, input: &mut RequestInput) -> Result<Start, Problem> {
        input.json().await?.ok_or_else(|| Problem::invalid("body"))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        input: Start,
    ) -> Result<EndpointOutput<Uuid>, BusError> {
        let caller = context
            .principal()
            .ok_or(BusError::Invalid("missing caller"))?;
        let origin = TrustedOrigin::authenticated(
            caller.tenant(),
            "test.http",
            Some(caller.subject().into()),
        )?;
        let envelope = Envelope::with_identity(input.id, Utc::now(), &input)?;
        self.0
            .dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
            .await?;
        Ok(EndpointResponse::Accepted {
            resource: Some(input.id),
            location: format!("/jobs/{}", input.id),
        }
        .into())
    }
}

async fn serve_jobs(bus: MessageBus) -> (String, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let mut runtime = RuntimeBuilder::default();
    let mut contract = EndpointContract::new(HttpMethod::Post, "/jobs", "jobs");
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 1024,
    };
    contract.responses = vec![ResponseKind::Accepted];
    let endpoint = EndpointRegistration::prepare(&mut runtime, contract, Submit(bus)).unwrap();
    let mut server = NativeApiBuilder::new(runtime.build(), |_: &_| {
        Principal::try_new("fixture-tenant", "fixture-user", [Permission::Invoke])
    });
    server.endpoint(endpoint).unwrap();
    let router = server.build().router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/jobs", listener.local_addr().unwrap());
    let (stop_http, stopped) = oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    (url, stop_http, task)
}

#[tokio::test]
async fn tracks_a_real_http_response_and_its_buffered_cascade() {
    let settings = QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    };
    let (child_queue, runner) = LocalQueue::new(settings).unwrap();
    let (inline, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        ..settings
    })
    .unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    runner.attach(&mut host, "children").unwrap();
    let stop_host = host.handle();
    let host_task = tokio::spawn(host.run());
    let release = Arc::new(Notify::new());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("start", inline).unwrap();
    builder.local("child", child_queue).unwrap();
    builder.route::<Start>("start").unwrap();
    builder.route::<Child>("child").unwrap();
    builder
        .handle(
            "start",
            |start: Start, context: MessageContext| async move {
                let child =
                    Envelope::encode(&Child(start.fail)).map_err(|_| QueueError::Handler)?;
                let child = context
                    .outgoing(child, &BTreeSet::new())
                    .map_err(|_| QueueError::Handler)?;
                let dispatch = MessageContext::new(context.origin().clone(), child, context.now());
                context
                    .bus()
                    .ok_or(QueueError::Handler)?
                    .dispatch(dispatch, true)
                    .await
                    .map_err(|_| QueueError::Handler)
            },
        )
        .unwrap();
    builder
        .handle("child", {
            let release = release.clone();
            move |child: Child, _| {
                let release = release.clone();
                async move {
                    if child.0 {
                        return Err(QueueError::Handler);
                    }
                    release.notified().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let bus = builder.build();

    let (url, stop_http, http_task) = serve_jobs(bus.clone()).await;
    let client = reqwest::Client::new();

    let original = Uuid::new_v4();
    let (response_arrived, arrived) = oneshot::channel();
    let request = client.post(&url).json(&Start {
        id: original,
        fail: false,
    });
    let call = track_call(&bus, BUDGET, async {
        let response = request.send().await?;
        response_arrived.send(()).unwrap();
        Ok::<_, reqwest::Error>(response)
    });
    tokio::pin!(call);
    tokio::select! {
        _ = &mut call => panic!("tracked call finished before the HTTP request completed"),
        () = async { arrived.await.unwrap() } => {},
    }
    tokio::select! {
        biased;
        _ = &mut call => panic!("the HTTP response did not wait for the gated delivery"),
        () = std::future::ready(()) => {},
    }
    release.notify_one();
    let call = call.await.unwrap();
    call.completion.unwrap();
    let response = call.response.unwrap();
    assert_eq!(response.status(), 202);
    assert_eq!(response.headers()["location"], format!("/jobs/{original}"));
    assert_eq!(response.json::<Uuid>().await.unwrap(), original);
    let child = call
        .history
        .records
        .iter()
        .find(|record| record.contract == Child::NAME && record.kind == ActivityKind::Succeeded)
        .unwrap();
    assert_eq!(child.version, Child::VERSION);
    assert_eq!(child.correlation_id, Some(original));
    assert_eq!(child.causation_id, Some(original));

    let failed = Uuid::new_v4();
    let call = track_call(
        &bus,
        BUDGET,
        client
            .post(&url)
            .json(&Start {
                id: failed,
                fail: true,
            })
            .send(),
    )
    .await
    .unwrap();
    assert!(matches!(call.completion, Err(ExecuteError::DeliveryFailed)));
    assert_eq!(call.response.unwrap().status(), 202);
    assert!(call.history.records.iter().any(|record| {
        record.contract == Child::NAME
            && record.kind == ActivityKind::Failed
            && record.causation_id == Some(failed)
    }));
    assert!(
        !call
            .history
            .records
            .iter()
            .any(|record| record.message_id == original)
    );

    let correlated = Uuid::new_v4();
    let session = bus.track_activity().unwrap();
    release.notify_one();
    let explicit = track_call_with(
        &session,
        BUDGET,
        client
            .post(&url)
            .json(&Start {
                id: correlated,
                fail: false,
            })
            .send(),
        async |condition| {
            condition
                .wait_for_at::<Child>(&bus, correlated, ActivityKind::Succeeded)
                .await
        },
    )
    .await;
    assert_eq!(explicit.response.unwrap().status(), 202);
    let child = explicit.completion.unwrap();
    assert_eq!(child.correlation_id, Some(correlated));
    assert_eq!(child.causation_id, Some(correlated));
    assert!(explicit.history.records.contains(&child));

    stop_http.send(()).unwrap();
    stop_host.shutdown();
    tokio::time::timeout(BUDGET, async {
        http_task.await.unwrap();
        host_task.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tracked_http_identifies_explicit_external_discard_without_acknowledging_custody() {
    let (inline, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 2,
        parallelism: 1,
    })
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("root", inline).unwrap();
    builder.discard_direct_publications("suppressed").unwrap();
    builder.route::<Start>("root").unwrap();
    builder.route::<Child>("suppressed").unwrap();
    builder
        .handle("root", |start: Start, context: MessageContext| async move {
            let bus = context.bus().ok_or(QueueError::Handler)?;
            let child = Child(start.fail);
            assert!(matches!(
                bus.intents(&child, &context, true),
                Err(BusError::NonAtomicRoute)
            ));
            let envelope = Envelope::encode(&child).map_err(|_| QueueError::Handler)?;
            let envelope = context
                .outgoing(envelope, &BTreeSet::new())
                .map_err(|_| QueueError::Handler)?;
            bus.dispatch(
                MessageContext::new(context.origin().clone(), envelope, context.now()),
                true,
            )
            .await
            .map_err(|_| QueueError::Handler)
        })
        .unwrap();
    let bus = builder.build();
    let (url, stop, task) = serve_jobs(bus.clone()).await;
    let session = bus.track_activity().unwrap();
    let original = Uuid::new_v4();
    let call = track_call_with(
        &session,
        BUDGET,
        reqwest::Client::new()
            .post(url)
            .json(&Start {
                id: original,
                fail: false,
            })
            .send(),
        async |condition| {
            condition
                .wait_for_at::<Child>(&bus, original, ActivityKind::Discarded)
                .await
        },
    )
    .await;
    let discarded = call.completion.unwrap();
    assert_eq!(discarded.endpoint, "suppressed");
    assert_eq!(discarded.causation_id, Some(original));
    let response = call.response.unwrap();
    assert_eq!(response.status(), 202);
    assert_eq!(response.json::<Uuid>().await.unwrap(), original);
    let observed: Vec<_> = call
        .history
        .records
        .iter()
        .filter(|r| r.contract == Child::NAME)
        .collect();
    assert_eq!(observed, [&discarded]);
    stop.send(()).unwrap();
    tokio::time::timeout(BUDGET, task).await.unwrap().unwrap();
}

struct TcpIntake(MessageBus);

impl Consumer for TcpIntake {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        let origin = TrustedOrigin::authenticated("fixture-tenant", "fixture-tcp", None).unwrap();
        match self
            .0
            .dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
            .await
        {
            Ok(()) => Delivery::Accepted,
            Err(_) => Delivery::Retry,
        }
    }
}

async fn competing_success(bus: &MessageBus, correlation: Uuid) -> Uuid {
    let envelope = Envelope::encode(&Child(false))
        .unwrap()
        .correlated(correlation, correlation)
        .unwrap();
    let id = envelope.id();
    let origin =
        TrustedOrigin::authenticated("fixture-tenant", "fixture-competitor", None).unwrap();
    bus.dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
        .await
        .unwrap();
    id
}

async fn assert_accepted(response: reqwest::Response, original: Uuid) {
    assert_eq!(response.status(), 202);
    assert_eq!(response.headers()["location"], format!("/jobs/{original}"));
    assert_eq!(response.json::<Uuid>().await.unwrap(), original);
}

#[tokio::test]
async fn tracked_http_selects_the_enrolled_tcp_recipient_and_correlation() {
    let original = Uuid::new_v4();
    let settings = QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 2,
    };
    let (buffer, runner) = LocalQueue::new(settings).unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    runner.attach(&mut host, "selected").unwrap();
    let stop_host = host.handle();
    let host_task = tokio::spawn(host.run());
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut selected = BusBuilder::new(RuntimeBuilder::default().build());
    selected.local("selected", buffer).unwrap();
    selected.route::<Child>("selected").unwrap();
    selected
        .handle("selected", {
            let (started, release) = (Arc::clone(&started), Arc::clone(&release));
            move |child: Child, context: MessageContext| {
                let (started, release) = (Arc::clone(&started), Arc::clone(&release));
                async move {
                    if context.correlation_id() == original {
                        started.notify_one();
                        release.notified().await;
                    }
                    if child.0 {
                        return Err(QueueError::Handler);
                    }
                    Ok(())
                }
            }
        })
        .unwrap();
    let selected = selected.build();

    let inline = QueueSettings {
        mode: QueueMode::Inline,
        ..settings
    };
    let mut other = BusBuilder::new(RuntimeBuilder::default().build());
    other
        .local("other", LocalQueue::new(inline).unwrap().0)
        .unwrap();
    other.route::<Child>("other").unwrap();
    other
        .handle("other", |_: Child, _| async { Ok(()) })
        .unwrap();
    let other = other.build();

    let tcp = Receiver::bind("127.0.0.1:0".parse().unwrap(), Limits::default())
        .await
        .unwrap();
    let address = tcp.local_addr().unwrap();
    let publisher = Publisher::try_new(
        [(
            "tcp".into(),
            raddle_tcp::Endpoint::try_new("127.0.0.1", address.port()).unwrap(),
        )]
        .into(),
        Limits::default(),
    )
    .unwrap();
    let stop_tcp = CancellationToken::new();
    let _cancel_on_drop = stop_tcp.clone().drop_guard();
    let tcp_task = tokio::spawn(tcp.run(Arc::new(TcpIntake(selected.clone())), stop_tcp.clone()));
    let mut source = BusBuilder::new(RuntimeBuilder::default().build());
    source
        .local("submit", LocalQueue::new(inline).unwrap().0)
        .unwrap();
    source.remote("tcp", publisher).unwrap();
    source.route::<Start>("submit").unwrap();
    source.route::<Child>("tcp").unwrap();
    source
        .handle(
            "submit",
            |start: Start, context: MessageContext| async move {
                let child = context
                    .outgoing(
                        Envelope::encode(&Child(start.fail)).unwrap(),
                        &BTreeSet::new(),
                    )
                    .unwrap();
                context
                    .bus()
                    .unwrap()
                    .dispatch(
                        MessageContext::new(context.origin().clone(), child, context.now()),
                        true,
                    )
                    .await
                    .map_err(|_| QueueError::Handler)
            },
        )
        .unwrap();
    let source = source.build();
    let (url, stop_http, http_task) = serve_jobs(source.clone()).await;
    let mut session = source.track_activity().unwrap();
    session.also_track(&selected).unwrap();
    session.also_track(&other).unwrap();
    let client = reqwest::Client::new();
    let wrong_correlation = Uuid::new_v4();
    let call = track_call_with(
        &session,
        BUDGET,
        client.post(&url).json(&Start { id: original, fail: false }).send(),
        async |completion| {
            started.notified().await;
            let wrong_bus = competing_success(&other, original).await;
            let wrong_id = competing_success(&selected, wrong_correlation).await;
            assert_eq!(completion.wait_for_at::<Child>(&other, original, ActivityKind::Succeeded).await?.message_id, wrong_bus);
            assert_eq!(completion.wait_for_at::<Child>(&selected, wrong_correlation, ActivityKind::Succeeded).await?.message_id, wrong_id);
            let matching = completion.wait_for_at::<Child>(&selected, original, ActivityKind::Succeeded);
            tokio::pin!(matching);
            tokio::select! {
                biased;
                result = &mut matching => panic!("a competing outcome satisfied the held delivery: {result:?}"),
                () = std::future::ready(()) => {}
            }
            release.notify_one();
            Ok::<_, WaitError>((matching.await?, wrong_bus, wrong_id))
        },
    ).await;
    assert_accepted(call.response.unwrap(), original).await;
    let (outcome, wrong_bus, wrong_id) = call.completion.unwrap();
    assert!(outcome.was_observed_at(&selected));
    assert_eq!(
        (outcome.contract.as_str(), outcome.version),
        (Child::NAME, Child::VERSION)
    );
    assert_eq!(outcome.correlation_id, Some(original));
    assert_eq!(outcome.causation_id, Some(original));
    assert_ne!(outcome.message_id, wrong_bus);
    assert_ne!(outcome.message_id, wrong_id);
    let ordered: Vec<_> = call
        .history
        .records
        .iter()
        .filter(|event| event.contract == Child::NAME && event.kind == ActivityKind::Succeeded)
        .map(|event| event.message_id)
        .collect();
    assert_eq!(ordered, [wrong_bus, wrong_id, outcome.message_id]);

    let failed = Uuid::new_v4();
    let budget = Duration::from_secs(2);
    let elapsed = Duration::from_millis(100);
    let failure = track_call_with(
        &session,
        budget,
        async {
            let response = client
                .post(&url)
                .json(&Start {
                    id: failed,
                    fail: true,
                })
                .send()
                .await?;
            tokio::time::sleep(elapsed).await;
            Ok::<_, reqwest::Error>(response)
        },
        async |completion| {
            assert!(completion.remaining() <= budget - elapsed);
            let failed_delivery = completion
                .wait_for_at::<Child>(&selected, failed, ActivityKind::Failed)
                .await?;
            assert_eq!(failed_delivery.causation_id, Some(failed));
            completion
                .wait_for_at::<Child>(&selected, failed, ActivityKind::Succeeded)
                .await
        },
    )
    .await;
    assert_accepted(failure.response.unwrap(), failed).await;
    assert!(matches!(
        failure.completion,
        Err(ExecuteError::ActivityTimedOut
            | ExecuteError::Condition(WaitError::ActivityTimedOut { .. }))
    ));
    assert!(failure.history.records.iter().any(|event| {
        event.was_observed_at(&selected)
            && event.correlation_id == Some(failed)
            && event.kind == ActivityKind::Failed
    }));
    println!(
        "HTTP 202 original={original}, earlier wrong-recipient={wrong_bus} wrong-correlation={wrong_id}, selected={}; HTTP 202 failed={failed} retained through selected-success timeout",
        outcome.message_id
    );
    stop_http.send(()).unwrap();
    stop_tcp.cancel();
    stop_host.shutdown();
    tokio::time::timeout(BUDGET, async {
        http_task.await.unwrap();
        tcp_task.await.unwrap().unwrap();
        host_task.await.unwrap().unwrap();
    })
    .await
    .unwrap();
    drop(Receiver::bind(address, Limits::default()).await.unwrap());
}
