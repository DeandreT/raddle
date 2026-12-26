//! Sample the registered consumer and an independent hosted TCP listener on each GET.
#![allow(clippy::unwrap_used)]

use std::num::NonZeroU16;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::HeaderMap;
use raddle::RuntimeBuilder;
use raddle_axum::{ApiBuilder, ApiError, ListenerHealth, ListenerState, Permission, Principal};
use raddle_host::{Host, RestartPolicy, ServiceState};
use raddle_rabbitmq::{Connection, Queue, Receiver, ReceiverState, StoppedReceiver, Topology};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(8);

enum Registration {
    Running(Box<Receiver>),
    Inactive(StoppedReceiver),
}

impl Registration {
    fn sample(&self, uri: &str) -> ListenerHealth {
        let health = match self {
            Self::Running(receiver) => receiver.health(),
            Self::Inactive(receiver) => receiver.health(),
        };
        let state = match health.state {
            ReceiverState::Accepting => ListenerState::Accepting,
            ReceiverState::Stopped => ListenerState::Stopped,
            ReceiverState::TooBusy => ListenerState::TooBusy,
            _ => ListenerState::Unknown,
        };
        ListenerHealth::new(uri, state)
            .unwrap()
            .with_in_flight_limit(health.in_flight_limit.and_then(NonZeroU16::new))
    }
}

#[tokio::test]
#[ignore = "requires a disposable loopback RabbitMQ via RADDLE_RABBITMQ_TEST_URI"]
async fn mounted_readiness_uses_live_host_and_broker_samples_with_optional_prefetch() {
    timeout(Duration::from_secs(45), exercise()).await.unwrap();
}

async fn exercise() {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let endpoint = url::Url::parse(&uri).unwrap();
    assert_eq!(endpoint.scheme(), "amqp");
    assert_eq!(endpoint.host_str(), Some("127.0.0.1"));
    let connection = Connection::connect(&uri).await.unwrap();
    let name = format!("mounted-{}", Uuid::new_v4());
    connection
        .declare_topology(
            &Topology::new(
                [],
                [Queue {
                    name: name.clone(),
                    durable: true,
                }],
                [],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let receiver = connection.receiver(&name, 17).await.unwrap();
    let baseline = receiver.health().last_queue_activity_at;
    let slot = Arc::new(Mutex::new(Some(Registration::Running(Box::new(receiver)))));
    let broker_uri = format!(
        "amqp://127.0.0.1:{}/{name}",
        endpoint.port().unwrap_or(5672)
    );
    let sample = {
        let slot = slot.clone();
        move || match slot.lock().unwrap().as_ref() {
            Some(registration) => registration.sample(&broker_uri),
            None => ListenerHealth::new(&broker_uri, ListenerState::Unknown).unwrap(),
        }
    };

    let tcp = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
    let local = tcp.local_addr().unwrap();
    let accepted = Arc::new(Notify::new());
    let mut host = Host::new(WAIT).unwrap();
    host.service("tcp", RestartPolicy::NEVER, {
        let accepted = accepted.clone();
        move |mut ctx| {
            let tcp = tcp.clone();
            let accepted = accepted.clone();
            async move {
                ctx.set_ready(true);
                loop {
                    tokio::select! {
                        () = ctx.cancelled() => return Ok(()),
                        result = tcp.accept() => {
                            drop(result.unwrap());
                            accepted.notify_one();
                        }
                    }
                }
            }
        }
    })
    .unwrap();
    let handle = host.handle();
    let hosted = tokio::spawn(host.run());
    let connect = || async {
        drop(TcpStream::connect(local).await.unwrap());
        timeout(WAIT, accepted.notified()).await.unwrap();
    };
    connect().await;
    let runtime = RuntimeBuilder::default().build();
    let mut api = ApiBuilder::new(runtime.clone(), |headers: &HeaderMap| {
        if headers
            .get("authorization")
            .is_some_and(|v| v == "Bearer inspector")
        {
            Principal::try_new("tenant", "operator", [Permission::Inspect])
        } else {
            Err(ApiError::unauthorized())
        }
    });
    api.runtime_health("/mixed", {
        let sample = sample.clone();
        let handle = handle.clone();
        move || {
            let snapshot = handle.snapshot();
            let state = if snapshot.ready {
                ListenerState::Accepting
            } else if snapshot.services[0].state == ServiceState::Stopped {
                ListenerState::Stopped
            } else {
                ListenerState::Unknown
            };
            vec![
                sample(),
                ListenerHealth::new(&format!("tcp://{local}"), state).unwrap(),
            ]
        }
    })
    .unwrap();
    api.runtime_health("/broker", move || vec![sample()])
        .unwrap();
    api.runtime_health("/empty", Vec::new).unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = http.local_addr().unwrap();
    let (stop, shutdown) = oneshot::channel();
    let app = api.build().router();
    let server = tokio::spawn(async move {
        axum::serve(http, app)
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
            .unwrap()
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    let get = |scope: &str| {
        let request = client
            .get(format!("http://{addr}/{scope}/ready"))
            .bearer_auth("inspector");
        async move {
            let response = request.send().await.unwrap();
            (
                response.status().as_u16(),
                response.json::<Value>().await.unwrap(),
            )
        }
    };
    let (status, initial) = get("mixed").await;
    assert_eq!(status, 200);
    assert_eq!(initial["status"], "healthy");
    assert_eq!(initial["listeners"][0]["state"], "accepting");
    assert_eq!(initial["listeners"][0]["in_flight_limit"], 17);
    let neighbor = &initial["listeners"][1];
    assert_eq!(neighbor["state"], "accepting");
    assert_eq!(neighbor.get("in_flight_limit"), Some(&Value::Null));
    assert_eq!(get("mixed").await.1, initial);

    // Move the real registration out for each asynchronous transition. Never
    // hold the sampling mutex during AMQP I/O or substitute cached snapshots.
    for busy in [true, false] {
        let Some(Registration::Running(active)) = slot.lock().unwrap().take() else {
            panic!()
        };
        assert_eq!(active.health().last_queue_activity_at, baseline);
        assert_eq!(active.health().deliveries, 0);
        let inactive = if busy {
            active.pause_too_busy().await.unwrap()
        } else {
            active.stop().await.unwrap()
        };
        *slot.lock().unwrap() = Some(Registration::Inactive(inactive));
        let (status, broker) = get("broker").await;
        assert_eq!(status, if busy { 200 } else { 503 });
        assert_eq!(
            broker["status"],
            if busy { "degraded" } else { "unhealthy" }
        );
        let row = &broker["listeners"][0];
        assert_eq!(row["state"], if busy { "too_busy" } else { "stopped" });
        assert_eq!(row.get("in_flight_limit"), Some(&Value::Null));
        let (status, mixed) = get("mixed").await;
        assert_eq!(status, 200);
        assert_eq!(mixed["status"], if busy { "degraded" } else { "healthy" });
        assert_eq!(&mixed["listeners"][1], neighbor);
        assert_eq!(get("empty").await.1["listeners"], json!([]));
        connect().await;
        let Some(Registration::Inactive(inactive)) = slot.lock().unwrap().take() else {
            panic!()
        };
        let resumed = inactive.start().await.unwrap();
        assert_eq!(resumed.health().last_queue_activity_at, baseline);
        *slot.lock().unwrap() = Some(Registration::Running(Box::new(resumed)));
        assert_eq!(get("mixed").await.1, initial);
    }
    connection.close().await.unwrap();
    let (status, lost) = get("mixed").await;
    assert_eq!(status, 200);
    assert_eq!(lost["status"], "degraded");
    assert_eq!(lost["listeners"][0]["state"], "unknown");
    assert_eq!(
        lost["listeners"][0].get("in_flight_limit"),
        Some(&Value::Null)
    );
    assert_eq!(&lost["listeners"][1], neighbor);
    connect().await;
    handle.shutdown();
    timeout(WAIT, hosted).await.unwrap().unwrap().unwrap();
    assert_eq!(get("mixed").await.1["listeners"][1]["state"], "stopped");
    runtime.close();
    assert_eq!(get("mixed").await.0, 503);
    stop.send(()).unwrap();
    timeout(WAIT, server).await.unwrap().unwrap();
}
