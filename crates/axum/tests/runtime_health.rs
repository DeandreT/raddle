//! Socket checks for runtime liveness and application-sampled listener readiness.
#![allow(clippy::unwrap_used)]

use std::num::NonZeroU16;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::HeaderMap;
use raddle::RuntimeBuilder;
use raddle::grouping::{Dispatch, GroupId};
use raddle::sequencing::SlotSet;
use raddle::wire::{Envelope, EnvelopeMetadata};
use raddle_axum::{
    ApiBuilder, ApiError, ListenerHealth, ListenerPartitionDepth, ListenerState, Permission,
    Principal,
};
use raddle_host::Host;
use raddle_messaging::{LocalQueue, QueueMode, QueueSettings};
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;
use uuid::Uuid;

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    match headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer inspector") => {
            Principal::try_new("tenant", "inspector", [Permission::Inspect])
        }
        Some("Bearer caller") => Principal::try_new("tenant", "caller", [Permission::Invoke]),
        _ => Err(ApiError::unauthorized()),
    }
}

#[tokio::test]
async fn runtime_and_local_listener_checks_have_independent_wire_results() {
    let runtime = RuntimeBuilder::default().build();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let uri = format!("http://{addr}/");
    let listener_health = |state| ListenerHealth::new(&uri, state).unwrap();
    let stopped = ListenerHealth::new("tcp://127.0.0.1:1", ListenerState::Stopped).unwrap();
    let observed = Arc::new(Mutex::new(vec![listener_health(ListenerState::Accepting)]));
    let sample = observed.clone();
    let filter = observed.clone();
    let mut builder = ApiBuilder::new(runtime.clone(), authenticate);
    builder
        .runtime_health("/health", move || sample.lock().unwrap().clone())
        .unwrap();
    builder
        .runtime_health("/other", move || {
            filter
                .lock()
                .unwrap()
                .iter()
                .filter(|entry| entry.uri().starts_with("amqps://"))
                .cloned()
                .collect()
        })
        .unwrap();
    assert!(builder.runtime_health("/health", Vec::new).is_err());
    assert!(
        ListenerHealth::new("amqp://user:pass@localhost/name", ListenerState::Accepting).is_err()
    );
    assert!(
        ListenerHealth::new("https://localhost/?token=secret", ListenerState::Accepting).is_err()
    );

    let api = builder.build();
    assert_eq!(
        api.specification()["paths"]["/health/live"]["get"]["tags"],
        json!(["liveness"])
    );
    assert_eq!(
        api.specification()["paths"]["/health/ready"]["get"]["tags"],
        json!(["readiness"])
    );
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, api.router())
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let request = |path: &str| client.get(format!("http://{addr}{path}"));
    assert_eq!(request("/health/ready").send().await.unwrap().status(), 401);
    assert_eq!(
        request("/health/live")
            .bearer_auth("caller")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let check = |path: &str| {
        let request = request(path).bearer_auth("inspector");
        async move {
            let response = request.send().await.unwrap();
            (
                response.status().as_u16(),
                response.json::<Value>().await.unwrap(),
            )
        }
    };

    let (status, body) = check("/health/ready").await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({"status":"healthy","runtime_open":true,
         "listeners":[{"uri":uri,"state":"accepting","in_flight_limit":null,"partition_depth":null}]})
    );
    *observed.lock().unwrap() =
        vec![listener_health(ListenerState::Accepting).with_in_flight_limit(NonZeroU16::new(17))];
    assert_eq!(
        check("/health/ready").await.1["listeners"][0]["in_flight_limit"],
        17
    );
    *observed.lock().unwrap() = vec![listener_health(ListenerState::Accepting), stopped.clone()];
    assert_eq!(check("/health/ready").await.1["status"], "healthy");
    for state in [
        ListenerState::TooBusy,
        ListenerState::GloballyLatched,
        ListenerState::Unknown,
    ] {
        *observed.lock().unwrap() = vec![listener_health(state), stopped.clone()];
        let (status, body) = check("/health/ready").await;
        assert_eq!(status, 200);
        assert_eq!(body["status"], "degraded");
    }
    assert_eq!(
        check("/other/ready").await,
        (
            200,
            json!({"runtime_open":true,"status":"healthy","listeners":[]})
        )
    );
    *observed.lock().unwrap() = vec![stopped];
    assert_eq!(check("/health/ready").await.0, 503);
    assert_eq!(check("/health/live").await, (200, json!({"live":true})));
    runtime.close();
    assert_eq!(check("/health/live").await, (503, json!({"live":false})));
    assert_eq!(
        check("/other/ready").await,
        (
            503,
            json!({"runtime_open":false,"status":"unhealthy","listeners":[]})
        )
    );
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
}

fn slot_sample(queue: &LocalQueue, uri: &str) -> ListenerHealth {
    let state = if queue.snapshot().accepting {
        ListenerState::Accepting
    } else {
        ListenerState::Stopped
    };
    ListenerHealth::new(uri, state)
        .unwrap()
        .with_partition_depth(
            queue
                .partition_waiting_depth()
                .map(|depth| ListenerPartitionDepth {
                    lane_count: depth.lane_count,
                    waiting: depth.waiting,
                    busiest_lane: depth.busiest_lane,
                    exempt_waiting: depth.exempt_waiting,
                    active: depth.active,
                }),
        )
}

#[tokio::test]
async fn mounted_slotset_depth_tracks_skewed_waiting_work_and_clears_after_drain_or_drop() {
    let budget = Duration::from_secs(5);
    let tenant = "depth-tenant";
    let slots = SlotSet::new("http-health", 2).unwrap();
    let settings = QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 8,
        parallelism: 1,
    };
    let hot = GroupId::new("hot");
    let hot_lane = slots.slot(tenant, Some(&hot), Uuid::nil());
    let cold = (0..128)
        .map(|candidate| GroupId::new(format!("cold-{candidate}")))
        .find(|group| slots.slot(tenant, Some(group), Uuid::nil()) != hot_lane)
        .unwrap();
    let envelope = |group: GroupId| {
        Envelope::from_parts_with_dispatch(
            EnvelopeMetadata {
                id: Uuid::new_v4(),
                contract: "fixture.health-work".into(),
                version: 1,
                created_at: chrono::Utc::now(),
                correlation_id: None,
                causation_id: None,
                headers: Default::default(),
            },
            Value::Null,
            Some(Dispatch::resolved(Some(group), None)),
            Default::default(),
        )
        .unwrap()
    };
    let (queue, runner) = LocalQueue::partitioned(settings, slots.clone()).unwrap();
    let (discarded, discard_runner) = LocalQueue::partitioned(settings, slots).unwrap();
    let (ordinary, ordinary_runner) = LocalQueue::new(settings).unwrap();
    let mut host = Host::new(budget).unwrap();
    runner.attach(&mut host, "partitioned").unwrap();
    ordinary_runner.attach(&mut host, "ordinary").unwrap();
    let shutdown_host = host.handle();
    let hosting = tokio::spawn(host.run());

    let mut builder = ApiBuilder::new(RuntimeBuilder::default().build(), authenticate);
    builder
        .runtime_health("/health", {
            let queue = queue.clone();
            let discarded = discarded.clone();
            move || {
                vec![
                    slot_sample(&queue, "local://partitioned"),
                    slot_sample(&ordinary, "local://ordinary"),
                    slot_sample(&discarded, "local://discarded"),
                    ListenerHealth::new("local://unavailable", ListenerState::Unknown).unwrap(),
                ]
            }
        })
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_http, shutdown_http) = oneshot::channel();
    let socket = tokio::spawn(async move {
        axum::serve(listener, builder.build().router())
            .with_graceful_shutdown(async { shutdown_http.await.unwrap() })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder().timeout(budget).build().unwrap();
    let sample = || async {
        client
            .get(format!("http://{address}/health/ready"))
            .bearer_auth("inspector")
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    let empty = json!({
        "lane_count": 2, "waiting": 0, "busiest_lane": 0, "exempt_waiting": 0, "active": 0
    });
    let initial = sample().await;
    assert_eq!(initial["listeners"][0]["partition_depth"], empty);
    assert_eq!(
        initial["listeners"][1].get("partition_depth"),
        Some(&Value::Null)
    );
    assert_eq!(
        initial["listeners"][3].get("partition_depth"),
        Some(&Value::Null)
    );

    let entered = Arc::new(Notify::new());
    let (release, wait) = oneshot::channel();
    queue
        .submit_envelope(&envelope(hot.clone()), tenant, false, {
            let entered = entered.clone();
            async move {
                entered.notify_one();
                wait.await.unwrap();
                Ok(())
            }
        })
        .await
        .unwrap();
    timeout(budget, entered.notified()).await.unwrap();
    for (group, exempt) in [
        (hot.clone(), false),
        (hot.clone(), false),
        (hot.clone(), false),
        (cold.clone(), false),
        (hot.clone(), true),
        (cold, true),
    ] {
        queue
            .submit_envelope(&envelope(group), tenant, exempt, async { Ok(()) })
            .await
            .unwrap();
    }
    discarded
        .submit_envelope(&envelope(hot), tenant, false, async {
            panic!("dropped receiver must not execute this job")
        })
        .await
        .unwrap();

    let loaded = sample().await;
    assert_eq!(
        loaded["listeners"][0]["partition_depth"],
        json!({"lane_count":2,"waiting":6,"busiest_lane":3,"exempt_waiting":2,"active":1})
    );
    assert_eq!(loaded["listeners"][0]["in_flight_limit"], Value::Null);
    assert_eq!(loaded["listeners"][2]["partition_depth"]["waiting"], 1);
    assert_eq!(queue.snapshot().buffered, 6);

    drop(discard_runner);
    assert_eq!(sample().await["listeners"][2]["partition_depth"], empty);
    shutdown_host.shutdown();
    release.send(()).unwrap();
    timeout(budget, hosting).await.unwrap().unwrap().unwrap();
    assert_eq!(queue.snapshot().completed, 7);
    let drained = sample().await;
    assert_eq!(drained["listeners"][0]["state"], "stopped");
    assert_eq!(drained["listeners"][0]["partition_depth"], empty);
    stop_http.send(()).unwrap();
    timeout(budget, socket).await.unwrap().unwrap();
}
