//! Supply two independent disposable servers. Distinct vhosts alone demonstrate
//! namespace isolation, not independent broker availability.
#![cfg(feature = "rabbitmq-receive")]
#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use lapin::BasicProperties;
use lapin::types::{AMQPValue, FieldTable, LongString, ShortString};
use raddle::RuntimeBuilder;
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::{
    BusBuilder, BusError, JsonIngress, LocalQueue, QueueError, QueueMode, QueueSettings,
    ReceiveIdempotency, TrustedOrigin,
};
use raddle_rabbitmq::{
    Connection, DeadLetter, DeadLetterFailure, ManagedResource, Queue, QueueOptions, Requeue,
    Route, Topology, TopologyOptions,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize)]
struct Work(u32);
impl WireMessage for Work {
    const NAME: &'static str = "test.rabbit-enhanced-copy";
    const VERSION: u32 = 1;
}

fn text(value: &str) -> AMQPValue {
    AMQPValue::LongString(LongString::from(value))
}

fn broker(key: &str) -> String {
    let uri = std::env::var(key).unwrap();
    let parsed = url::Url::parse(&uri).unwrap();
    assert_eq!(parsed.scheme(), "amqp");
    let ip = parsed
        .host_str()
        .unwrap()
        .parse::<std::net::Ipv4Addr>()
        .unwrap();
    assert!(ip.is_loopback());
    uri
}

#[tokio::test]
#[ignore = "requires independent disposable loopback RADDLE_RABBITMQ_TEST_URI and RADDLE_RABBITMQ_TEST_URI_B"]
async fn registered_failure_survives_missing_target_while_peer_progresses() {
    let first = broker("RADDLE_RABBITMQ_TEST_URI");
    let second = broker("RADDLE_RABBITMQ_TEST_URI_B");
    let address = |uri: &str| {
        let url = url::Url::parse(uri).unwrap();
        (
            url.host_str().unwrap().to_owned(),
            url.port().unwrap_or(5672),
        )
    };
    assert_ne!(address(&first), address(&second));
    let a = Connection::connect(&first).await.unwrap();
    let b = Connection::connect(&second).await.unwrap();
    let source = format!("orders-{}", Uuid::new_v4());
    let dead = format!("{source}-errors");
    let native = format!("{source}-native");
    let queue = |name: &str| Queue {
        name: name.into(),
        durable: true,
    };
    let intake = Topology::new_with_options(
        [],
        [queue(&source), queue(&native)],
        [],
        TopologyOptions {
            queues: HashMap::from([(
                source.clone(),
                QueueOptions {
                    dead_letter: Some(DeadLetter {
                        exchange: String::new(),
                        routing_key: Some(native.clone()),
                    }),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        },
    )
    .unwrap();
    let target = Topology::new([], [queue(&dead)], []).unwrap();
    let routes = || {
        [("orders", &source), ("errors", &dead)].map(|(alias, name)| Route {
            alias: alias.into(),
            exchange: String::new(),
            routing_key: name.clone(),
        })
    };
    for connection in [&a, &b] {
        connection.declare_topology(&intake).await.unwrap();
    }
    b.declare_topology(&target).await.unwrap();
    let pa = Arc::new(a.publisher(routes()).await.unwrap());
    let pb = Arc::new(b.publisher(routes()).await.unwrap());
    assert!(
        pa.validate_dead_letter_source("errors", &b, &source)
            .is_err()
    );
    assert!(
        pa.validate_dead_letter_source("orders", &a, &source)
            .is_err()
    );

    let mut host = Host::new(WAIT).unwrap();
    let (events, mut observed) = mpsc::unbounded_channel();
    let (failures, mut mapped) = mpsc::unbounded_channel();
    let repaired = Arc::new(Notify::new());
    let original = Envelope::encode(&Work(17)).unwrap();
    let id = original.id();
    for (tenant, origin, client, publisher) in [("A", "east", &a, &pa), ("B", "west", &b, &pb)] {
        let (local, _runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 4,
            parallelism: 1,
        })
        .unwrap();
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.local("orders", local).unwrap();
        let attempts = Arc::new(AtomicU32::new(0));
        let count = attempts.clone();
        let gate = repaired.clone();
        let calls = events.clone();
        let failures = failures.clone();
        builder
            .handle::<Work, _, _>("orders", move |Work(n), context| {
                let gate = gate.clone();
                let calls = calls.clone();
                let count = count.clone();
                async move {
                    assert_eq!(context.origin().tenant(), tenant);
                    assert_eq!(context.origin().source(), origin);
                    if n == 17 {
                        assert_eq!(context.envelope().id(), id);
                    }
                    let attempt = count.fetch_add(1, Ordering::Relaxed) + 1;
                    calls.send((tenant, n, attempt)).unwrap();
                    if tenant == "A" && n == 17 {
                        if attempt == 1 {
                            return Err(QueueError::Handler);
                        }
                        if attempt == 3 {
                            gate.notified().await;
                        }
                        return Err(QueueError::Cancelled);
                    }
                    Ok(())
                }
            })
            .unwrap();
        builder
            .build()
            .rabbit_receive(
                "orders",
                TrustedOrigin::authenticated(tenant, origin, None).unwrap(),
                JsonIngress::new(Default::default()),
                1,
                Some(ReceiveIdempotency::default()),
                |error| {
                    if matches!(error, BusError::Queue(QueueError::Handler)) {
                        Requeue::Yes
                    } else {
                        Requeue::No
                    }
                },
            )
            .unwrap()
            .with_enhanced_dead_letter(publisher.clone(), "errors", move |error, failed| {
                assert_eq!(failed, id);
                assert!(matches!(error, BusError::Queue(QueueError::Cancelled)));
                let attempts = attempts.load(Ordering::Relaxed);
                failures.send((tenant, attempts)).unwrap();
                DeadLetterFailure {
                    exception_type: "Cancelled",
                    message: "terminal",
                    stack: "orders",
                    failed_at_ms: chrono::Utc::now().timestamp_millis(),
                    attempts,
                }
            })
            .unwrap()
            .attach(&mut host, origin, client.clone(), &source, 1)
            .unwrap();
    }
    let handle = host.handle();
    let running = tokio::spawn(host.run());
    let mut headers = FieldTable::default();
    headers.insert("tenant-id".into(), text("untrusted"));
    let properties = BasicProperties::default()
        .with_delivery_mode(2)
        .with_message_id(id.to_string().into())
        .with_correlation_id("order-17".into())
        .with_headers(headers);
    let bytes = original.to_vec().unwrap();
    pa.publish_native("orders", &bytes, &properties)
        .await
        .unwrap();
    for attempt in 1..=3 {
        assert_eq!(
            timeout(WAIT, observed.recv()).await.unwrap(),
            Some(("A", 17, attempt))
        );
    }
    assert_eq!(mapped.try_recv().unwrap(), ("A", 2));
    assert!(mapped.try_recv().is_err());
    // Third delivery holds A's only credit. B can finish the same ID and
    // receive a following message before the missing A target is repaired.
    let sentinel = Envelope::encode(&Work(18)).unwrap();
    pb.publish_native("orders", &bytes, &properties)
        .await
        .unwrap();
    pb.publish("orders", &sentinel).await.unwrap();
    for event in [("B", 17, 1), ("B", 18, 2)] {
        assert_eq!(timeout(WAIT, observed.recv()).await.unwrap(), Some(event));
    }
    a.declare_topology(&target).await.unwrap();
    let mut errors = a.receiver(&dead, 1).await.unwrap();
    repaired.notify_one();
    let mut copy = errors.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(mapped.try_recv().unwrap(), ("A", 3));
    let (body, props) = copy.native().unwrap();
    assert_eq!(body, bytes);
    assert_eq!(props.message_id(), properties.message_id());
    assert_eq!(props.correlation_id(), properties.correlation_id());
    let AMQPValue::FieldTable(table) =
        &props.headers().as_ref().unwrap().inner()[&ShortString::from("raddle-failure")]
    else {
        panic!("missing native diagnostics");
    };
    let diagnostics = table.inner();
    for (key, value) in [
        ("exception-type", "Cancelled"),
        ("exception-message", "terminal"),
        ("source-queue", source.as_str()),
        ("exception-stack", "orders"),
    ] {
        assert_eq!(diagnostics[&ShortString::from(key)], text(value));
    }
    assert_eq!(
        diagnostics[&ShortString::from("attempts")],
        AMQPValue::LongUInt(3)
    );
    assert!(
        matches!(diagnostics[&ShortString::from("failed-at")], AMQPValue::LongLongInt(ms) if ms > 0)
    );
    copy.complete().await.unwrap();
    errors.close().await.unwrap();
    // A duplicate is suppressed only after confirmed terminal settlement.
    pa.publish("orders", &original).await.unwrap();
    pa.publish("orders", &sentinel).await.unwrap();
    assert_eq!(
        timeout(WAIT, observed.recv()).await.unwrap(),
        Some(("A", 18, 4))
    );
    handle.shutdown();
    timeout(WAIT, running).await.unwrap().unwrap().unwrap();
    assert!(observed.try_recv().is_err());
    assert!(mapped.try_recv().is_err());
    for (client, publisher) in [(a, pa), (b, pb)] {
        Arc::into_inner(publisher).unwrap().close().await.unwrap();
        // if_empty + if_unused: catches residual source, duplicate enhanced
        // copy, unintended native rejection or cross-client publication.
        for name in [&source, &native] {
            client
                .remove_idle(&intake, ManagedResource::Queue(name))
                .await
                .unwrap();
        }
        client
            .remove_idle(&target, ManagedResource::Queue(&dead))
            .await
            .unwrap();
        client.close().await.unwrap();
    }
}
