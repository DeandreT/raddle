//! External heartbeats follow normal publication routes under host ownership.
#![allow(clippy::unwrap_used)]

use std::{
    collections::{BTreeMap, BTreeSet},
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use raddle::{
    RuntimeBuilder,
    transport::{Transport, TransportError},
    wire::Envelope,
};
use raddle_host::{Host, RuntimeMode};
use raddle_messaging::{ApplicationHeartbeat, BusBuilder, HeartbeatPolicy, TrustedOrigin};
use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Publisher, Receiver};
use tokio::{sync::mpsc, time::timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

struct Monitor {
    received: mpsc::UnboundedSender<(Uuid, ApplicationHeartbeat)>,
    reject: AtomicBool,
}

impl Consumer for Monitor {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        self.received
            .send((envelope.id(), envelope.decode().unwrap()))
            .unwrap();
        if self.reject.swap(false, Ordering::Relaxed) {
            return Delivery::Retry;
        }
        Delivery::Accepted
    }
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("monitoring", "orders", None).unwrap()
}

struct Capture(mpsc::UnboundedSender<(Uuid, ApplicationHeartbeat)>);

impl Transport for Capture {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        assert_eq!(destination, "monitor");
        self.0
            .send((envelope.id(), envelope.decode().unwrap()))
            .map_err(|_| TransportError::Transient)
    }
}

#[tokio::test(start_paused = true)]
async fn routed_heartbeats_stop_and_reset_uptime_on_same_node_restart() {
    let (capture, mut received) = mpsc::unbounded_channel();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("monitor", Capture(capture)).unwrap();
    builder.route::<ApplicationHeartbeat>("monitor").unwrap();
    let bus = builder.build();
    let policy = HeartbeatPolicy::default();
    let interval = Duration::from_secs(30);
    let mut ids = BTreeSet::new();

    for (nodes, periods) in [(&[29, 30][..], 3), (&[29][..], 1)] {
        let started = tokio::time::Instant::now();
        let mut hosts = Vec::new();
        for &node in nodes {
            let mut host = Host::new(WAIT).unwrap();
            bus.attach_heartbeats(&mut host, "orders", node, origin(), policy)
                .unwrap();
            hosts.push((host.handle(), tokio::spawn(host.run())));
        }
        for period in 1..=periods {
            let before = chrono::Utc::now();
            let mut pending: BTreeSet<_> = nodes.iter().copied().collect();
            for _ in nodes {
                // Paused Tokio time advances to the next timer while we wait.
                let (id, beat) = timeout(interval * 2, received.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(started.elapsed(), interval * period);
                assert_eq!(beat.uptime, interval * period);
                assert_eq!(beat.service_name, "orders");
                assert!((before..=chrono::Utc::now()).contains(&beat.sent_at));
                assert!(ids.insert(id));
                assert!(pending.remove(&beat.node_number));
            }
        }
        for (handle, run) in hosts {
            handle.shutdown();
            timeout(WAIT, run).await.unwrap().unwrap().unwrap();
        }
        assert!(timeout(interval * 3, received.recv()).await.is_err());
    }
}

#[tokio::test]
async fn enabled_host_routes_live_heartbeats_and_continues_after_a_send_failure() {
    let receiver = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap();
    let address = receiver.local_addr().unwrap();
    let publisher = Publisher::try_new(
        BTreeMap::from([(
            "monitor".into(),
            Endpoint::try_new("127.0.0.1", address.port()).unwrap(),
        )]),
        Limits::default(),
    )
    .unwrap();
    let (received, mut heartbeats) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let monitor = tokio::spawn(receiver.run(
        Arc::new(Monitor {
            received,
            reject: AtomicBool::new(true),
        }),
        stop.clone(),
    ));
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("monitor", publisher).unwrap();
    builder.route::<ApplicationHeartbeat>("monitor").unwrap();
    let bus = builder.build();
    assert_eq!(HeartbeatPolicy::default().interval, Duration::from_secs(30));
    let interval = Duration::from_millis(30);

    let mut disabled = Host::new(WAIT).unwrap();
    bus.attach_heartbeats(
        &mut disabled,
        "orders",
        29,
        origin(),
        HeartbeatPolicy {
            enabled: false,
            interval,
        },
    )
    .unwrap();
    assert!(disabled.handle().snapshot().services.is_empty());
    disabled.run().await.unwrap();
    assert!(heartbeats.try_recv().is_err());

    let mut host = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
    bus.attach_heartbeats(
        &mut host,
        "orders",
        29,
        origin(),
        HeartbeatPolicy {
            enabled: true,
            interval,
        },
    )
    .unwrap();
    assert!(heartbeats.try_recv().is_err());
    let handle = host.handle();
    let run = tokio::spawn(host.run());
    let (first_id, first) = timeout(WAIT, heartbeats.recv()).await.unwrap().unwrap();
    let (second_id, second) = timeout(WAIT, heartbeats.recv()).await.unwrap().unwrap();
    assert_ne!(first_id, second_id);
    assert_eq!((&*first.service_name, first.node_number), ("orders", 29));
    assert_eq!((&*second.service_name, second.node_number), ("orders", 29));
    assert!(first.uptime >= interval && second.uptime >= first.uptime + interval);
    assert!(second.sent_at > first.sent_at);
    handle.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();
    stop.cancel();
    timeout(WAIT, monitor).await.unwrap().unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn unconfigured_routes_leave_the_heartbeat_service_running_until_shutdown() {
    let bus = BusBuilder::new(RuntimeBuilder::default().build()).build();
    let mut host = Host::new(WAIT).unwrap();
    bus.attach_heartbeats(&mut host, "orders", 0, origin(), HeartbeatPolicy::default())
        .unwrap();
    let handle = host.handle();
    let run = tokio::spawn(host.run());
    tokio::time::sleep(Duration::from_secs(91)).await;
    assert!(handle.snapshot().ready);
    handle.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();
}
