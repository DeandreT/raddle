//! Tests against NATS with two authenticated JetStream accounts and a non-default API domain.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use raddle_nats::{
    Bounds, Clients, ConnectOptions, ConsumerConfig, Core, Error, JetStream, Provision,
    PublishOptions, Route, Source, StreamConfig,
};
use serde::{Deserialize, Serialize};

const WAIT: Duration = Duration::from_secs(2);
const IDLE: Duration = Duration::from_millis(100);
const LEASE_BUDGET: Duration = Duration::from_secs(10);
const DOMAIN: &str = "closure";

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.order";
    const VERSION: u32 = 1;
}

fn source(tenant: &str) -> Source {
    Source {
        client: "regional".into(),
        tenant: tenant.into(),
        endpoint: "orders".into(),
    }
}

fn options(tenant: &str) -> ConnectOptions {
    ConnectOptions::new().user_and_password(tenant.into(), format!("{tenant}-fixture"))
}

async fn core(options: ConnectOptions, subject: &str, prefetch: u16) -> Core {
    Core::connect(
        &std::env::var("RADDLE_NATS_URL").unwrap(),
        options,
        vec![
            Route {
                alias: "orders".into(),
                subject: subject.into(),
            },
            Route {
                alias: "dead".into(),
                subject: format!("{subject}.dead"),
            },
            Route {
                alias: "absent".into(),
                subject: format!("{subject}.absent"),
            },
        ],
        Bounds {
            operation_timeout: WAIT,
            prefetch,
            ..Bounds::default()
        },
    )
    .await
    .unwrap()
}

fn consumer(name: &str, filter: &str) -> ConsumerConfig {
    ConsumerConfig {
        durable_name: Some(name.into()),
        filter_subject: filter.into(),
        ack_wait: Duration::from_secs(5),
        max_ack_pending: 8,
        ..ConsumerConfig::default()
    }
}

#[tokio::test]
#[ignore = "requires a disposable NATS broker with authenticated north/south JetStream accounts"]
async fn isolated_accounts_provision_settle_and_dead_letter_on_the_same_subjects() {
    let stream = format!("orders_{}", uuid::Uuid::new_v4().simple());
    let subject = format!("{stream}.orders");
    let dead_subject = format!("{subject}.dead");
    let north = core(options("north"), &subject, 8).await;
    let south = core(options("south"), &subject, 8).await;
    let clients = Clients::new(
        vec![],
        [("north", &north), ("south", &south)]
            .into_iter()
            .map(|(tenant, core)| {
                (
                    "regional".into(),
                    tenant.into(),
                    JetStream::new(core.clone(), Some(DOMAIN))
                        .unwrap()
                        .with_dedup_scope(source(tenant))
                        .unwrap(),
                )
            })
            .collect(),
    )
    .unwrap();
    assert!(clients.jetstream("regional", "unknown").is_err());
    let mut receivers = Vec::new();
    for tenant in ["north", "south"] {
        let jet = clients.jetstream("regional", tenant).unwrap();
        let config = StreamConfig {
            name: stream.clone(),
            subjects: vec![subject.clone(), dead_subject.clone()],
            ..StreamConfig::default()
        };
        jet.provision_stream(config.clone(), Provision::Create)
            .await
            .unwrap();
        jet.provision_stream(config, Provision::Verify)
            .await
            .unwrap();
        let orders = jet
            .receiver(
                &stream,
                consumer("workers", &subject),
                Provision::Create,
                source(tenant),
                LEASE_BUDGET,
            )
            .await
            .unwrap();
        let dead = jet
            .receiver(
                &stream,
                consumer("audit", &dead_subject),
                Provision::Create,
                source(tenant),
                LEASE_BUDGET,
            )
            .await
            .unwrap();
        receivers.push((tenant, orders, dead));
    }
    let identity = uuid::Uuid::new_v4();
    let created = chrono::Utc::now();
    for (tenant, other, value) in [("north", "south", 1), ("south", "north", 2)] {
        let message = Envelope::with_identity(identity, created, &Order(value))
            .unwrap()
            .with_header("tenant-id".into(), other.into())
            .unwrap();
        let mut options = PublishOptions::default();
        options.headers.insert("tenant-id", other);
        let jet = clients.jetstream("regional", tenant).unwrap();
        let sent = jet.send("orders", &message, options.clone()).await.unwrap();
        let duplicate = jet.send("orders", &message, options).await.unwrap();
        assert_eq!(sent.sequence, 1, "fresh stream in each account");
        assert!(!sent.duplicate);
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.sequence, sent.sequence);
    }
    for (tenant, mut orders, mut dead) in receivers {
        let value = if tenant == "north" { 1 } else { 2 };
        let mut held = orders.receive(1, WAIT).await.unwrap().pop().unwrap();
        assert_eq!(held.source().tenant, tenant);
        let original = held.decode().unwrap();
        assert_eq!(original.id(), identity);
        assert_eq!(original.decode::<Order>().unwrap().0, value);
        assert_ne!(original.headers().get("tenant-id").unwrap(), tenant);
        let dlq = held.dead_letter("dead").await.unwrap();
        let mut copy = dead.receive(1, WAIT).await.unwrap().pop().unwrap();
        assert_eq!(copy.source().tenant, tenant);
        assert_eq!(copy.position().sequence, dlq.sequence);
        assert_eq!(
            copy.decode().unwrap().to_vec().unwrap(),
            original.to_vec().unwrap()
        );
        copy.complete().await.unwrap();
        assert!(orders.receive(1, IDLE).await.unwrap().is_empty());
        assert!(dead.receive(1, IDLE).await.unwrap().is_empty());
    }
    drop(clients);
    north.close().await.unwrap();
    south.close().await.unwrap();
    println!(
        "domain={DOMAIN}; account-local resources, dedup, DLQ and settlement; \
         equal UUID and topology, no cross-tenant deliveries"
    );
}

#[tokio::test]
#[ignore = "requires a disposable NATS broker with an authenticated north account"]
async fn core_queue_delivery_request_correlation_and_slow_consumer_are_observable() {
    let subject = format!("orders.{}", uuid::Uuid::new_v4().simple());
    let (events, mut overflow) = tokio::sync::mpsc::channel(16);
    let observable = options("north").event_callback(move |event| {
        let events = events.clone();
        async move {
            if matches!(event, async_nats::Event::SlowConsumer(_)) {
                let _ = events.try_send(());
            }
        }
    });
    let sender = core(options("north"), &subject, 8).await;
    let first = core(observable, &subject, 1).await;
    let second = core(options("north"), &subject, 8).await;
    let mut left = first
        .subscribe(&subject, Some("workers"), source("north"))
        .await
        .unwrap();
    let mut right = second
        .subscribe(&subject, Some("workers"), source("north"))
        .await
        .unwrap();
    let request = Envelope::encode(&Order(10)).unwrap();
    assert!(matches!(
        sender.request("absent", &request).await,
        Err(Error::NoResponders)
    ));
    let serve = async {
        let received = tokio::select! {
            delivery = left.receive(WAIT) => delivery,
            delivery = right.receive(WAIT) => delivery,
        }
        .unwrap()
        .unwrap();
        assert_eq!(received.decode().unwrap().id(), request.id());
        received
            .respond(&Envelope::encode(&Order(11)).unwrap())
            .await
            .unwrap();
    };
    let (reply, ()) = tokio::join!(sender.request("orders", &request), serve);
    assert_eq!(reply.unwrap().decode::<Order>().unwrap().0, 11);
    assert!(left.receive(IDLE).await.unwrap().is_none());
    assert!(right.receive(IDLE).await.unwrap().is_none());
    drop(left);
    drop(right);

    let wildcard = format!("{subject}.>");
    let mut slow = first
        .subscribe(&wildcard, None, source("north"))
        .await
        .unwrap();
    let dynamic = format!("{subject}.burst");
    for value in 0..4 {
        sender
            .send_subject(&dynamic, &Envelope::encode(&Order(value)).unwrap())
            .await
            .unwrap();
    }
    tokio::time::timeout(WAIT, async {
        for _ in 0..3 {
            assert_eq!(overflow.recv().await, Some(()));
        }
    })
    .await
    .unwrap();
    let delivered = slow.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(delivered.subject(), dynamic);
    assert_eq!(delivered.decode().unwrap().decode::<Order>().unwrap().0, 0);
    assert!(slow.receive(IDLE).await.unwrap().is_none());
    drop(slow);
    first.close().await.unwrap();
    second.close().await.unwrap();
    sender.close().await.unwrap();
    println!(
        "Core queue delivered request to one member; correlated reply, no-responder and bounded queue loss observed"
    );
}
