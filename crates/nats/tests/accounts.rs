//! Tests against NATS with two authenticated JetStream accounts and a non-default API domain.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use async_nats::jetstream::message::PublishMessage;
use futures_util::StreamExt;
use raddle::wire::{Envelope, WireMessage};
use raddle_nats::{
    Bounds, Clients, ConnectOptions, ConsumerConfig, Core, Error, JetStream, Provision,
    PublishOptions, Route, Source, StreamConfig,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[path = "accounts/cross_account_mirror.rs"]
mod cross_account_mirror;
#[cfg(feature = "host-native-ack")]
#[path = "accounts/inbound_tenant.rs"]
mod inbound_tenant;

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
#[ignore = "requires a disposable NATS domain with north and metadata-only reader credentials"]
async fn verifies_external_resources_and_reopens_named_progress_without_rewriting() {
    let stream_name = format!("verify_{}", uuid::Uuid::new_v4().simple());
    let subject = format!("{stream_name}.orders");
    let owner = core(options("north"), &subject, 8).await;
    let reader = core(options("reader"), &subject, 8).await;
    let writer = JetStream::new(owner.clone(), Some(DOMAIN)).unwrap();
    let read_only = JetStream::new(reader.clone(), Some(DOMAIN)).unwrap();
    let stream = StreamConfig {
        name: stream_name.clone(),
        subjects: vec![subject.clone()],
        description: Some("operator-owned".into()),
        ..Default::default()
    };
    writer
        .provision_stream(stream.clone(), Provision::Create)
        .await
        .unwrap();
    let work = consumer("workers", &subject);
    let mut original = writer
        .receiver(
            &stream_name,
            work.clone(),
            Provision::Create,
            source("north"),
            LEASE_BUDGET,
        )
        .await
        .unwrap();
    read_only
        .provision_stream(stream.clone(), Provision::Verify)
        .await
        .unwrap();
    let verified = read_only
        .receiver(
            &stream_name,
            work.clone(),
            Provision::Verify,
            source("north"),
            LEASE_BUDGET,
        )
        .await
        .unwrap();
    drop(verified);

    let different_stream = StreamConfig {
        description: Some("drift".into()),
        ..stream.clone()
    };
    assert!(matches!(
        read_only
            .provision_stream(different_stream.clone(), Provision::Verify)
            .await,
        Err(Error::Drift)
    ));
    assert!(matches!(
        read_only
            .provision_stream(different_stream, Provision::Update)
            .await,
        Err(Error::Uncertain)
    ));
    let different_consumer = ConsumerConfig {
        ack_wait: Duration::from_secs(8),
        ..work.clone()
    };
    assert!(matches!(
        read_only
            .receiver(
                &stream_name,
                different_consumer,
                Provision::Verify,
                source("north"),
                LEASE_BUDGET,
            )
            .await,
        Err(Error::Drift)
    ));
    let missing = StreamConfig {
        name: format!("{stream_name}_absent"),
        ..stream.clone()
    };
    assert!(matches!(
        read_only
            .provision_stream(missing.clone(), Provision::Verify)
            .await,
        Err(Error::Uncertain)
    ));
    let sdk = options("north")
        .connect(std::env::var("RADDLE_NATS_URL").unwrap())
        .await
        .unwrap();
    let observed = async_nats::jetstream::with_domain(sdk.clone(), DOMAIN);
    assert!(observed.get_stream(&missing.name).await.is_err());
    let actual = observed.get_stream(&stream_name).await.unwrap();
    assert_eq!(actual.cached_info().config.description, stream.description);
    let actual_work: async_nats::jetstream::consumer::PullConsumer =
        actual.get_consumer("workers").await.unwrap();
    assert_eq!(actual_work.cached_info().config.ack_wait, work.ack_wait);

    for n in 1..=2 {
        writer
            .send(
                "orders",
                &Envelope::encode(&Order(n)).unwrap(),
                PublishOptions::default(),
            )
            .await
            .unwrap();
    }
    let mut first = original.receive(1, WAIT).await.unwrap().pop().unwrap();
    assert_eq!(first.decode().unwrap().decode::<Order>().unwrap().0, 1);
    first.complete().await.unwrap();
    drop(first);
    drop(original);
    let mut reopened = writer
        .receiver(
            &stream_name,
            work,
            Provision::Verify,
            source("north"),
            LEASE_BUDGET,
        )
        .await
        .unwrap();
    let mut second = reopened.receive(1, WAIT).await.unwrap().pop().unwrap();
    assert_eq!(second.decode().unwrap().decode::<Order>().unwrap().0, 2);
    second.complete().await.unwrap();
    drop(second);
    drop(reopened);
    drop(read_only);
    drop(writer);
    sdk.drain().await.unwrap();
    reader.close().await.unwrap();
    owner.close().await.unwrap();
    println!(
        "metadata-only credentials verified and rejected drift without writes; denied update and absent resource had no effects; named cursor resumed at second original"
    );
}

#[tokio::test]
#[ignore = "requires an isolated JetStream broker in the closure domain"]
async fn native_topology_mirror_and_filtered_source_preserve_their_declared_boundaries() {
    use async_nats::jetstream::stream::Source as StreamSource;

    let prefix = format!("native_{}", uuid::Uuid::new_v4().simple());
    let primary = format!("{prefix}_primary");
    let subject = format!("{prefix}.orders");
    let ignored = format!("{prefix}.ignored");
    let client = core(options("north"), &subject, 8).await;
    let jet = JetStream::new(client.clone(), Some(DOMAIN)).unwrap();
    let intake = StreamConfig {
        name: primary.clone(),
        subjects: vec![subject.clone(), ignored.clone()],
        ..Default::default()
    };
    let mirror = StreamConfig {
        name: format!("{prefix}_mirror"),
        mirror: Some(StreamSource {
            name: primary.clone(),
            start_sequence: Some(2),
            ..Default::default()
        }),
        ..Default::default()
    };
    let sourced = StreamConfig {
        name: format!("{prefix}_source"),
        sources: Some(vec![StreamSource {
            name: primary,
            filter_subject: Some(subject.clone()),
            ..Default::default()
        }]),
        ..Default::default()
    };
    for config in [intake, mirror.clone(), sourced.clone()] {
        jet.provision_stream(config.clone(), Provision::Create)
            .await
            .unwrap();
        jet.provision_stream(config, Provision::Verify)
            .await
            .unwrap();
    }
    let original = [
        (subject.as_str(), Envelope::encode(&Order(1)).unwrap()),
        (ignored.as_str(), Envelope::encode(&Order(2)).unwrap()),
        (subject.as_str(), Envelope::encode(&Order(3)).unwrap()),
    ];
    for (index, (subject, envelope)) in original.iter().enumerate() {
        let receipt = jet
            .send_subject(subject, envelope, PublishOptions::default())
            .await
            .unwrap();
        assert_eq!(receipt.sequence, (index + 1) as u64);
    }
    for (config, expected) in [(mirror, [1, 2]), (sourced, [0, 2])] {
        let mut receiver = jet
            .receiver(
                &config.name,
                consumer("observe", ""),
                Provision::Create,
                source("north"),
                LEASE_BUDGET,
            )
            .await
            .unwrap();
        for index in expected {
            let mut held = receiver.receive(1, WAIT).await.unwrap().pop().unwrap();
            assert_eq!(held.decode().unwrap().id(), original[index].1.id());
            held.complete().await.unwrap();
        }
        assert!(receiver.receive(1, IDLE).await.unwrap().is_empty());
    }
    drop(jet);
    client.close().await.unwrap();
    println!(
        "mirror starts at original sequence 2; filtered source excludes the unrelated subject; both preserve message identity"
    );
}

#[tokio::test]
#[ignore = "requires an isolated JetStream broker in the closure domain"]
async fn native_topology_interest_and_work_queue_retain_work_under_different_conditions() {
    use raddle_nats::RetentionPolicy;

    let prefix = format!("retention_{}", uuid::Uuid::new_v4().simple());
    let client = core(options("north"), "unused", 8).await;
    let jet = JetStream::new(client.clone(), Some(DOMAIN)).unwrap();
    let peer = options("north")
        .connect(std::env::var("RADDLE_NATS_URL").unwrap())
        .await
        .unwrap();
    let inspect = async_nats::jetstream::with_domain(peer.clone(), DOMAIN);
    for (suffix, retention, before_consumer) in [
        ("work", RetentionPolicy::WorkQueue, 1),
        ("interest", RetentionPolicy::Interest, 0),
    ] {
        let stream = format!("{prefix}_{suffix}");
        let subject = format!("{prefix}.{suffix}");
        let config = StreamConfig {
            name: stream.clone(),
            subjects: vec![subject.clone()],
            retention,
            ..Default::default()
        };
        jet.provision_stream(config.clone(), Provision::Create)
            .await
            .unwrap();
        jet.provision_stream(config, Provision::Verify)
            .await
            .unwrap();
        let early = Envelope::encode(&Order(1)).unwrap();
        jet.send_subject(&subject, &early, PublishOptions::default())
            .await
            .unwrap();
        let actual = inspect.get_stream(&stream).await.unwrap();
        assert_eq!(actual.cached_info().state.messages, before_consumer);
        let mut worker = jet
            .receiver(
                &stream,
                consumer("observe", &subject),
                Provision::Create,
                source("north"),
                LEASE_BUDGET,
            )
            .await
            .unwrap();
        let expected = if before_consumer == 0 {
            assert!(worker.receive(1, IDLE).await.unwrap().is_empty());
            let newer = Envelope::encode(&Order(2)).unwrap();
            jet.send_subject(&subject, &newer, PublishOptions::default())
                .await
                .unwrap();
            newer
        } else {
            early
        };
        let mut delivered = worker.receive(1, WAIT).await.unwrap().pop().unwrap();
        assert_eq!(delivered.decode().unwrap().id(), expected.id());
        delivered.complete().await.unwrap();
        let after = inspect.get_stream(&stream).await.unwrap();
        assert_eq!(after.cached_info().state.messages, 0);
    }
    drop(jet);
    peer.drain().await.unwrap();
    client.close().await.unwrap();
    println!(
        "work queue retained pre-consumer work; interest discarded pre-consumer work and kept a later interested input; ACK removed both held originals"
    );
}

#[tokio::test]
#[ignore = "requires a disposable NATS broker with authenticated JetStream accounts"]
async fn jetstream_raw_native_round_trips_with_explicit_identity_and_bound_headers() {
    let stream = format!("raw_{}", uuid::Uuid::new_v4().simple());
    let subject = format!("{stream}.orders");
    let configured = core(options("north"), &subject, 8).await;
    let jet = JetStream::new(configured.clone(), Some(DOMAIN))
        .unwrap()
        .with_dedup_scope(source("north"))
        .unwrap();
    jet.provision_stream(
        StreamConfig {
            name: stream.clone(),
            subjects: vec![subject.clone()],
            ..Default::default()
        },
        Provision::Create,
    )
    .await
    .unwrap();
    let mut inbound = jet
        .receiver(
            &stream,
            consumer("native", &subject),
            Provision::Create,
            source("north"),
            LEASE_BUDGET,
        )
        .await
        .unwrap();
    let raw_client = options("north")
        .connect(std::env::var("RADDLE_NATS_URL").unwrap())
        .await
        .unwrap();
    let raw_jet = async_nats::jetstream::with_domain(raw_client.clone(), DOMAIN);
    let mut observer = raw_client.subscribe(subject.clone()).await.unwrap();
    raw_client.flush().await.unwrap();
    let body = b"73";
    let mut outgoing = PublishOptions {
        expected_stream: Some(stream.clone()),
        deduplication_id: Some("order-73".into()),
        ..Default::default()
    };
    outgoing.headers.insert("content-type", "application/json");
    outgoing.headers.append("flavor", "one");
    outgoing.headers.append("flavor", "two");
    let mut forbidden = outgoing.clone();
    forbidden.headers.insert("nAtS-sChEdUlE", "@every 1s");
    assert!(matches!(
        jet.send_native("orders", body, forbidden).await,
        Err(Error::Invalid("native JetStream control header"))
    ));
    let published = jet
        .send_native("orders", body, outgoing.clone())
        .await
        .unwrap();
    assert!(!published.duplicate);
    let received = tokio::time::timeout(WAIT, observer.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received.payload.as_ref(), body);
    let headers = received.headers.unwrap();
    assert_eq!(
        headers.get("content-type").unwrap().as_str(),
        "application/json"
    );
    assert_eq!(
        headers
            .get_all("flavor")
            .map(|value| value.as_str())
            .collect::<Vec<_>>(),
        ["one", "two"]
    );
    assert!(
        headers
            .get("Nats-Msg-Id")
            .unwrap()
            .as_str()
            .starts_with("raddle-")
    );
    let repeat = jet.send_native("orders", body, outgoing).await.unwrap();
    assert!(repeat.duplicate);
    assert_eq!(repeat.sequence, published.sequence);

    let foreign = raw_jet
        .send_publish(
            subject,
            PublishMessage::build()
                .header("content-type", "application/json")
                .header("tenant-id", "south")
                .header("foreign-id", "external-74")
                .payload(b"74".as_slice().into()),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    let mut sent = inbound.receive(1, WAIT).await.unwrap().pop().unwrap();
    assert_eq!(sent.position().sequence, published.sequence);
    sent.complete().await.unwrap();
    let mut held = inbound.receive(1, WAIT).await.unwrap().pop().unwrap();
    assert_eq!(held.position().sequence, foreign.sequence);
    assert_eq!(held.source().tenant, "north");
    assert_eq!(
        held.headers().unwrap().get("tenant-id").unwrap().as_str(),
        "south"
    );
    assert_eq!(
        held.headers().unwrap().get("foreign-id").unwrap().as_str(),
        "external-74"
    );
    assert!(held.decode().is_err());
    let scope = format!("north:{stream}:{}", held.position().sequence);
    let digest = Sha256::digest(scope.as_bytes());
    let id = uuid::Uuid::from_slice(&digest[..16]).unwrap();
    let published_at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let map = |bytes: &[u8]| {
        Envelope::with_identity(id, published_at, &Order(serde_json::from_slice(bytes)?))
    };
    let mapped = held.decode_with(map).unwrap();
    assert_eq!(held.decode_with(map).unwrap().id(), mapped.id());
    assert_eq!(mapped.decode::<Order>().unwrap().0, 74);
    assert!(!mapped.headers().contains_key("tenant-id"));
    held.complete().await.unwrap();
    assert!(inbound.receive(1, IDLE).await.unwrap().is_empty());
    drop(observer);
    raw_client.drain().await.unwrap();
    configured.close().await.unwrap();
    println!(
        "foreign peer saw raw bytes, ordered repeated headers and scoped dedup; Raddle mapped a foreign raw publication without trusting its tenant claim"
    );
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
