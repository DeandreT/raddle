use super::*;
use crate::{Bounds, ConsumerConfig, Core, Provision, Route, StorageType, StreamConfig};
use async_nats::ConnectOptions;
use raddle::wire::{EnvelopeLimits, WireMessage};
use serde::{Deserialize, Serialize};

const LIMIT: usize = 512;

#[derive(Deserialize, Serialize)]
struct Probe(String);

impl WireMessage for Probe {
    const NAME: &'static str = "test.nats.pull-body-limit";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires disposable real NATS JetStream fixture"]
async fn pull_discards_only_the_oversized_payload()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let url = std::env::var("RADDLE_NATS_URL")?;
    let endpoint = url::Url::parse(&url).map_err(|_| "invalid NATS fixture URL")?;
    assert!(endpoint.host_str().is_some_and(|host| {
        host.trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    }));
    tokio::time::timeout(Duration::from_secs(25), async {
        let stream = format!("test_{}", uuid::Uuid::new_v4().simple());
        let subject = format!("{stream}.orders");
        let core = Core::connect(
            &url,
            ConnectOptions::new(),
            vec![Route {
                alias: "dead".into(),
                subject: format!("{stream}.dead"),
            }],
            Bounds {
                envelope: EnvelopeLimits {
                    max_bytes: LIMIT,
                    ..EnvelopeLimits::default()
                },
                prefetch: 4,
                ..Bounds::default()
            },
        )
        .await?;
        let raw = async_nats::jetstream::new(core.client.clone());
        let jet = JetStream::new(core.clone(), None)?;
        jet.provision_stream(
            StreamConfig {
                name: stream.clone(),
                subjects: vec![format!("{stream}.>")],
                storage: StorageType::Memory,
                ..StreamConfig::default()
            },
            Provision::Create,
        )
        .await?;
        let mut receiver = jet
            .receiver(
                &stream,
                ConsumerConfig {
                    durable_name: Some("orders".into()),
                    filter_subject: subject.clone(),
                    ack_wait: Duration::from_secs(10),
                    max_ack_pending: 4,
                    ..ConsumerConfig::default()
                },
                Provision::Create,
                Source {
                    client: "fixture".into(),
                    tenant: "trusted".into(),
                    endpoint: "orders".into(),
                },
                Duration::from_secs(20),
            )
            .await?;
        let probe = |body| {
            Envelope::with_identity(
                uuid::Uuid::new_v4(),
                chrono::DateTime::UNIX_EPOCH,
                &Probe(body),
            )
        };
        let overhead = probe(String::new())?.to_vec()?.len();
        let mut expected = Vec::new();
        for size in [LIMIT, LIMIT + 1, LIMIT - 1] {
            let envelope = probe("x".repeat(size - overhead))?;
            let payload = envelope.to_vec()?;
            assert_eq!(payload.len(), size);
            assert_eq!(Envelope::from_slice(&payload, EnvelopeLimits::default())?.id(), envelope.id());
            let ack = raw
                .send_publish(
                    subject.clone(),
                    PublishMessage::build()
                        .payload(payload.into())
                        .header("Fixture-Case", "size-boundary"),
                )
                .await?
                .await?;
            expected.push((ack.sequence, envelope.id()));
        }

        let page = receiver.receive(3, Duration::from_secs(3)).await?;
        let [mut exact, mut oversized, mut following] =
            <[_; 3]>::try_from(page).map_err(|_| "expected one page with all three deliveries")?;
        assert_eq!(exact.position().sequence, expected[0].0);
        assert_eq!(exact.body()?.len(), LIMIT);
        assert_eq!(exact.decode()?.id(), expected[0].1);
        exact.complete().await?;

        let poison_sequence = oversized.position().sequence;
        assert_eq!(poison_sequence, expected[1].0);
        assert!(oversized.message.payload.is_empty(), "receipt retained oversized SDK payload bytes");
        assert!(matches!(
            oversized.decode(),
            Err(WireError::Invalid("envelope exceeds byte limit"))
        ));
        assert!(matches!(
            oversized.decode_with(|_| panic!("oversized payload reached the mapper")),
            Err(WireError::Invalid("body limit"))
        ));
        assert!(oversized.headers().and_then(|h| h.get("Fixture-Case")).is_some());
        assert!(matches!(
            oversized.dead_letter("dead").await,
            Err(Error::Invalid("DLQ payload too large"))
        ));

        assert_eq!(following.position().sequence, expected[2].0);
        assert_eq!(following.decode()?.id(), expected[2].1);
        following.complete().await?;
        let inspected_stream = raw.get_stream(&stream).await?;
        let mut consumer = inspected_stream.get_consumer::<ConsumerConfig>("orders").await?;
        let info = consumer.info().await?;
        assert_eq!(info.num_ack_pending, 1);
        assert_eq!(info.num_pending, 0);
        assert_eq!(info.ack_floor.stream_sequence, expected[0].0);

        oversized.retry(None).await?;
        let mut redelivered = receiver
            .receive(1, Duration::from_secs(3))
            .await?
            .pop()
            .ok_or("expected native redelivery")?;
        assert_eq!(redelivered.position().sequence, poison_sequence);
        assert!(redelivered.position().attempt > oversized.position().attempt);
        assert!(redelivered.message.payload.is_empty());
        assert!(matches!(redelivered.body(), Err(WireError::Invalid("body limit"))));
        redelivered.terminate_without_retention().await?;
        let info = consumer.info().await?;
        assert_eq!(info.num_ack_pending, 0);
        assert_eq!(info.num_pending, 0);
        assert_eq!(info.ack_floor.stream_sequence, expected[2].0);
        assert_eq!(raw.get_stream(&stream).await?.cached_info().state.messages, 3);
        println!(
            "pull body bytes exact={LIMIT} rejected={} following={}; rejected receipt retained no body or DLQ copy, pending=1, same sequence redelivered, explicit TERM drained pending",
            LIMIT + 1,
            LIMIT - 1
        );
        raw.delete_stream(&stream).await?;
        core.close().await?;
        Ok(())
    })
    .await?
}
