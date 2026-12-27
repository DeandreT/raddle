//! Phase 2 Wolverine V6.62.0 bidirectional Amazon SQS & SNS (Floci 2.6.0) peer CLI.
//!
//! Invoked by `runners/run-tier1-brokers.sh` (`--profile sqs --broker-uri
//! <http://127.0.0.1:port> --tenant <tenant>`) or standalone (`--profile sns|sqs-sns`).
//!
//! Covers both draining `.NET`'s SQS `interop-sqs-out` Base64 binary message AND
//! verifying wrapped SNS→SQS fanout (`DefaultSnsEnvelopeMapper` /
//! `SnsTopicEnvelopeMapper`) against Floci 2.6.0. SQS scheduled handler retry
//! remains explicitly excluded.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use raddle::wire::{Envelope, WireMessage};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use raddle_sns::wolverine::{WolverineSnsCodec, WolverineSnsPeer};
use raddle_sns::{
    Publisher as SnsPublisher, SubscriptionOptions, Timing, TopicDefinition,
    Topology as SnsTopology,
};
use raddle_sqs::wolverine::{
    WolverineSqsCodec, WolverineSqsEnvelopeMapper, WolverineSqsIdentityScope, WolverineSqsPeer,
};
use raddle_sqs::{
    EnvelopeMapper, QueueDefinition, QueueName, ReceiveSettings, Receiver, Topology as SqsTopology,
};
use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct PutReading {
    sensor: String,
    sequence: u32,
    #[serde(default)]
    note: Option<String>,
}

impl WireMessage for PutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct ReadingReceipt {
    sensor: String,
    sequence: u32,
    accepted: bool,
}

impl WireMessage for ReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct PutReadingAckOnly {
    sensor: String,
    sequence: u32,
    #[serde(default)]
    note: Option<String>,
}

impl WireMessage for PutReadingAckOnly {
    const NAME: &'static str = "interop.put-reading-ack";
    const VERSION: u32 = 1;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct PutReadingFail {
    sensor: String,
    sequence: u32,
    token: String,
}

impl WireMessage for PutReadingFail {
    const NAME: &'static str = "interop.put-reading-fail";
    const VERSION: u32 = 1;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct ReadingV0Control {
    sensor: String,
    sequence: u32,
}

impl WireMessage for ReadingV0Control {
    const NAME: &'static str = "interop.reading-v0";
    const VERSION: u32 = 1;
}

struct Args {
    profile: String,
    broker_uri: String,
    tenant: String,
    sqs_inbound: String,
    sns_topic: String,
    sensor: String,
    sequence: u32,
    note: String,
    timeout_seconds: u64,
}

fn parse_args() -> Result<Args, Box<dyn std::error::Error>> {
    let mut args = Args {
        profile: "sqs-sns".to_owned(),
        broker_uri: String::new(),
        tenant: "tenant-a".to_owned(),
        sqs_inbound: "interop-sqs-out".to_owned(),
        sns_topic: "interop-sns-out".to_owned(),
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: "München 🌐".to_owned(),
        timeout_seconds: 20,
    };

    let mut iter = std::env::args().skip(1);
    while let Some(flag) = iter.next() {
        match flag.as_str() {
            "--profile" => {
                let value = iter.next().ok_or("--profile requires a value")?;
                match value.as_str() {
                    "sqs" | "aws-sqs" | "sqs-sns" => args.profile = value,
                    "sns" | "aws-sns" => args.profile = "sns".to_owned(),
                    other => {
                        return Err(format!("unsupported profile for SQS/SNS peer: {other}").into());
                    }
                }
            }
            "--broker-uri" => {
                args.broker_uri = iter.next().ok_or("--broker-uri requires a value")?;
            }
            "--tenant" => args.tenant = iter.next().ok_or("--tenant requires a value")?,
            "--inbound" => args.sqs_inbound = iter.next().ok_or("--inbound requires a value")?,
            "--outbound" | "--topic" => {
                args.sns_topic = iter.next().ok_or("--outbound requires a value")?;
            }
            "--sensor" => args.sensor = iter.next().ok_or("--sensor requires a value")?,
            "--sequence" => {
                let raw = iter.next().ok_or("--sequence requires a value")?;
                args.sequence = raw.parse()?;
            }
            "--note" => args.note = iter.next().ok_or("--note requires a value")?,
            "--timeout-seconds" => {
                let raw = iter.next().ok_or("--timeout-seconds requires a value")?;
                args.timeout_seconds = raw.parse()?;
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }
    if args.broker_uri.is_empty() {
        return Err("--broker-uri is required".into());
    }
    Ok(args)
}

fn check_loopback_or_https(endpoint: &str) -> Result<(), Box<dyn std::error::Error>> {
    let parsed = Url::parse(endpoint)?;
    let loopback = match parsed.host() {
        Some(url::Host::Domain("localhost")) => true,
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    if parsed.scheme() != "https" && !(parsed.scheme() == "http" && loopback) {
        return Err("AWS endpoint must be HTTPS or numeric loopback HTTP".into());
    }
    Ok(())
}

fn build_aws_clients(
    endpoint: &str,
) -> Result<(aws_sdk_sqs::Client, aws_sdk_sns::Client), Box<dyn std::error::Error>> {
    check_loopback_or_https(endpoint)?;
    let sqs = aws_sdk_sqs::Client::from_conf(
        aws_sdk_sqs::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_sqs::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_sqs::config::Credentials::new(
                "ignore",
                "ignore",
                None,
                None,
                "raddle-floci",
            ))
            .endpoint_url(endpoint)
            .build(),
    );
    let sns = aws_sdk_sns::Client::from_conf(
        aws_sdk_sns::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_sns::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_sns::config::Credentials::new(
                "ignore",
                "ignore",
                None,
                None,
                "raddle-floci",
            ))
            .endpoint_url(endpoint)
            .build(),
    );
    Ok((sqs, sns))
}

fn build_binding() -> Result<Arc<WolverineEndpointBinding>, Box<dyn std::error::Error>> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    registry.json::<ReadingReceipt>()?;
    registry.json::<PutReadingAckOnly>()?;
    registry.json::<PutReadingFail>()?;
    registry.json::<ReadingV0Control>()?;
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?);

    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    aliases.register_identity::<ReadingReceipt>("interop.reading-receipt", 1)?;
    aliases.register_identity::<PutReadingAckOnly>("interop.put-reading-ack", 1)?;
    aliases.register_identity::<PutReadingFail>("interop.put-reading-fail", 1)?;
    aliases.register_identity::<ReadingV0Control>("interop.reading-v0", 0)?;

    let mut allowlist = ReplyUriAllowlist::new();
    allowlist.allow_prefix(ReplyUriPrefix::SqsQueue {
        prefix: "wolverine-reply-".to_owned(),
    })?;

    Ok(Arc::new(
        WolverineEndpointBinding::new(
            Arc::new(aliases),
            codecs,
            WolverineLimits::default(),
            Arc::new(allowlist),
        )?
        .with_foreign_dispatch(true),
    ))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    let (sqs_client, sns_client) = build_aws_clients(&args.broker_uri)?;
    let sqs_topology = SqsTopology::new(sqs_client.clone(), Timing::default());
    let sns_topology = SnsTopology::new(sns_client.clone(), Timing::default());
    let binding = build_binding()?;
    let sqs_codec = WolverineSqsCodec::new(Arc::clone(&binding));
    let sns_codec = WolverineSnsCodec::new(binding);
    let sqs_peer = WolverineSqsPeer::new(sqs_codec.clone());
    let sns_peer = WolverineSnsPeer::new(sns_codec);
    let mapper: Arc<dyn EnvelopeMapper> = Arc::new(WolverineSqsEnvelopeMapper::new(sqs_codec));
    let timeout = Duration::from_secs(args.timeout_seconds);

    let mut sqs_dotnet_received = Vec::new();
    let mut sns_fanout_verified = false;

    // 1. Unless invoked strictly for sns-only, drain and verify .NET's SQS Base64 binary PutReading.
    if args.profile != "sns" {
        let inbound_queue = sqs_topology
            .resolve(&QueueName::new(&args.sqs_inbound)?, None)
            .await?;
        let settings = ReceiveSettings {
            wait_seconds: 1,
            visibility_seconds: 20,
            batch_size: 1,
            max_in_flight: 1,
            delete_batch_size: 1,
            ..ReceiveSettings::default()
        };
        let mut receiver =
            Receiver::new(sqs_client.clone(), inbound_queue, settings)?.mapper(Arc::clone(&mapper));
        let scope = WolverineSqsIdentityScope {
            broker: args.broker_uri.clone(),
            tenant_id: Some(args.tenant.clone()),
            queue_name: args.sqs_inbound.clone(),
        };
        let deadline = Instant::now() + timeout;
        while sqs_dotnet_received.is_empty() {
            if Instant::now() >= deadline {
                return Err("timed out waiting for .NET SQS PutReading".into());
            }
            for (mut delivery, _, decoded) in sqs_peer
                .receive_decoded(&mut receiver, None, Some(&scope))
                .await?
            {
                match decoded {
                    WolverineDecoded::Message(msg) => {
                        let reading = msg.envelope.decode::<PutReading>()?;
                        sqs_peer.complete(&receiver, &mut delivery).await?;
                        sqs_dotnet_received.push(serde_json::json!({
                            "sensor": reading.sensor,
                            "sequence": reading.sequence,
                            "note": reading.note,
                            "id": msg.envelope.id().to_string(),
                        }));
                        break;
                    }
                    WolverineDecoded::Control { .. } => {
                        sqs_peer.complete(&receiver, &mut delivery).await?;
                    }
                    other => return Err(format!("unexpected SQS disposition: {other:?}").into()),
                }
            }
        }
    }

    // 2. Verify live SNS -> SQS wrapped Base64 binary fanout against Floci 2.6.0.
    let topic = sns_topology
        .declare(TopicDefinition::new(&args.sns_topic)?)
        .await?;
    let suffix = Uuid::new_v4().simple().to_string();
    let sub_queue_name = format!("interop-sns-sub-{}", &suffix[..8]);
    let sub_queue = sqs_topology
        .declare(QueueDefinition::new(QueueName::new(&sub_queue_name)?))
        .await?;
    let subscription = sns_topology
        .subscribe_sqs(
            &topic,
            &sqs_topology,
            &sub_queue,
            SubscriptionOptions {
                raw_message_delivery: false,
                grant_queue_send: false,
                ..SubscriptionOptions::default()
            },
        )
        .await?;

    let route = sns_peer.standard_route(topic.clone(), WolverineMetadata::default())?;
    let sns_pub = SnsPublisher::new(
        sns_client,
        BTreeMap::from([("topic".to_owned(), route)]),
        Timing::default(),
    )?;
    let probe = PutReading {
        sensor: args.sensor.clone(),
        sequence: args.sequence + 1,
        note: Some(args.note.clone()),
    };
    let envelope = Envelope::encode(&probe)?;
    let publication = sns_peer
        .publish_standard(&sns_pub, "topic", &envelope, None)
        .await?;

    let sub_settings = ReceiveSettings {
        wait_seconds: 1,
        visibility_seconds: 20,
        batch_size: 1,
        max_in_flight: 1,
        delete_batch_size: 1,
        ..ReceiveSettings::default()
    };
    let mut sub_rx = Receiver::new(sqs_client, sub_queue.clone(), sub_settings)?.mapper(mapper);
    let sub_scope = WolverineSqsIdentityScope {
        broker: args.broker_uri.clone(),
        tenant_id: Some(args.tenant.clone()),
        queue_name: sub_queue_name,
    };
    let deadline = Instant::now() + timeout;
    while !sns_fanout_verified {
        if Instant::now() >= deadline {
            let _ = sns_topology.unsubscribe(&subscription).await;
            let _ = sqs_topology.delete(&sub_queue).await;
            return Err("timed out waiting for SNS->SQS wrapped Wolverine message".into());
        }
        for (mut delivery, notif, decoded) in sqs_peer
            .receive_decoded(&mut sub_rx, Some(topic.arn()), Some(&sub_scope))
            .await?
        {
            if let WolverineDecoded::Message(msg) = decoded {
                let echo = msg.envelope.decode::<PutReading>()?;
                sqs_peer.complete(&sub_rx, &mut delivery).await?;
                if echo != probe
                    || notif.as_ref().map(|n| n.topic_arn.as_str()) != Some(topic.arn())
                {
                    let _ = sns_topology.unsubscribe(&subscription).await;
                    let _ = sqs_topology.delete(&sub_queue).await;
                    return Err("SNS->SQS wrapped fanout verification mismatch".into());
                }
                sns_fanout_verified = true;
                break;
            }
        }
    }

    let _ = sns_topology.unsubscribe(&subscription).await;
    let _ = sqs_topology.delete(&sub_queue).await;

    println!(
        "{}",
        serde_json::json!({
            "ok": true,
            "profile": args.profile,
            "tenant": args.tenant,
            "sqsInbound": args.sqs_inbound,
            "snsTopic": args.sns_topic,
            "snsPublishedMessageId": publication.message_id,
            "sqsDotnetReceived": sqs_dotnet_received,
            "snsFanoutVerified": sns_fanout_verified,
        })
    );
    Ok(())
}
