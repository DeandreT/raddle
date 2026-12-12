//! Isolated SNS -> SQS qualification caller. Provision, publish, and consume
//! are intentionally separate roles so the receiving process cannot self-publish.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_sqs::types::QueueAttributeName;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, Cancellation, LocalQueue, QueueError, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use raddle_sns::wolverine::{WolverineSnsCodec, WolverineSnsEnvelopeMapper, WolverineSnsPeer};
use raddle_sns::{
    EnvelopeMapper, Publisher, Subscription, SubscriptionOptions, Timing, TopicDefinition,
};
use raddle_sqs::wolverine::{WolverineSqsCodec, WolverineSqsEnvelopeMapper, WolverineSqsPeer};
use raddle_sqs::{Queue, QueueDefinition, QueueName, ReceiveSettings, Receiver, Topology};
use serde::{Deserialize, Serialize};
use serde_json::json;
use url::{Host, Url};
use uuid::Uuid;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct PutReading {
    sensor: String,
    sequence: u32,
    note: String,
}

impl WireMessage for PutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

fn binding() -> Result<Arc<WolverineEndpointBinding>, Box<dyn std::error::Error>> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    Ok(Arc::new(WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )?))
}

async fn queue_counts(
    queues: &Topology,
    queue: &Queue,
) -> Result<BTreeMap<String, String>, raddle_sqs::Error> {
    let counts = queues
        .attributes(
            queue,
            vec![
                QueueAttributeName::ApproximateNumberOfMessages,
                QueueAttributeName::ApproximateNumberOfMessagesNotVisible,
                QueueAttributeName::ApproximateNumberOfMessagesDelayed,
            ],
        )
        .await?;
    Ok(counts
        .into_iter()
        .map(|(key, value)| (key.as_str().to_owned(), value))
        .collect())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [
        role,
        endpoint,
        topic_name,
        queue_name,
        delivery_mode,
        sensor,
        sequence,
        correlation,
    ] = args.as_slice()
    else {
        return Err(
            "usage: <prepare|publish|consume|state> <loopback-url> <topic> <queue> <raw|wrapped> <sensor> <sequence> <correlation-uuid>"
                .into(),
        );
    };
    let url = Url::parse(endpoint)?;
    if url.scheme() != "http"
        || !matches!(url.host(), Some(Host::Ipv4(ip)) if ip.is_loopback())
        || url.port().is_none()
        || url.path() != "/"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !topic_name.starts_with("sns839-")
        || !queue_name.starts_with("sns839-")
        || topic_name.ends_with(".fifo")
        || queue_name.ends_with(".fifo")
    {
        return Err(
            "an isolated numeric loopback endpoint and sns839- Standard topic/queue are required"
                .into(),
        );
    }
    let raw = match delivery_mode.as_str() {
        "raw" => true,
        "wrapped" => false,
        _ => return Err("delivery mode must be raw or wrapped".into()),
    };
    let reading = PutReading {
        sensor: sensor.clone(),
        sequence: sequence.parse()?,
        note: "München 🌐".into(),
    };
    let correlation = Uuid::parse_str(correlation)?;
    let correlation_text = correlation.to_string();
    let queue_name = QueueName::new(queue_name)?;
    let sqs = aws_sdk_sqs::Client::from_conf(
        aws_sdk_sqs::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_sqs::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_sqs::config::Credentials::new(
                "ignore",
                "ignore",
                None,
                None,
                "sns839-local",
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
                "sns839-local",
            ))
            .endpoint_url(endpoint)
            .build(),
    );
    let queues = raddle_sqs::Topology::new(sqs.clone(), Timing::default());
    let topics = raddle_sns::Topology::new(sns.clone(), Timing::default());
    if role == "prepare" {
        let topic = topics.declare(TopicDefinition::new(topic_name)?).await?;
        let queue = queues.declare(QueueDefinition::new(queue_name)).await?;
        let subscription = topics
            .subscribe_sqs(
                &topic,
                &queues,
                &queue,
                SubscriptionOptions {
                    raw_message_delivery: raw,
                    grant_queue_send: true,
                    ..SubscriptionOptions::default()
                },
            )
            .await?;
        let Subscription::Confirmed(arn) = subscription else {
            return Err("SNS subscription was not confirmed".into());
        };
        let actual = sns
            .get_subscription_attributes()
            .subscription_arn(&arn)
            .send()
            .await?;
        let attributes = actual
            .attributes()
            .ok_or("subscription attributes missing")?;
        if attributes.get("RawMessageDelivery").map(String::as_str)
            != Some(if raw { "true" } else { "false" })
            || attributes.get("TopicArn").map(String::as_str) != Some(topic.arn())
        {
            return Err("SNS subscription read-back mismatch".into());
        }
        println!(
            "{}",
            json!({
                "role": role,
                "subscription": arn,
                "topic": topic.arn(),
                "queueUrl": queue.url(),
                "raw": raw,
                "attributes": attributes,
            })
        );
        return Ok(());
    }

    if role == "state" {
        let queue = queues.resolve(&queue_name, None).await?;
        println!(
            "{}",
            json!({"role": "state", "counts": queue_counts(&queues, &queue).await?})
        );
        return Ok(());
    }
    let topic = topics.resolve(topic_name).await?;
    let binding = binding()?;
    let codec = WolverineSqsCodec::new(Arc::clone(&binding));
    if role == "publish" {
        let peer = WolverineSnsPeer::new(WolverineSnsCodec::new(binding));
        let metadata = WolverineMetadata {
            correlation_id: Some(correlation_text.clone()),
            ..WolverineMetadata::default()
        };
        let route = peer.standard_route(topic.clone(), metadata.clone())?;
        let publisher = Publisher::new(
            sns,
            BTreeMap::from([("probe".into(), route)]),
            Timing::default(),
        )?;
        let envelope = Envelope::encode(&reading)?.correlated(correlation, Uuid::new_v4())?;
        let body = WolverineSnsEnvelopeMapper::new(peer.codec().clone())
            .with_default_metadata(metadata)
            .encode(&envelope)?
            .body;
        let result = peer
            .publish_standard(&publisher, "probe", &envelope, None)
            .await?;
        println!(
            "{}",
            json!({
                "role": role,
                "topic": topic.arn(),
                "snsId": result.message_id,
                "businessId": envelope.id(),
                "correlation": correlation,
                "publishedBody": body,
                "payload": reading,
            })
        );
        return Ok(());
    }

    if role != "consume" {
        return Err("role must be prepare, publish, consume, or state".into());
    }
    let queue = queues.resolve(&queue_name, None).await?;
    let mut receiver = Receiver::new(
        sqs,
        queue.clone(),
        ReceiveSettings {
            wait_seconds: 1,
            visibility_seconds: 30,
            batch_size: 1,
            max_in_flight: 1,
            delete_batch_size: 1,
            ..ReceiveSettings::default()
        },
    )?
    .mapper(Arc::new(WolverineSqsEnvelopeMapper::new(codec.clone())));
    let peer = WolverineSqsPeer::new(codec);
    let received = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let mut deliveries = peer
                .receive_decoded(&mut receiver, (!raw).then_some(topic.arn()), None)
                .await?;
            if let Some(delivery) = deliveries.pop() {
                return Ok::<_, raddle_sqs::wolverine::PeerError>(delivery);
            }
        }
    })
    .await??;
    let (mut delivery, notification, decoded) = received;
    let WolverineDecoded::Message(message) = decoded else {
        return Err("the delivery was not a typed application message".into());
    };
    if message.envelope.decode::<PutReading>()? != reading
        || raw != notification.is_none()
        || message.metadata.correlation_id.as_deref() != Some(correlation_text.as_str())
        || message.metadata.id != Some(message.envelope.id())
    {
        return Err(
            "SNS original, shape, correlation, or typed payload mismatch; not settled".into(),
        );
    }
    let sqs_id = delivery
        .message_id()
        .ok_or("SQS delivery ID absent")?
        .to_owned();
    let wire_body = delivery.message()?.body.clone();
    let sns_id = notification.map(|entry| entry.message_id);
    let business_id = message.envelope.id();
    println!(
        "{}",
        json!({
            "role": "delivery",
            "businessId": business_id,
            "correlation": correlation,
            "sqsId": sqs_id,
            "snsIdFromWrapper": sns_id,
            "sqsBody": wire_body,
        })
    );

    let effects = Arc::new(Mutex::new(BTreeMap::new()));
    let (inline, _inline_runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })?;
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("readings", inline)?;
    let handler_effects = Arc::clone(&effects);
    builder.handle("readings", move |reading: PutReading, context| {
        let effects = Arc::clone(&handler_effects);
        async move {
            let mut effects = effects.lock().map_err(|_| QueueError::Handler)?;
            match effects.entry(context.envelope().id()) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(reading);
                    Ok(())
                }
                std::collections::btree_map::Entry::Occupied(_) => Err(QueueError::Handler),
            }
        }
    })?;
    let bus = builder.build();
    let ingress = bus.bind_inline_ingress(
        "readings",
        TrustedOrigin::authenticated("sns839", "bound-sqs-fixture", None)?,
    )?;
    let cancel = Cancellation::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        ingress.dispatch(message.envelope, &cancel),
    )
    .await??;
    let effect = {
        let mut effects = effects
            .lock()
            .map_err(|_| "handler effect store poisoned")?;
        if effects.len() != 1 || effects.get(&business_id) != Some(&reading) {
            return Err(
                "registered handler did not record the expected effect; not settled".into(),
            );
        }
        effects
            .remove(&business_id)
            .ok_or("handler effect absent")?
    };
    println!(
        "{}",
        json!({
            "role": "typed-effect",
            "businessId": business_id,
            "correlation": correlation,
            "sqsId": sqs_id,
            "payload": effect,
        })
    );
    peer.complete(&receiver, &mut delivery).await?;
    if !delivery.completed() {
        return Err("SQS did not confirm deletion of this delivery".into());
    }
    let counts = queue_counts(&queues, &queue).await?;
    println!(
        "{}",
        json!({
            "role": "settlement",
            "sqsId": sqs_id,
            "deleted": true,
            "queueCountsAfterDelete": counts,
        })
    );
    Ok(())
}
