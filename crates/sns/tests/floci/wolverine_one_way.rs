use std::collections::BTreeMap;
use std::sync::Arc;

use aws_sdk_sqs::types::QueueAttributeName;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle::{Request, RuntimeBuilder};
use raddle_messaging::{BusBuilder, BusError, InvokeError, ReplyHubInvoker, TrustedOrigin};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use raddle_sns::wolverine::{WolverineSnsCodec, WolverineSnsPeer};
use raddle_sns::{Subscription, SubscriptionOptions, TopicDefinition};
use raddle_sqs::wolverine::{WolverineSqsCodec, WolverineSqsEnvelopeMapper};
use raddle_sqs::{Message, Queue, Timing};

use super::{Event, Fixture, native_delete, native_receive};

impl Request for Event {
    type Reply = Event;
    type Error = std::io::Error;
}

async fn assert_empty(fixture: &Fixture, queue: &Queue) {
    let keys = [
        QueueAttributeName::ApproximateNumberOfMessages,
        QueueAttributeName::ApproximateNumberOfMessagesNotVisible,
        QueueAttributeName::ApproximateNumberOfMessagesDelayed,
    ];
    let counts = fixture
        .queues
        .attributes(queue, keys.to_vec())
        .await
        .unwrap();
    let observed = keys.map(|key| counts[&key].parse::<u32>().unwrap());
    println!(
        "queue={} visible/inflight/delayed={observed:?}",
        queue.url()
    );
    assert_eq!(observed, [0; 3]);
}

async fn verify<T: Transport + 'static>(
    fixture: &Fixture,
    queue: &Queue,
    topic: Option<&str>,
    codec: &WolverineSqsCodec,
    publisher: impl Fn() -> T,
) {
    let invoker = Arc::new(
        ReplyHubInvoker::new(
            publisher(),
            1,
            "replies",
            [("events".into(), "peer".into())],
        )
        .unwrap(),
    );
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("events", publisher()).unwrap();
    builder.remote_invoker(invoker.clone(), true);
    builder.route::<Event>("events").unwrap();
    let bus = builder.build();
    let origin = TrustedOrigin::authenticated("tenant-a", "caller", None).unwrap();
    let event = || Event("one-way λ".into());
    assert_empty(fixture, queue).await;
    assert!(matches!(
        bus.invoke(event(), origin.clone()).await,
        Err(InvokeError::Bus(BusError::Transport(
            TransportError::Rejected
        )))
    ));
    assert_eq!(invoker.pending().unwrap(), 0);
    println!("topic={topic:?} invoke=Transport(Rejected) pending=0");
    assert_empty(fixture, queue).await;
    let correlation = uuid::Uuid::new_v4();
    let parent = uuid::Uuid::new_v4();
    let envelope = Envelope::encode(&event())
        .unwrap()
        .correlated(correlation, parent)
        .unwrap();
    let id = envelope.id();
    bus.dispatch(
        raddle_messaging::MessageContext::new(origin, envelope, chrono::Utc::now()),
        true,
    )
    .await
    .unwrap();
    let native = native_receive(fixture, queue).await;
    let outer = Message {
        body: native.body().unwrap().to_owned(),
        ..Default::default()
    };
    let (wrapper, decoded) = codec
        .decode_sns_delivery(&outer, topic, None, native.message_id(), None)
        .unwrap();
    assert_eq!(wrapper.is_some(), topic.is_some());
    let WolverineDecoded::Message(message) = decoded else {
        panic!("missing application envelope")
    };
    assert_eq!(message.envelope.id(), id);
    let expected = if topic.is_some() {
        "sns-explicit".to_owned()
    } else {
        correlation.to_string()
    };
    assert_eq!(message.metadata.correlation_id, Some(expected));
    assert_eq!(message.metadata.parent_id, Some(parent.to_string()));
    println!(
        "topic={topic:?} original={id} native={:?} correlation={correlation} received={:?} parent={parent} body={}",
        native.message_id(),
        message.metadata.correlation_id,
        outer.body
    );
    assert_eq!(message.envelope.decode::<Event>().unwrap(), event());
    native_delete(fixture, queue, &native).await;
    assert_empty(fixture, queue).await;
}

#[tokio::test]
#[ignore = "requires isolated Floci fixture; see docs/aws-messaging.md"]
async fn managed_rpc_refused_before_direct_sqs_and_sns_fanout() {
    let fixture = Fixture::new();
    let direct = fixture.queue("direct-one-way").await;
    let wrapped = fixture.queue("wrapped-one-way").await;
    let topic = fixture
        .topics
        .declare(TopicDefinition::new(fixture.name("one-way")).unwrap())
        .await
        .unwrap();
    let subscription = fixture
        .topics
        .subscribe_sqs(
            &topic,
            &fixture.queues,
            &wrapped,
            SubscriptionOptions {
                grant_queue_send: true,
                raw_message_delivery: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(matches!(subscription, Subscription::Confirmed(_)));
    let mut registry = Registry::default();
    registry.json::<Event>().unwrap();
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_exact::<Event>("test.aws.V1").unwrap();
    let binding = Arc::new(
        WolverineEndpointBinding::new(
            Arc::new(aliases),
            Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default()).unwrap()),
            WolverineLimits::default(),
            Arc::new(ReplyUriAllowlist::new()),
        )
        .unwrap(),
    );
    let codec = WolverineSqsCodec::new(binding.clone());
    let mapper = Arc::new(WolverineSqsEnvelopeMapper::new(codec.clone()));
    verify(&fixture, &direct, None, &codec, || {
        let route = raddle_sqs::Route::new(direct.clone()).mapper(mapper.clone());
        raddle_sqs::Publisher::new(
            fixture.sqs.clone(),
            BTreeMap::from([("events".into(), route)]),
            Timing::default(),
        )
        .unwrap()
    })
    .await;
    let peer = WolverineSnsPeer::new(WolverineSnsCodec::new(binding));
    verify(&fixture, &wrapped, Some(topic.arn()), &codec, || {
        let route = peer
            .standard_route(
                topic.clone(),
                WolverineMetadata {
                    correlation_id: Some("sns-explicit".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        raddle_sns::Publisher::new(
            fixture.sns.clone(),
            BTreeMap::from([("events".into(), route)]),
            Timing::default(),
        )
        .unwrap()
    })
    .await;
}
