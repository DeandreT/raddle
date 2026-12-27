//! Exercises the typed bus, reply listener, and settlement over Pub/Sub v1 RPCs.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_messaging::{
    BusBuilder, Cancellation, InvokeError, InvokeOptions, MessageBus, MessageContext, TrustedOrigin,
};
use raddle_pubsub::wolverine::{
    WolverinePubSubCodec, WolverinePubSubInvoker, WolverinePubSubMessage,
};
use raddle_pubsub::{
    Endpoint, Provision, Publisher, PubsubTransport, PullDefinition, Topology, TopologyError,
};
use raddle_serialization::wolverine::metadata::WolverineMetadata;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineEndpointBinding, WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request as Rpc, Response, Status, transport::Server};
use uuid::Uuid;

#[allow(dead_code, missing_docs, clippy::all)]
mod protocol {
    tonic::include_proto!("google.pubsub.v1");
}
use protocol::publisher_server::{Publisher as PublisherRpc, PublisherServer};
use protocol::subscriber_server::{Subscriber as SubscriberRpc, SubscriberServer};
use protocol::{
    AcknowledgeRequest, GetSubscriptionRequest, GetTopicRequest, PublishRequest, PublishResponse,
    PubsubMessage, PullRequest, PullResponse, ReceivedMessage, Subscription, Topic,
};

const REQUESTS: &str = "projects/local/topics/requests";
const REPLIES: &str = "projects/local/topics/replies";
const SUBSCRIPTION: &str = "projects/local/subscriptions/answers";
const TENANT: &str = "local-tenant";
const ALIAS: &str = "read-peer";
const TEST_BUDGET: Duration = Duration::from_secs(15);

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Read(u32);

impl Request for Read {
    type Reply = Reply;
    type Error = Infallible;
}

impl WireMessage for Read {
    const NAME: &'static str = "read.request";
    const VERSION: u32 = 1;
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Reply(u32);

impl WireMessage for Reply {
    const NAME: &'static str = "read.reply";
    const VERSION: u32 = 1;
}

#[derive(Clone)]
struct Broker {
    published: mpsc::UnboundedSender<PublishRequest>,
    deliveries: Arc<Mutex<mpsc::UnboundedReceiver<ReceivedMessage>>>,
    acks: mpsc::UnboundedSender<Vec<String>>,
}

#[tonic::async_trait]
impl PublisherRpc for Broker {
    async fn publish(
        &self,
        request: Rpc<PublishRequest>,
    ) -> Result<Response<PublishResponse>, Status> {
        let request = request.into_inner();
        assert_eq!(request.topic, REQUESTS);
        assert_eq!(request.messages.len(), 1);
        self.published.send(request).unwrap();
        Ok(Response::new(PublishResponse {
            message_ids: vec!["provider-id".into()],
        }))
    }

    async fn get_topic(&self, request: Rpc<GetTopicRequest>) -> Result<Response<Topic>, Status> {
        assert_eq!(request.get_ref().topic, REPLIES);
        Ok(Response::new(Topic {
            name: REPLIES.into(),
        }))
    }
}

#[tonic::async_trait]
impl SubscriberRpc for Broker {
    async fn get_subscription(
        &self,
        request: Rpc<GetSubscriptionRequest>,
    ) -> Result<Response<Subscription>, Status> {
        assert_eq!(request.get_ref().subscription, SUBSCRIPTION);
        Ok(Response::new(Subscription {
            name: SUBSCRIPTION.into(),
            topic: REPLIES.into(),
            ack_deadline_seconds: 10,
            ..Default::default()
        }))
    }

    async fn pull(&self, request: Rpc<PullRequest>) -> Result<Response<PullResponse>, Status> {
        assert_eq!(request.get_ref().subscription, SUBSCRIPTION);
        let received_messages = self
            .deliveries
            .lock()
            .await
            .recv()
            .await
            .into_iter()
            .collect();
        Ok(Response::new(PullResponse { received_messages }))
    }

    async fn acknowledge(&self, request: Rpc<AcknowledgeRequest>) -> Result<Response<()>, Status> {
        assert_eq!(request.get_ref().subscription, SUBSCRIPTION);
        self.acks.send(request.into_inner().ack_ids).unwrap();
        Ok(Response::new(()))
    }
}

fn codec() -> WolverinePubSubCodec {
    let mut registry = Registry::default();
    registry.json::<Read>().unwrap();
    registry.json::<Reply>().unwrap();
    let codecs = EndpointCodecs::new(Arc::new(registry), Limits::default()).unwrap();
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<Read>(Read::NAME, 1).unwrap();
    aliases.register_identity::<Reply>(Reply::NAME, 1).unwrap();
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(codecs),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )
    .unwrap();
    WolverinePubSubCodec::new(Arc::new(binding))
}

fn reply_binding(topic: &str) -> PullDefinition<'_> {
    PullDefinition {
        name: "answers",
        topic,
        ack_deadline_seconds: 10,
        ordering: false,
        filter: None,
        dead_letters: None,
    }
}

fn context(read: &Read, correlation: Uuid) -> MessageContext {
    let envelope = Envelope::encode(read)
        .unwrap()
        .correlated(correlation, Uuid::new_v4())
        .unwrap();
    MessageContext::new(
        TrustedOrigin::authenticated(TENANT, "test-app", None).unwrap(),
        envelope,
        Utc::now(),
    )
}

fn invoke(
    bus: &MessageBus,
    read: Read,
    context: MessageContext,
) -> JoinHandle<Result<Reply, InvokeError<Infallible>>> {
    let bus = bus.clone();
    tokio::spawn(async move {
        bus.invoke_context(
            read,
            context,
            InvokeOptions {
                remote_timeout: TEST_BUDGET,
                ..Default::default()
            },
        )
        .await
    })
}

async fn next_request(
    published: &mut mpsc::UnboundedReceiver<PublishRequest>,
    expected: u32,
    correlation: Uuid,
) -> Uuid {
    let request = timeout(TEST_BUDGET, published.recv())
        .await
        .unwrap()
        .unwrap();
    let message = &request.messages[0];
    let id = message.attributes["id"].parse::<Uuid>().unwrap();
    assert_ne!(id, correlation);
    assert_eq!(message.attributes["conversation-id"], id.to_string());
    assert_eq!(
        message.attributes["correlation-id"],
        correlation.to_string()
    );
    assert_eq!(message.attributes["reply-uri"], "pubsub://local/replies");
    assert_eq!(message.attributes["reply-requested"], "read.reply.V1");
    let read: Read = serde_json::from_slice(&message.data).unwrap();
    assert_eq!(read.0, expected);
    id
}

async fn deliver(
    controls: (
        &mpsc::UnboundedSender<ReceivedMessage>,
        &mut mpsc::UnboundedReceiver<Vec<String>>,
    ),
    message: WolverinePubSubMessage,
    ack_id: &str,
) {
    let (deliveries, acks) = controls;
    deliveries
        .send(ReceivedMessage {
            ack_id: ack_id.to_owned(),
            message: Some(PubsubMessage {
                data: message.data,
                attributes: message.attributes,
                ordering_key: message.ordering_key,
                message_id: "provider-id".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        timeout(TEST_BUDGET, acks.recv()).await.unwrap().unwrap(),
        vec![ack_id.to_owned()]
    );
}

#[tokio::test]
async fn ordinary_invocation_matches_only_conversation_and_releases_waiters() {
    let (published_sender, mut published) = mpsc::unbounded_channel();
    let (deliveries, pull_queue) = mpsc::unbounded_channel();
    let (ack_sender, mut acks) = mpsc::unbounded_channel();
    let fixture = Broker {
        published: published_sender,
        deliveries: Arc::new(Mutex::new(pull_queue)),
        acks: ack_sender,
    };
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let (stop_broker, stopped) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(PublisherServer::new(fixture.clone()))
            .add_service(SubscriberServer::new(fixture))
            .serve_with_incoming_shutdown(TcpListenerStream::new(socket), async {
                let _ = stopped.await;
            }),
    );
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let topology =
        Topology::new_unauthenticated_interop(channel.clone(), "local", "scope").unwrap();
    let publisher = Publisher::new_unauthenticated_interop(channel, REQUESTS, TENANT).unwrap();
    let routes = PubsubTransport::new([(ALIAS.to_owned(), publisher)]).unwrap();
    let codec = codec();
    assert!(matches!(
        WolverinePubSubInvoker::bind(
            &topology,
            reply_binding(REQUESTS),
            codec.clone(),
            routes.clone(),
            TENANT,
            2
        )
        .await,
        Err(raddle_pubsub::wolverine::InvocationError::Topology(
            TopologyError::Drift
        ))
    ));
    let (mut invoker, listener) = WolverinePubSubInvoker::bind(
        &topology,
        reply_binding(REPLIES),
        codec.clone(),
        routes.clone(),
        TENANT,
        2,
    )
    .await
    .unwrap();
    invoker.register::<Read>().unwrap();
    let invoker = Arc::new(invoker);
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.remote(ALIAS, routes).unwrap();
    bus.route::<Read>(ALIAS).unwrap();
    bus.remote_invoker(invoker.clone(), true);
    let bus = bus.build();
    let (stop_listener, stop) = watch::channel(false);
    let listener = tokio::spawn(listener.run(stop));

    let correlation = Uuid::new_v4();
    let first = invoke(&bus, Read(1), context(&Read(1), correlation));
    let first_id = next_request(&mut published, 1, correlation).await;
    let second_context = context(&Read(2), correlation);
    let second = invoke(&bus, Read(2), second_context.clone());
    let second_id = next_request(&mut published, 2, correlation).await;
    assert_ne!(first_id, second_id);
    assert_eq!(invoker.pending().unwrap(), 2);

    let reply = |id| WolverineMetadata {
        conversation_id: Some(id),
        correlation_id: Some(correlation.to_string()),
        is_response: true,
        ..Default::default()
    };
    let envelope = Envelope::encode(&Reply(99)).unwrap();
    let unrelated = codec
        .encode_single(&envelope, &reply(correlation), None, None)
        .unwrap();
    deliver((&deliveries, &mut acks), unrelated, "unrelated").await;
    assert_eq!(invoker.pending().unwrap(), 2);

    let mut without_original_id = codec
        .encode_single(&envelope, &reply(first_id), None, None)
        .unwrap();
    without_original_id.attributes.remove("id");
    deliver((&deliveries, &mut acks), without_original_id, "missing-id").await;
    assert_eq!(invoker.pending().unwrap(), 2);

    let wrong_contract = codec
        .encode_single(
            &Envelope::encode(&Read(99)).unwrap(),
            &reply(first_id),
            None,
            None,
        )
        .unwrap();
    deliver((&deliveries, &mut acks), wrong_contract, "wrong-contract").await;
    assert_eq!(invoker.pending().unwrap(), 2);

    let second_reply = Envelope::encode(&Reply(20)).unwrap();
    let batch = codec
        .encode_batch("local", "replies", &[(&second_reply, &reply(second_id))])
        .unwrap();
    deliver((&deliveries, &mut acks), batch, "second-first").await;
    assert_eq!(
        timeout(TEST_BUDGET, second)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Reply(20)
    );
    assert!(!first.is_finished());
    let first_reply = codec
        .encode_single(
            &Envelope::encode(&Reply(10)).unwrap(),
            &reply(first_id),
            None,
            None,
        )
        .unwrap();
    deliver((&deliveries, &mut acks), first_reply, "first-second").await;
    assert_eq!(
        timeout(TEST_BUDGET, first).await.unwrap().unwrap().unwrap(),
        Reply(10)
    );
    assert_eq!(invoker.pending().unwrap(), 0);

    let cancel = Cancellation::new();
    let cancelled = invoke(
        &bus,
        Read(2),
        second_context.clone().with_cancellation(cancel.clone()),
    );
    let cancelled_id = next_request(&mut published, 2, correlation).await;
    cancel.cancel();
    assert!(matches!(
        cancelled.await.unwrap(),
        Err(InvokeError::Cancelled)
    ));
    assert_eq!(invoker.pending().unwrap(), 0);

    let options = InvokeOptions {
        remote_timeout: Duration::from_millis(250),
        ..Default::default()
    };
    assert!(matches!(
        bus.invoke_context(Read(2), second_context.clone(), options)
            .await,
        Err(InvokeError::TimedOut)
    ));
    let timed_out_id = next_request(&mut published, 2, correlation).await;
    assert_eq!(invoker.pending().unwrap(), 0);

    let stopped = invoke(&bus, Read(2), second_context.clone());
    let stopped_id = next_request(&mut published, 2, correlation).await;
    assert_ne!(stopped_id, timed_out_id);
    assert_ne!(stopped_id, cancelled_id);
    let late = codec
        .encode_single(&envelope, &reply(timed_out_id), None, None)
        .unwrap();
    deliver((&deliveries, &mut acks), late, "late-after-timeout").await;
    assert_eq!(invoker.pending().unwrap(), 1);

    stop_listener.send(true).unwrap();
    timeout(TEST_BUDGET, listener)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        stopped.await.unwrap(),
        Err(InvokeError::Bus(raddle_messaging::BusError::RemoteDisabled))
    ));
    assert_eq!(invoker.pending().unwrap(), 0);
    assert!(matches!(
        bus.invoke_context(Read(2), second_context, InvokeOptions::default())
            .await,
        Err(InvokeError::Bus(raddle_messaging::BusError::RemoteDisabled))
    ));
    assert!(published.try_recv().is_err());
    assert_eq!(
        topology
            .topic("replies", Provision::External)
            .await
            .unwrap(),
        REPLIES
    );
    assert_eq!(
        topology
            .pull_subscription(reply_binding(REPLIES), Provision::External)
            .await
            .unwrap(),
        SUBSCRIPTION
    );

    drop(deliveries);
    stop_broker.send(()).unwrap();
    timeout(TEST_BUDGET, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
