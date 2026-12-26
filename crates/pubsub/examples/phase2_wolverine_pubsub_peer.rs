//! Phase 2 Wolverine V6.62.0 loopback Google Pub/Sub v1 gRPC peer CLI.
//!
//! Invoked by `runners/run-tier1-brokers.sh` (`--port 0 --project interop-local`):
//! binds an unauthenticated loopback `google.pubsub.v1.{Publisher,Subscriber}`
//! gRPC server on `127.0.0.1:<port>`, immediately prints
//! `{"listening":"http://127.0.0.1:<port>","project":"<project>"}`, and validates
//! every published Shape 1 single-message (`InlinePubsubSender`) and Shape 2
//! `batched="1"` (`PubsubSenderProtocol`) delivery live with [`WolverinePubSubCodec`].

use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use chrono::Utc;
use futures_util::{Stream, stream};
use raddle::wire::{Envelope, WireMessage};
use raddle_pubsub::wolverine::{BATCHED_ATTRIBUTE, WolverinePubSubCodec};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

#[path = "phase2_wolverine_pubsub_peer/custody.rs"]
mod custody;

#[allow(dead_code, missing_docs, clippy::all)]
mod protocol {
    tonic::include_proto!("google.pubsub.v1");
}

use protocol::publisher_client::PublisherClient;
use protocol::publisher_server::{Publisher, PublisherServer};
use protocol::subscriber_server::{Subscriber, SubscriberServer};
use protocol::{
    AcknowledgeRequest, GetSubscriptionRequest, GetTopicRequest, ModifyAckDeadlineRequest,
    PublishRequest, PublishResponse, PubsubMessage, PullRequest, PullResponse, ReceivedMessage,
    StreamingPullRequest, StreamingPullResponse, Subscription, Topic,
};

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
    mode: String,
    port: u16,
    project: String,
    broker_uri: String,
    outbound: String,
    tenant: String,
    shape: String,
    sensor: String,
    sequence: u32,
    note: String,
}

fn parse_args() -> Result<Args, Box<dyn std::error::Error>> {
    let mut args = Args {
        mode: "serve".to_owned(),
        port: 0,
        project: "interop-local".to_owned(),
        broker_uri: String::new(),
        outbound: "interop-ps-in".to_owned(),
        tenant: "tenant-a".to_owned(),
        shape: "single".to_owned(),
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: "München 🌐".to_owned(),
    };
    let mut iter = std::env::args().skip(1);
    while let Some(flag) = iter.next() {
        match flag.as_str() {
            "--mode" => args.mode = iter.next().ok_or("--mode requires a value")?,
            "--profile" => {
                let value = iter.next().ok_or("--profile requires a value")?;
                if !matches!(value.as_str(), "pubsub" | "gcp-pubsub") {
                    return Err(format!("unsupported profile for Pub/Sub peer: {value}").into());
                }
            }
            "--port" => {
                let raw = iter.next().ok_or("--port requires a value")?;
                args.port = raw.parse()?;
            }
            "--project" => {
                args.project = iter.next().ok_or("--project requires a value")?;
            }
            "--broker-uri" => {
                args.broker_uri = iter.next().ok_or("--broker-uri requires a value")?;
            }
            "--outbound" => {
                args.outbound = iter.next().ok_or("--outbound requires a value")?;
            }
            "--tenant" => {
                args.tenant = iter.next().ok_or("--tenant requires a value")?;
            }
            "--shape" => {
                args.shape = iter.next().ok_or("--shape requires a value")?;
            }
            "--sensor" => {
                args.sensor = iter.next().ok_or("--sensor requires a value")?;
            }
            "--sequence" => {
                let raw = iter.next().ok_or("--sequence requires a value")?;
                args.sequence = raw.parse()?;
            }
            "--note" => {
                args.note = iter.next().ok_or("--note requires a value")?;
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }
    Ok(args)
}

fn build_codec(project: &str) -> Result<WolverinePubSubCodec, Box<dyn std::error::Error>> {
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
    allowlist.allow_prefix(ReplyUriPrefix::PubSubTopic {
        project: project.to_owned(),
        topic_prefix: "replies-".to_owned(),
    })?;

    let binding = Arc::new(
        WolverineEndpointBinding::new(
            Arc::new(aliases),
            codecs,
            WolverineLimits::default(),
            Arc::new(allowlist),
        )?
        .with_foreign_dispatch(true),
    );
    Ok(WolverinePubSubCodec::new(binding).with_allow_batched_decode(true))
}

#[derive(Clone)]
struct Queued {
    message: PubsubMessage,
    attempt: i32,
}

#[derive(Default)]
struct BrokerState {
    topics: HashMap<String, Topic>,
    subscriptions: HashMap<String, Subscription>,
    pending: HashMap<String, VecDeque<Queued>>,
    in_flight: HashMap<String, (String, Queued)>,
    next_message_id: u64,
    next_ack_id: u64,
}

#[derive(Clone)]
struct LoopbackBroker {
    state: Arc<Mutex<BrokerState>>,
    notify: Arc<Notify>,
    codec: WolverinePubSubCodec,
    project: String,
    custody: Option<Arc<custody::Observer>>,
}

impl LoopbackBroker {
    fn new(project: String, codec: WolverinePubSubCodec) -> Self {
        Self {
            state: Arc::new(Mutex::new(BrokerState::default())),
            notify: Arc::new(Notify::new()),
            codec,
            project,
            custody: None,
        }
    }

    fn take_messages(
        &self,
        subscription: &str,
        limit: usize,
    ) -> Result<Vec<ReceivedMessage>, Status> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Status::internal("broker state lock poisoned"))?;
        let mut out = Vec::new();
        for _ in 0..limit {
            let Some(entry) = state
                .pending
                .entry(subscription.to_owned())
                .or_default()
                .pop_front()
            else {
                break;
            };
            state.next_ack_id += 1;
            let ack_id = format!("ack-{}", state.next_ack_id);
            out.push(ReceivedMessage {
                ack_id: ack_id.clone(),
                message: Some(entry.message.clone()),
                delivery_attempt: entry.attempt,
            });
            state
                .in_flight
                .insert(ack_id, (subscription.to_owned(), entry));
        }
        Ok(out)
    }

    fn log_json(value: serde_json::Value) {
        println!("{value}");
        let _ = std::io::stdout().flush();
    }

    async fn observe_settlement(
        &self,
        subscription: &str,
        ack_ids: &[String],
        acknowledge: bool,
    ) -> Result<(), Status> {
        if let Some(observer) = &self.custody {
            let [ack] = ack_ids else {
                return Err(Status::invalid_argument("expected one settlement handle"));
            };
            let entry = self
                .state
                .lock()
                .map_err(|_| Status::internal("broker state lock poisoned"))?
                .in_flight
                .get(ack)
                .filter(|(owner, _)| owner == subscription)
                .map(|(_, queued)| queued.clone())
                .ok_or_else(|| Status::failed_precondition("unknown settlement handle"))?;
            observer
                .verify(subscription, ack, &entry, acknowledge)
                .await?;
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl Publisher for LoopbackBroker {
    async fn create_topic(&self, request: Request<Topic>) -> Result<Response<Topic>, Status> {
        let topic = request.into_inner();
        let mut state = self
            .state
            .lock()
            .map_err(|_| Status::internal("broker state lock poisoned"))?;
        if state.topics.contains_key(&topic.name) {
            return Err(Status::already_exists("topic already exists"));
        }
        state.topics.insert(topic.name.clone(), topic.clone());
        Self::log_json(serde_json::json!({
            "event": "create_topic",
            "topic": topic.name,
        }));
        Ok(Response::new(topic))
    }

    async fn get_topic(
        &self,
        request: Request<GetTopicRequest>,
    ) -> Result<Response<Topic>, Status> {
        let topic_name = request.into_inner().topic;
        let state = self
            .state
            .lock()
            .map_err(|_| Status::internal("broker state lock poisoned"))?;
        state
            .topics
            .get(&topic_name)
            .cloned()
            .map(Response::new)
            .ok_or_else(|| Status::not_found("topic not found"))
    }

    async fn publish(
        &self,
        request: Request<PublishRequest>,
    ) -> Result<Response<PublishResponse>, Status> {
        let req = request.into_inner();
        let now = Utc::now();
        let publish_ts = prost_types::Timestamp {
            seconds: now.timestamp(),
            nanos: now.timestamp_subsec_nanos() as i32,
        };
        let synthetic_sub = format!("projects/{}/subscriptions/loopback-verify", self.project);

        let mut message_ids = Vec::with_capacity(req.messages.len());
        let mut prepared = Vec::with_capacity(req.messages.len());

        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| Status::internal("broker state lock poisoned"))?;
            state
                .topics
                .entry(req.topic.clone())
                .or_insert_with(|| Topic {
                    name: req.topic.clone(),
                });

            for mut msg in req.messages {
                state.next_message_id += 1;
                let assigned_id = format!("msg-{}", state.next_message_id);
                msg.message_id = assigned_id.clone();
                msg.publish_time = Some(publish_ts);
                message_ids.push(assigned_id);
                prepared.push(msg);
            }
        }

        // Validate every published Wolverine message (Shape 1 single OR Shape 2 batched="1").
        for msg in &prepared {
            let shape = if msg.attributes.contains_key(BATCHED_ATTRIBUTE) {
                "batched"
            } else {
                "single"
            };
            let decoded = self
                .codec
                .decode(
                    &synthetic_sub,
                    &msg.message_id,
                    &msg.data,
                    &msg.attributes,
                    Some(now),
                )
                .map_err(|err| {
                    Status::invalid_argument(format!(
                        "Wolverine Pub/Sub {shape} decode failed: {err}"
                    ))
                })?;
            let mut decoded_summary = Vec::with_capacity(decoded.len());
            for item in &decoded {
                if let WolverineDecoded::Message(env) = item {
                    let reading = env.envelope.decode::<PutReading>().ok();
                    decoded_summary.push(serde_json::json!({
                        "id": env.envelope.id().to_string(),
                        "contract": env.envelope.contract(),
                        "sensor": reading.as_ref().map(|r| r.sensor.as_str()),
                        "sequence": reading.as_ref().map(|r| r.sequence),
                        "note": reading.as_ref().and_then(|r| r.note.as_deref()),
                    }));
                }
            }
            Self::log_json(serde_json::json!({
                "event": "publish",
                "topic": req.topic,
                "messageId": msg.message_id,
                "shape": shape,
                "orderingKey": msg.ordering_key,
                "decodedCount": decoded.len(),
                "decoded": decoded_summary,
            }));
        }

        // Fan out to any matching subscriptions.
        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| Status::internal("broker state lock poisoned"))?;
            let target_subs: Vec<String> = state
                .subscriptions
                .values()
                .filter(|sub| sub.topic == req.topic)
                .map(|sub| sub.name.clone())
                .collect();
            for sub_name in target_subs {
                let queue = state.pending.entry(sub_name).or_default();
                for msg in &prepared {
                    queue.push_back(Queued {
                        message: msg.clone(),
                        attempt: 1,
                    });
                }
            }
        }
        self.notify.notify_waiters();
        Ok(Response::new(PublishResponse { message_ids }))
    }
}

type ResponseStream = Pin<Box<dyn Stream<Item = Result<StreamingPullResponse, Status>> + Send>>;

#[tonic::async_trait]
impl Subscriber for LoopbackBroker {
    async fn create_subscription(
        &self,
        request: Request<Subscription>,
    ) -> Result<Response<Subscription>, Status> {
        let sub = request.into_inner();
        let mut state = self
            .state
            .lock()
            .map_err(|_| Status::internal("broker state lock poisoned"))?;
        if state.subscriptions.contains_key(&sub.name) {
            return Err(Status::already_exists("subscription already exists"));
        }
        if !state.topics.contains_key(&sub.topic) {
            return Err(Status::not_found("topic not found"));
        }
        state.subscriptions.insert(sub.name.clone(), sub.clone());
        Self::log_json(serde_json::json!({
            "event": "create_subscription",
            "subscription": sub.name,
            "topic": sub.topic,
        }));
        Ok(Response::new(sub))
    }

    async fn get_subscription(
        &self,
        request: Request<GetSubscriptionRequest>,
    ) -> Result<Response<Subscription>, Status> {
        let name = request.into_inner().subscription;
        let state = self
            .state
            .lock()
            .map_err(|_| Status::internal("broker state lock poisoned"))?;
        state
            .subscriptions
            .get(&name)
            .cloned()
            .map(Response::new)
            .ok_or_else(|| Status::not_found("subscription not found"))
    }

    async fn pull(&self, request: Request<PullRequest>) -> Result<Response<PullResponse>, Status> {
        let req = request.into_inner();
        let limit = usize::try_from(req.max_messages.max(1)).unwrap_or(1);
        let received_messages = self.take_messages(&req.subscription, limit)?;
        Ok(Response::new(PullResponse { received_messages }))
    }

    async fn streaming_pull(
        &self,
        mut request: Request<Streaming<StreamingPullRequest>>,
    ) -> Result<Response<ResponseStream>, Status> {
        let opening = request
            .get_mut()
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("opening StreamingPullRequest required"))?;
        let subscription = opening.subscription;
        let max_batch = usize::try_from(opening.max_outstanding_messages.clamp(1, 64)).unwrap_or(8);
        let broker = self.clone();
        let inbound = request.into_inner();

        let output = stream::unfold(
            (broker, subscription, max_batch, inbound),
            |(broker, sub, limit, mut inbound)| async move {
                loop {
                    let batch = match broker.take_messages(&sub, limit) {
                        Ok(items) => items,
                        Err(status) => return Some((Err(status), (broker, sub, limit, inbound))),
                    };
                    if !batch.is_empty() {
                        return Some((
                            Ok(StreamingPullResponse {
                                received_messages: batch,
                            }),
                            (broker, sub, limit, inbound),
                        ));
                    }
                    tokio::select! {
                        () = broker.notify.notified() => {}
                        next_req = inbound.message() => {
                            match next_req {
                                Ok(Some(_)) => {}
                                Ok(None) | Err(_) => return None,
                            }
                        }
                    }
                }
            },
        );

        Ok(Response::new(Box::pin(output)))
    }

    async fn acknowledge(
        &self,
        request: Request<AcknowledgeRequest>,
    ) -> Result<Response<()>, Status> {
        let req = request.into_inner();
        self.observe_settlement(&req.subscription, &req.ack_ids, true)
            .await?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| Status::internal("broker state lock poisoned"))?;
        for ack_id in req.ack_ids {
            if let Some((subscription, mut queued)) = state.in_flight.remove(&ack_id)
                && self.custody.is_some()
                && queued.attempt == 2
                && queued.message.attributes.contains_key(BATCHED_ATTRIBUTE)
            {
                // Fail the first ACK RPC after observing committed batch custody.
                // The broker retains the same immutable message for redelivery.
                queued.attempt += 1;
                state
                    .pending
                    .entry(subscription)
                    .or_default()
                    .push_back(queued);
                Self::log_json(serde_json::json!({"event":"batch_ack_refused","handle":ack_id}));
                return Err(Status::unavailable("fixture refused first batch ACK"));
            }
        }
        Ok(Response::new(()))
    }

    async fn modify_ack_deadline(
        &self,
        request: Request<ModifyAckDeadlineRequest>,
    ) -> Result<Response<()>, Status> {
        let req = request.into_inner();
        if req.ack_deadline_seconds == 0 {
            self.observe_settlement(&req.subscription, &req.ack_ids, false)
                .await?;
            let mut state = self
                .state
                .lock()
                .map_err(|_| Status::internal("broker state lock poisoned"))?;
            for ack_id in req.ack_ids {
                if let Some((sub, mut entry)) = state.in_flight.remove(&ack_id) {
                    entry.attempt += 1;
                    state.pending.entry(sub).or_default().push_back(entry);
                }
            }
            drop(state);
            self.notify.notify_waiters();
        }
        Ok(Response::new(()))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    let codec = build_codec(&args.project)?;

    if args.mode == "custody" {
        return custody::run(args, codec).await;
    }
    if args.mode == "send" {
        if args.broker_uri.is_empty() {
            return Err("--broker-uri is required for --mode send".into());
        }
        let endpoint = if args.broker_uri.starts_with("http://") {
            args.broker_uri.clone()
        } else {
            format!("http://{}", args.broker_uri)
        };
        let topic_path = format!("projects/{}/topics/{}", args.project, args.outbound);
        let reading = PutReading {
            sensor: args.sensor.clone(),
            sequence: args.sequence,
            note: Some(args.note.clone()),
        };
        let envelope = Envelope::encode(&reading)?;
        let meta = WolverineMetadata {
            source: Some("raddle://pubsub-peer".to_owned()),
            correlation_id: Some("raddle-pubsub-corr-1".to_owned()),
            ..WolverineMetadata::default()
        };
        let encoded = match args.shape.as_str() {
            "single" => codec.encode_single(&envelope, &meta, None, None)?,
            "batched" => {
                codec.encode_batch(&args.project, &args.outbound, &[(&envelope, &meta)])?
            }
            other => return Err(format!("unsupported Pub/Sub shape: {other}").into()),
        };
        let mut client = PublisherClient::connect(endpoint).await?;
        let response = client
            .publish(PublishRequest {
                topic: topic_path.clone(),
                messages: vec![PubsubMessage {
                    data: encoded.data,
                    attributes: encoded.attributes.into_iter().collect(),
                    message_id: String::new(),
                    publish_time: None,
                    ordering_key: encoded.ordering_key,
                }],
            })
            .await?
            .into_inner();
        LoopbackBroker::log_json(serde_json::json!({
            "ok": true,
            "profile": "pubsub",
            "mode": "send",
            "shape": args.shape,
            "tenant": args.tenant,
            "topic": topic_path,
            "id": envelope.id().to_string(),
            "messageIds": response.message_ids,
        }));
        return Ok(());
    }

    if args.mode != "serve" {
        return Err(format!("unsupported mode: {}", args.mode).into());
    }

    let broker = LoopbackBroker::new(args.project.clone(), codec);
    let listener = TcpListener::bind(("127.0.0.1", args.port)).await?;
    let addr = listener.local_addr()?;

    // Emit the exact readiness line expected by runners/run-tier1-brokers.sh.
    LoopbackBroker::log_json(serde_json::json!({
        "listening": format!("http://{addr}"),
        "project": args.project,
    }));

    Server::builder()
        .add_service(PublisherServer::new(broker.clone()))
        .add_service(SubscriberServer::new(broker))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await?;
    Ok(())
}
