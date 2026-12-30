//! Pub/Sub management wire calls against scoped loopback protocol peers.
#![allow(clippy::unwrap_used)]

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raddle_pubsub::{
    Code, DeadLetters, Endpoint, Provision, PullDefinition, Topology, TopologyError,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, transport::Server};

#[allow(dead_code, missing_docs, clippy::all)]
mod protocol {
    tonic::include_proto!("google.pubsub.v1");
}

use protocol::publisher_server::{Publisher, PublisherServer};
use protocol::subscriber_server::{Subscriber, SubscriberServer};
use protocol::{GetSubscriptionRequest, GetTopicRequest, PushConfig, Subscription, Topic};

#[path = "topology_socket/shards.rs"]
mod shards;

#[derive(Default)]
struct State {
    deliveries: shards::Deliveries,
    topics: HashSet<String>,
    subscriptions: HashMap<String, Subscription>,
    requests: Vec<(&'static str, String)>,
}

#[derive(Clone, Default)]
struct Fixture(Arc<Mutex<State>>);

impl Fixture {
    #[allow(clippy::result_large_err)]
    fn record<T>(
        &self,
        rpc: &'static str,
        field: &str,
        path: &str,
        request: &Request<T>,
    ) -> Result<(), Status> {
        let names: Vec<_> = path.split('/').collect();
        let expected = match names.as_slice() {
            ["projects", "alpha", ..] => "Bearer local-alpha",
            ["projects", "beta", ..] => "Bearer local-beta",
            _ => return Err(Status::permission_denied("fixture project")),
        };
        let routing = format!("{field}={}", path.replace('/', "%2F"));
        if request
            .metadata()
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            != Some(expected)
            || request
                .metadata()
                .get("x-goog-request-params")
                .and_then(|h| h.to_str().ok())
                != Some(routing.as_str())
        {
            return Err(Status::permission_denied(
                "fixture credential or routing metadata",
            ));
        }
        if rpc.starts_with("create") && !names[3].starts_with("orders-") {
            return Err(Status::permission_denied("fixture write scope"));
        }
        self.0.lock().unwrap().requests.push((rpc, path.into()));
        Ok(())
    }
}

#[tonic::async_trait]
impl Publisher for Fixture {
    async fn publish(
        &self,
        request: Request<protocol::PublishRequest>,
    ) -> Result<Response<protocol::PublishResponse>, Status> {
        self.record("publish", "topic", &request.get_ref().topic, &request)?;
        self.route(request.into_inner())
    }

    async fn create_topic(&self, request: Request<Topic>) -> Result<Response<Topic>, Status> {
        self.record("create-topic", "name", &request.get_ref().name, &request)?;
        let topic = request.into_inner();
        if !self.0.lock().unwrap().topics.insert(topic.name.clone()) {
            return Err(Status::already_exists("fixture topic"));
        }
        Ok(Response::new(topic))
    }

    async fn get_topic(
        &self,
        request: Request<GetTopicRequest>,
    ) -> Result<Response<Topic>, Status> {
        self.record("get-topic", "topic", &request.get_ref().topic, &request)?;
        let name = request.into_inner().topic;
        if !self.0.lock().unwrap().topics.contains(&name) {
            return Err(Status::not_found("fixture topic"));
        }
        Ok(Response::new(Topic { name }))
    }
}

#[tonic::async_trait]
impl Subscriber for Fixture {
    async fn pull(
        &self,
        request: Request<protocol::PullRequest>,
    ) -> Result<Response<protocol::PullResponse>, Status> {
        self.record(
            "pull",
            "subscription",
            &request.get_ref().subscription,
            &request,
        )?;
        self.receive(request.into_inner()).await
    }

    async fn acknowledge(
        &self,
        request: Request<protocol::AcknowledgeRequest>,
    ) -> Result<Response<()>, Status> {
        self.record(
            "ack",
            "subscription",
            &request.get_ref().subscription,
            &request,
        )?;
        let body = request.into_inner();
        self.settle(body.subscription, body.ack_ids, true).await
    }

    async fn modify_ack_deadline(
        &self,
        request: Request<protocol::ModifyAckDeadlineRequest>,
    ) -> Result<Response<()>, Status> {
        self.record(
            "retry",
            "subscription",
            &request.get_ref().subscription,
            &request,
        )?;
        let body = request.into_inner();
        assert_eq!(body.ack_deadline_seconds, 0);
        self.settle(body.subscription, body.ack_ids, false).await
    }

    async fn create_subscription(
        &self,
        request: Request<Subscription>,
    ) -> Result<Response<Subscription>, Status> {
        self.record(
            "create-subscription",
            "name",
            &request.get_ref().name,
            &request,
        )?;
        let subscription = request.into_inner();
        let mut state = self.0.lock().unwrap();
        if state.subscriptions.contains_key(&subscription.name) {
            return Err(Status::already_exists("fixture subscription"));
        }
        if !state.topics.contains(&subscription.topic)
            || subscription
                .dead_letter_policy
                .as_ref()
                .is_some_and(|policy| !state.topics.contains(&policy.dead_letter_topic))
        {
            return Err(Status::not_found("fixture topic dependency"));
        }
        state
            .subscriptions
            .insert(subscription.name.clone(), subscription.clone());
        Ok(Response::new(subscription))
    }

    async fn get_subscription(
        &self,
        request: Request<GetSubscriptionRequest>,
    ) -> Result<Response<Subscription>, Status> {
        self.record(
            "get-subscription",
            "subscription",
            &request.get_ref().subscription,
            &request,
        )?;
        self.0
            .lock()
            .unwrap()
            .subscriptions
            .get(&request.into_inner().subscription)
            .cloned()
            .map(Response::new)
            .ok_or_else(|| Status::not_found("fixture subscription"))
    }
}

#[tokio::test]
async fn manages_only_owned_names_and_fails_closed_on_external_mode_or_drift() {
    let fixture = Fixture::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, done) = oneshot::channel();
    let broker = fixture.clone();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(PublisherServer::new(broker.clone()))
            .add_service(SubscriberServer::new(broker))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = done.await;
            })
            .await
    });
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let topology = |project, credential: &'static str| {
        Topology::new(
            channel.clone(),
            project,
            "orders",
            credential.parse().unwrap(),
        )
        .unwrap()
    };
    let alpha = topology("alpha", "Bearer local-alpha");
    let beta = topology("beta", "Bearer local-beta");
    let wrong = topology("beta", "Bearer local-alpha");
    assert_eq!(
        alpha
            .topic("projects/beta/topics/unrelated", Provision::Owned)
            .await,
        Err(TopologyError::Invalid)
    );
    assert_eq!(
        wrong.topic("events", Provision::Owned).await,
        Err(TopologyError::Broker(Code::PermissionDenied))
    );
    assert_eq!(
        alpha.topic("missing", Provision::External).await,
        Err(TopologyError::Broker(Code::NotFound))
    );
    let source = alpha.topic("events", Provision::Owned).await.unwrap();
    assert_eq!(source, "projects/alpha/topics/orders-events");
    assert_eq!(
        alpha.topic("events", Provision::Owned).await.unwrap(),
        source
    );
    let beta_topic = beta.topic("events", Provision::Owned).await.unwrap();
    assert_eq!(beta_topic, "projects/beta/topics/orders-events");
    let dead = alpha.topic("failures", Provision::Owned).await.unwrap();
    let definition = || PullDefinition {
        name: "workers",
        topic: &source,
        ack_deadline_seconds: 30,
        ordering: true,
        filter: Some("attributes.kind=\"sale\""),
        dead_letters: Some(DeadLetters {
            topic: &dead,
            max_delivery_attempts: 7,
        }),
    };
    let path = alpha
        .pull_subscription(definition(), Provision::Owned)
        .await
        .unwrap();
    assert_eq!(path, "projects/alpha/subscriptions/orders-workers");
    assert_eq!(
        alpha
            .pull_subscription(definition(), Provision::Owned)
            .await
            .unwrap(),
        path
    );
    assert_eq!(
        alpha
            .pull_subscription(
                PullDefinition {
                    ordering: false,
                    ..definition()
                },
                Provision::Owned
            )
            .await,
        Err(TopologyError::Drift)
    );
    assert_eq!(
        alpha
            .pull_subscription(
                PullDefinition {
                    topic: &beta_topic,
                    ..definition()
                },
                Provision::External
            )
            .await,
        Err(TopologyError::Invalid)
    );
    assert_eq!(
        alpha
            .pull_subscription(
                PullDefinition {
                    name: "absent",
                    ..definition()
                },
                Provision::External
            )
            .await,
        Err(TopologyError::Broker(Code::NotFound))
    );
    let existing = "projects/alpha/subscriptions/operator-existing";
    {
        let mut state = fixture.0.lock().unwrap();
        let actual = state.subscriptions[&path].clone();
        state.subscriptions.insert(
            existing.into(),
            Subscription {
                name: existing.into(),
                ..actual
            },
        );
    }
    let external = || PullDefinition {
        name: "operator-existing",
        ..definition()
    };
    assert_eq!(
        alpha
            .pull_subscription(external(), Provision::External)
            .await
            .unwrap(),
        existing
    );
    fixture
        .0
        .lock()
        .unwrap()
        .subscriptions
        .get_mut(existing)
        .unwrap()
        .push_config = Some(PushConfig {
        push_endpoint: "https://peer.invalid/receive".into(),
    });
    assert_eq!(
        alpha
            .pull_subscription(external(), Provision::External)
            .await,
        Err(TopologyError::Drift)
    );

    {
        let state = fixture.0.lock().unwrap();
        assert_eq!(state.topics.len(), 3);
        assert_eq!(state.subscriptions.len(), 2);
        assert_eq!(
            state
                .requests
                .iter()
                .filter(|(rpc, _)| *rpc == "create-subscription")
                .count(),
            3
        );
        let observed = &state.subscriptions[&path];
        assert!(observed.enable_message_ordering);
        assert_eq!(observed.ack_deadline_seconds, 30);
        assert_eq!(
            observed
                .dead_letter_policy
                .as_ref()
                .unwrap()
                .dead_letter_topic,
            dead
        );
        assert_eq!(
            observed
                .dead_letter_policy
                .as_ref()
                .unwrap()
                .max_delivery_attempts,
            7
        );
    }
    drop((alpha, beta, wrong, channel));
    stop.send(()).unwrap();
    timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    println!(
        "scoped topic/subscription management and native options observed; cross-project credentials refused; external resources were read only and incompatible modes refused"
    );
}
