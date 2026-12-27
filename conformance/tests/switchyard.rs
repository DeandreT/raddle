//! Actual loopback AMQP compatibility with an immutable Switchyard revision.

mod common;
#[path = "support/dead_letter_recovery.rs"]
mod dead_letter_recovery;
#[path = "support/failed_delivery_policy.rs"]
mod failed_delivery_policy;
#[path = "switchyard/independent_endpoints.rs"]
mod independent_endpoints;
#[path = "support/native_ack.rs"]
mod native_ack;
#[path = "support/persistent_restart.rs"]
mod persistent_restart;
#[path = "support/postgres_dead_letter_recovery.rs"]
mod postgres_dead_letter_recovery;
#[path = "support/scheduled_retry.rs"]
mod scheduled_retry;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_servicebus::rules::{CorrelationRuleFilter, RuleFilter};
use raddle_servicebus::{Connection, SessionRenewal, Source};
use sw_auth::{
    PermissionSet, ResourceScope, SharedAccessKey, SharedAccessPolicy, SharedAccessRule,
};
use sw_domain::{
    CommandKind, CommandOutcome, EntityPath, NamespaceName, QueueConfig, StateMachine,
    SubscriptionConfig, SubscriptionName, TopicConfig,
};
use sw_server::{Broker, BrokerHandle, Clock, LocalProposer, ManualClock, TimerWorker};
use sw_storage::{FjallStore, MemoryStore, StateStore};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use uuid::Uuid;

use common::{Order, TestResult};
const HOST: &str = "raddle.servicebus.windows.net";
// Public fixture-only key. It is not used outside this ephemeral loopback broker.
const CONNECTION: &str = "Endpoint=sb://raddle.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=raddle-public-fixture-key";

struct Node<C = ManualClock> {
    broker: Broker,
    clock: C,
    address: SocketAddr,
    listener: JoinHandle<std::io::Result<()>>,
}

impl Node {
    async fn start<S: StateStore>(store: S) -> TestResult<Self> {
        Self::start_with_broker(store, |handle| handle).await
    }

    async fn start_with_broker<S: StateStore, B: sw_protocol::Broker>(
        store: S,
        decorate: impl FnOnce(BrokerHandle) -> B,
    ) -> TestResult<Self> {
        let clock = ManualClock::at(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)?
                .as_millis()
                .try_into()?,
        );
        Self::start_with_clock(store, clock, QueueConfig::default(), decorate).await
    }
}

impl<C: Clock + Clone> Node<C> {
    async fn start_with_clock<S: StateStore, B: sw_protocol::Broker>(
        store: S,
        clock: C,
        orders: QueueConfig,
        decorate: impl FnOnce(BrokerHandle) -> B,
    ) -> TestResult<Self> {
        let broker = Broker::spawn(LocalProposer::new(StateMachine::new(store), clock.clone()));
        let namespace = NamespaceName::new("raddle")?;
        for (entity, config) in [
            ("orders", orders),
            (
                "sessions",
                QueueConfig {
                    requires_session: true,
                    ..QueueConfig::default()
                },
            ),
        ] {
            broker.handle().submit_blocking(
                namespace.clone(),
                EntityPath::new(entity)?,
                CommandKind::CreateQueue { config },
            )?;
        }
        broker.handle().submit_blocking(
            namespace.clone(),
            EntityPath::new("events")?,
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )?;
        broker.handle().submit_blocking(
            namespace.clone(),
            EntityPath::new("events")?,
            CommandKind::CreateSubscription {
                name: SubscriptionName::new("audit")?,
                config: SubscriptionConfig::default(),
            },
        )?;
        let policy = SharedAccessPolicy::new([SharedAccessRule::new(
            "test",
            ResourceScope::namespace(HOST)?,
            SharedAccessKey::new("raddle-public-fixture-key")?,
            None,
            PermissionSet::MANAGE,
        )?])?;
        let listener = sw_protocol::AmqpListener::new(decorate(broker.handle()), namespace)
            .with_shared_access_authentication(sw_protocol::SharedAccessAuthentication::new(
                policy, HOST,
            )?);
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let address = socket.local_addr()?;
        let listener = tokio::spawn(listener.serve(socket));
        Ok(Self {
            broker,
            clock,
            address,
            listener,
        })
    }

    async fn close(self) {
        self.listener.abort();
        let _ = self.listener.await;
        drop(self.broker);
    }
}

#[derive(Default)]
struct ScheduleConfirmation {
    entered: AtomicBool,
    committed: Notify,
    release: Notify,
}

#[derive(Clone)]
struct DelayedConfirmation {
    broker: BrokerHandle,
    confirmation: Arc<ScheduleConfirmation>,
}

impl sw_protocol::Broker for DelayedConfirmation {
    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        command: CommandKind,
    ) -> Result<CommandOutcome, sw_protocol::BrokerRejection> {
        let gate = matches!(&command, CommandKind::SendBatch { .. })
            && !self.confirmation.entered.swap(true, Ordering::Relaxed);
        let result = sw_protocol::Broker::submit(&self.broker, namespace, entity, command).await;
        if gate {
            self.confirmation.committed.notify_one();
            self.confirmation.release.notified().await;
        }
        result
    }

    async fn deliverable(&self, namespace: &NamespaceName, entity: &EntityPath) {
        sw_protocol::Broker::deliverable(&self.broker, namespace, entity).await;
    }
}

async fn exercise(node: Node) -> TestResult {
    let outcome = async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let result = common::exercise(&connection).await;
        let closed = connection
            .close()
            .await
            .map_err(|error| format!("closing broker connection: {error}"));
        result?;
        closed?;
        Ok(())
    }
    .await;
    node.close().await;
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_session_renewal() -> TestResult {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_ansi(false)
        .try_init();
    let node = Node::start(MemoryStore::default()).await?;
    let options = azservicebus::ServiceBusClientOptions {
        custom_endpoint_address: Some(url::Url::parse(&format!("amqp://{}", node.address))?),
        retry_options: azservicebus::ServiceBusRetryOptions {
            max_retries: 0,
            try_timeout: Duration::from_secs(5),
            ..Default::default()
        },
        ..Default::default()
    };
    let outcome = async {
        let mut client = Box::pin(
            azservicebus::ServiceBusClient::unsecured()
                .new_from_connection_string(CONNECTION, options),
        )
        .await?;
        let mut sender = Box::pin(client.create_sender("sessions", Default::default())).await?;
        let mut message = azservicebus::ServiceBusMessage::new(vec![1, 2, 3]);
        message.set_session_id(Some("raw-session".into()))?;
        Box::pin(sender.send_message(message)).await?;
        let mut receiver = Box::pin(client.accept_session_for_queue(
            "sessions",
            "raw-session",
            Default::default(),
        ))
        .await?;
        Box::pin(receiver.renew_session_lock())
            .await
            .map_err(|error| format!("fixture session renewal: {error:?}"))?;
        let _ = Box::pin(receiver.dispose()).await;
        let _ = Box::pin(sender.dispose()).await;
        let _ = Box::pin(client.dispose()).await;
        Ok(())
    }
    .await;
    node.close().await;
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_backend_round_trip() -> TestResult {
    let node = Node::start(MemoryStore::default()).await?;
    tokio::time::timeout(Duration::from_secs(90), exercise(node)).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_backend_round_trip() -> TestResult {
    let directory = tempfile::tempdir()?;
    let node = Node::start(FjallStore::open(directory.path())?).await?;
    tokio::time::timeout(Duration::from_secs(90), exercise(node)).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_client_connection() -> TestResult {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_ansi(false)
        .try_init();
    let node = Node::start(MemoryStore::default()).await?;
    let options = azservicebus::ServiceBusClientOptions {
        custom_endpoint_address: Some(url::Url::parse(&format!("amqp://{}", node.address))?),
        retry_options: azservicebus::ServiceBusRetryOptions {
            max_retries: 0,
            try_timeout: Duration::from_secs(5),
            ..Default::default()
        },
        ..Default::default()
    };
    let result = Box::pin(
        azservicebus::ServiceBusClient::unsecured().new_from_connection_string(CONNECTION, options),
    )
    .await;
    let outcome = match result {
        Ok(mut client) => {
            let outcome = match Box::pin(client.create_sender("orders", Default::default())).await {
                Ok(mut sender) => {
                    let result = Box::pin(
                        sender.send_message(azservicebus::ServiceBusMessage::new(vec![1, 2, 3])),
                    )
                    .await
                    .map_err(|error| format!("fixture send orders: {error:?}").into());
                    let _ = Box::pin(sender.dispose()).await;
                    result
                }
                Err(error) => Err(format!("fixture sender orders: {error:?}").into()),
            };
            let _ = Box::pin(client.dispose()).await;
            outcome
        }
        Err(error) => Err(format!("fixture client connect: {error:?}").into()),
    };
    node.close().await;
    outcome
}

#[test]
fn fully_qualified_link_addresses_resolve_to_their_entity() -> TestResult {
    let normalized = sw_protocol::normalize_link_address(
        "amqps://raddle.servicebus.windows.net/orders",
        Some(HOST),
    )?;
    let attachment = sw_protocol::parse_attachment(&normalized)?;
    match attachment {
        sw_protocol::Attachment::Queue(entity) => assert_eq!(entity.as_str(), "orders"),
        _ => panic!("absolute queue address did not resolve to a queue"),
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_lock_is_refused_and_work_survives_reconnection() -> TestResult {
    let node = Node::start(MemoryStore::default()).await?;
    let result = async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let publisher = connection
            .publisher([("orders".into(), "orders".into())])
            .await?;
        let envelope = Envelope::encode(&Order { number: 91 })?;
        publisher.publish("orders", &envelope).await?;
        let mut receiver = connection
            .receiver(Source::Queue("orders".into()), None, 0)
            .await?;
        let mut received = receiver.receive(1, Duration::from_secs(2)).await?;
        let held = received.first_mut().ok_or("missing initial delivery")?;
        node.clock.advance(65_000);
        let handle = node.broker.handle();
        assert_eq!(
            TimerWorker::new(&handle)
                .sweep_once()?
                .locks_returned_to_ready,
            1
        );
        assert!(receiver.renew(held).await.is_err());
        let _ = receiver.close().await;
        let _ = publisher.close().await;
        let _ = connection.close().await;

        let replacement = Connection::emulator(CONNECTION, node.address).await?;
        let mut receiver = replacement
            .receiver(Source::Queue("orders".into()), None, 0)
            .await?;
        let mut received = receiver.receive(1, Duration::from_secs(2)).await?;
        let held = received.first_mut().ok_or("missing recovered delivery")?;
        assert_eq!(held.decode()?.id(), envelope.id());
        receiver.complete(held).await?;
        receiver.close().await?;
        replacement.close().await?;
        Ok(())
    }
    .await;
    node.close().await;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_schedules_release_queue_and_topic_deliveries_after_publisher_shutdown() -> TestResult
{
    let directory = tempfile::tempdir()?;
    let node = Node::start(FjallStore::open(directory.path())?).await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let publisher = connection
            .publisher([
                ("session-send".into(), "sessions".into()),
                ("topic-send".into(), "events".into()),
            ])
            .await?;
        let queue_message = Envelope::encode(&Order { number: 92 })?
            .with_header("session-id".into(), "scheduled-session".into())?
            .with_header("tenant".into(), "synthetic-tenant".into())?;
        let topic_message = Envelope::encode(&Order { number: 93 })?;
        let due_millis = node.clock.now().as_millis() + 30_000;
        let due = UNIX_EPOCH + Duration::from_millis(due_millis);
        // The AMQP timestamp is millisecond-granular: a submillisecond request
        // must not become eligible at the previous millisecond.
        let due = due + Duration::from_nanos(1);
        assert!(matches!(
            publisher.schedule_at("unknown", &queue_message, due).await,
            Err(TransportError::Rejected)
        ));
        let cancelled = publisher
            .schedule_at(
                "session-send",
                &Envelope::encode(&Order { number: 94 })?
                    .with_header("session-id".into(), "scheduled-session".into())?,
                due,
            )
            .await?;
        let other = connection
            .publisher([("session-send".into(), "orders".into())])
            .await?;
        assert!(matches!(
            other.cancel_scheduled(&cancelled).await,
            Err(TransportError::Rejected)
        ));
        other.close().await?;
        publisher.cancel_scheduled(&cancelled).await?;
        publisher
            .schedule_at("session-send", &queue_message, due)
            .await?;
        publisher
            .schedule_at("topic-send", &topic_message, due)
            .await?;
        publisher.close().await?;
        connection.close().await?;

        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let mut queue = connection
            .receiver(
                Source::Queue("sessions".into()),
                Some("scheduled-session"),
                0,
            )
            .await?;
        let mut topic = connection
            .receiver(
                Source::Subscription {
                    topic: "events".into(),
                    subscription: "audit".into(),
                },
                None,
                0,
            )
            .await?;
        let handle = node.broker.handle();
        let timers = TimerWorker::new(&handle);
        node.clock.set(due_millis);
        assert_eq!(timers.sweep_once()?.scheduled_activated, 0);
        for receiver in [&mut queue, &mut topic] {
            assert!(
                receiver
                    .receive(1, Duration::from_millis(150))
                    .await?
                    .is_empty()
            );
        }
        node.clock.advance(1);
        assert_eq!(timers.sweep_once()?.scheduled_activated, 2);
        for (receiver, sent) in [(&mut queue, queue_message), (&mut topic, topic_message)] {
            let mut batch = receiver.receive(1, Duration::from_secs(2)).await?;
            let held = batch
                .first_mut()
                .ok_or("scheduled message was not delivered")?;
            assert_eq!(held.decode()?.to_vec()?, sent.to_vec()?);
            receiver.complete(held).await?;
            assert!(
                receiver
                    .receive(1, Duration::from_millis(150))
                    .await?
                    .is_empty()
            );
        }
        queue.close().await?;
        topic.close().await?;
        connection.close().await?;
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn next_session_receivers_hold_distinct_ordered_queue_sessions() -> TestResult {
    let node = Node::start(MemoryStore::default()).await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let publisher = connection
            .publisher([("send".into(), "sessions".into())])
            .await?;
        for number in 0..4 {
            let id = if number % 2 == 0 { "red" } else { "blue" };
            let envelope =
                Envelope::encode(&Order { number })?.with_header("session-id".into(), id.into())?;
            publisher.publish("send", &envelope).await?;
        }
        let source = Source::Queue("sessions".into());
        let mut first = connection.next_session_receiver(source.clone(), 0).await?;
        let mut second = connection.next_session_receiver(source, 0).await?;
        assert_ne!(first.session_id(), second.session_id());
        for receiver in [&mut first, &mut second] {
            let start = match receiver.session_id() {
                Some("red") => 0,
                Some("blue") => 1,
                _ => return Err("unexpected session grant".into()),
            };
            receiver.renew_session().await?;
            for number in [start, start + 2] {
                let mut batch = receiver.receive(1, Duration::from_secs(2)).await?;
                let held = batch.first_mut().ok_or("missing session message")?;
                assert_eq!(held.decode()?.decode::<Order>()?, Order { number });
                receiver.complete(held).await?;
            }
        }
        first.close().await?;
        second.close().await?;
        publisher.close().await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_session_renews_while_an_operation_is_in_flight() -> TestResult {
    let node = Node::start(MemoryStore::default()).await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let publisher = connection
            .publisher([("send".into(), "sessions".into())])
            .await?;
        let wanted = Envelope::encode(&Order { number: 99 })?
            .with_header("session-id".into(), "wanted".into())?;
        let next = Envelope::encode(&Order { number: 100 })?
            .with_header("session-id".into(), "wanted".into())?;
        let other = Envelope::encode(&Order { number: 100 })?
            .with_header("session-id".into(), "other".into())?;
        publisher.publish("send", &other).await?;
        publisher.publish("send", &wanted).await?;
        publisher.publish("send", &next).await?;
        let mut receiver = connection
            .receiver(Source::Queue("sessions".into()), Some("wanted"), 0)
            .await?;
        assert_eq!(receiver.session_id(), Some("wanted"));
        let mut batch = receiver.receive(1, Duration::from_secs(2)).await?;
        let held = batch.first_mut().ok_or("missing pinned delivery")?;
        assert_eq!(held.decode()?.id(), wanted.id());

        // Move the broker clock halfway through the original lease before
        // handling. A renewal now must move the deadline past the test sweep.
        node.clock.advance(30_000);
        receiver
            .with_session_renewal(
                SessionRenewal {
                    interval: Duration::from_millis(50),
                    maximum_duration: Duration::from_secs(3),
                },
                tokio::time::sleep(Duration::from_secs(1)),
            )
            .await?;
        // This pin expires individual deliveries separately from the session.
        // Settle within the original message lease and probe the extended session.
        receiver.complete(held).await?;
        node.clock.advance(35_000);
        let handle = node.broker.handle();
        assert_eq!(TimerWorker::new(&handle).sweep_once()?.sessions_released, 0);
        let mut batch = receiver.receive(1, Duration::from_secs(2)).await?;
        let held = batch
            .first_mut()
            .ok_or("renewed session lost broker custody")?;
        assert_eq!(held.decode()?.id(), next.id());
        receiver.complete(held).await?;
        receiver.close().await?;
        let mut other_session = connection
            .next_session_receiver(Source::Queue("sessions".into()), 0)
            .await?;
        assert_eq!(other_session.session_id(), Some("other"));
        let mut batch = other_session.receive(1, Duration::from_secs(2)).await?;
        let held = batch
            .first_mut()
            .ok_or("missing independently retained session delivery")?;
        assert_eq!(held.decode()?.id(), other.id());
        other_session.complete(held).await?;
        other_session.close().await?;
        publisher.close().await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_schedule_wait_after_commit_does_not_cancel_the_broker_schedule() -> TestResult
{
    let confirmation = Arc::new(ScheduleConfirmation::default());
    let node = Node::start_with_broker(MemoryStore::default(), |broker| DelayedConfirmation {
        broker,
        confirmation: Arc::clone(&confirmation),
    })
    .await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let publisher = connection
            .publisher([("send".into(), "orders".into())])
            .await?;
        let first = Envelope::encode(&Order { number: 95 })?;
        let second = Envelope::encode(&Order { number: 96 })?;
        let due = UNIX_EPOCH + Duration::from_millis(node.clock.now().as_millis() + 30_000);
        let mut pending = Box::pin(publisher.schedule_at("send", &first, due));
        tokio::select! {
            () = confirmation.committed.notified() => {}
            _ = &mut pending => return Err("schedule returned before its confirmation".into()),
        }
        drop(pending);
        confirmation.release.notify_one();

        // A subsequent request on the same management link must obtain its
        // own sequence number. Cancelling it must not remove the first one.
        let second_schedule = publisher.schedule_at("send", &second, due).await?;
        publisher.cancel_scheduled(&second_schedule).await?;
        node.clock.advance(30_000);
        let handle = node.broker.handle();
        assert_eq!(
            TimerWorker::new(&handle).sweep_once()?.scheduled_activated,
            1
        );
        let mut receiver = connection
            .receiver(Source::Queue("orders".into()), None, 0)
            .await?;
        let mut batch = receiver.receive(1, Duration::from_secs(2)).await?;
        let held = batch.first_mut().ok_or("missing committed schedule")?;
        assert_eq!(held.decode()?.id(), first.id());
        receiver.complete(held).await?;
        receiver.close().await?;
        publisher.close().await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    confirmation.release.notify_one();
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscription_rule_changes_filter_an_existing_topics_broker_delivery() -> TestResult {
    let node = Node::start(MemoryStore::default()).await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let publisher = connection
            .publisher([("send".into(), "events".into())])
            .await?;
        let correlation = Uuid::new_v4();
        let causal = Uuid::new_v4();
        let matched = Envelope::encode(&Order { number: 97 })?.correlated(correlation, causal)?;
        let excluded = Envelope::encode(&Order { number: 98 })?.correlated(correlation, causal)?;
        let mut rules = connection.subscription_rules("events", "audit").await?;
        let defaults = rules.list_page(0, 1).await?;
        assert_eq!(defaults.len(), 1);
        assert_eq!(defaults[0].name, "$Default");
        assert!(rules.list_page(1, 1).await?.is_empty());
        let matched_id = matched.id().to_string();
        let filter = CorrelationRuleFilter::builder()
            .message_id(&matched_id)
            .correlation_id(correlation.to_string())
            .subject(Order::NAME)
            .build();
        rules.create("match-order", filter).await?;
        rules.remove("$Default").await?;
        let configured = rules.list_page(0, 1).await?;
        assert_eq!(configured.len(), 1);
        assert_eq!(configured[0].name, "match-order");
        assert!(
            matches!(&configured[0].filters, RuleFilter::Correlation(filter)
            if filter.message_id.as_deref() == Some(matched_id.as_str()))
        );
        publisher.publish("send", &excluded).await?;
        publisher.publish("send", &matched).await?;
        let mut receiver = connection
            .receiver(
                Source::Subscription {
                    topic: "events".into(),
                    subscription: "audit".into(),
                },
                None,
                0,
            )
            .await?;
        let mut messages = receiver.receive(1, Duration::from_secs(2)).await?;
        let held = messages.first_mut().ok_or("missing matched delivery")?;
        assert_eq!(held.decode()?.id(), matched.id());
        receiver.complete(held).await?;
        assert!(
            receiver
                .receive(1, Duration::from_millis(150))
                .await?
                .is_empty()
        );
        rules.remove("match-order").await?;
        assert!(rules.list_page(0, 1).await?.is_empty());
        receiver.close().await?;
        rules.close().await?;
        publisher.close().await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}
