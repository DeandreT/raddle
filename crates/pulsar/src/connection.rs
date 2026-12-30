use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pulsar::consumer::{ConsumerBuilder, ConsumerOptions};
use pulsar::{
    Producer, Pulsar, SubType, TokioExecutor,
    producer::{Message, ProducerOptions},
};
use raddle::SubscriptionName;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use regex::Regex;
use tokio::sync::Mutex;
use tokio::time::timeout;
use url::{Host, Url};

use crate::{
    NativeSchema, NativeSchemaType, Receiver, Replay, ReplayRange, RetryLetters, RetryReceiver,
    Tail, native,
};

pub(crate) const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

/// Invalid configuration or a redacted provider error.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The address, topic, alias or consumer configuration is invalid.
    #[error("invalid Pulsar configuration: {0}")]
    Invalid(&'static str),
    /// The operation failed or its outcome is unknown.
    #[error("Pulsar operation failed or was not confirmed")]
    Broker,
    /// The consumer stream ended.
    #[error("Pulsar consumer closed")]
    Closed,
}

/// A fully qualified `persistent://tenant/namespace/topic` name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Topic(String);

impl Topic {
    /// Accepts three nonempty ASCII name segments using letters, digits, `.`, `_` or `-`.
    pub fn try_new(name: &str) -> Result<Self, Error> {
        let invalid = || Error::Invalid("expected persistent://tenant/namespace/topic");
        let mut parts = name
            .strip_prefix("persistent://")
            .ok_or_else(invalid)?
            .split('/');
        for _ in 0..3 {
            let part = parts.next().ok_or_else(invalid)?;
            if !valid_name_part(part) {
                return Err(invalid());
            }
        }
        if name.len() > 512 || parts.next().is_some() {
            return Err(invalid());
        }
        Ok(Self(name.to_owned()))
    }

    /// The exact validated broker topic.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn valid_name_part(part: &str) -> bool {
    !matches!(part, "" | "." | "..")
        && part
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Creation position for a previously nonexistent durable subscription.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum InitialPosition {
    /// Begin at the tail. This is the default.
    #[default]
    Latest,
    /// Begin at the oldest retained message.
    Earliest,
}

/// Subscription types that support targeted native redelivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetrySubscription {
    /// Distribute independent messages across consumers.
    Shared,
    /// Assign messages with the same key to one active consumer.
    KeyShared,
}

/// Opt-in native redelivery budget and independently configured dead-letter topic.
pub struct DeadLetterPolicy {
    topic: Topic,
    max_redeliveries: usize,
}

impl DeadLetterPolicy {
    /// The first delivery and redeliveries below the limit reach the caller.
    /// At the limit the Pulsar client moves the record to the configured topic.
    pub fn new(topic: Topic, max_redeliveries: usize) -> Result<Self, Error> {
        if !(1..=100).contains(&max_redeliveries) {
            return Err(Error::Invalid("redelivery limit must be 1 to 100"));
        }
        Ok(Self {
            topic,
            max_redeliveries,
        })
    }
}

/// Shared Pulsar client. Topic and subscription names are application configuration.
#[derive(Clone)]
pub struct Connection(Pulsar<TokioExecutor>);

impl Connection {
    /// Connects with verified TLS, or plaintext on a numeric loopback seed address.
    pub async fn connect(uri: &str) -> Result<Self, Error> {
        let endpoint = Url::parse(uri).map_err(|_| Error::Invalid("invalid broker URL"))?;
        if !allowed_endpoint(&endpoint) {
            return Err(Error::Invalid(
                "expected a Pulsar TLS or loopback broker URL",
            ));
        }
        let client = Pulsar::builder(uri, TokioExecutor)
            .with_tls_hostname_verification_enabled(true)
            .build();
        timeout(OPERATION_TIMEOUT, client)
            .await
            .map_err(|_| Error::Broker)?
            .map(Self)
            .map_err(|_| Error::Broker)
    }

    /// Opens a confirmed publisher bound to one destination alias and topic.
    pub async fn publisher(&self, alias: &str, topic: &Topic) -> Result<Publisher, Error> {
        self.open_publisher(alias, topic, None).await
    }

    /// Opens a native JSON or Avro publisher with a configured name prefix.
    /// Pulsar registers or verifies schema compatibility on connect.
    /// Each new publisher has its own physical name because the SDK starts a
    /// new sequence; reopening must not make new sends look like old repeats.
    pub async fn publisher_with_schema(
        &self,
        alias: &str,
        topic: &Topic,
        name_prefix: &str,
        schema: NativeSchema,
    ) -> Result<Publisher, Error> {
        if !valid_name_part(name_prefix)
            || name_prefix.len() > 95
            || !(1..=native::MAX_SCHEMA_BYTES).contains(&schema.schema_data.len())
            || !matches!(
                NativeSchemaType::try_from(schema.r#type),
                Ok(NativeSchemaType::Json | NativeSchemaType::Avro)
            )
        {
            return Err(Error::Invalid("invalid native producer name or schema"));
        }
        let name = format!("{name_prefix}.{}", uuid::Uuid::new_v4().simple());
        self.open_publisher(alias, topic, Some((name, schema)))
            .await
    }

    async fn open_publisher(
        &self,
        alias: &str,
        topic: &Topic,
        native: Option<(String, NativeSchema)>,
    ) -> Result<Publisher, Error> {
        let alias =
            SubscriptionName::try_new(alias).map_err(|_| Error::Invalid("invalid route alias"))?;
        let native_schema = native.is_some();
        let mut producer = self.0.producer().with_topic(topic.as_str());
        if let Some((name, schema)) = native {
            producer = producer.with_name(name).with_options(ProducerOptions {
                schema: Some(schema),
                ..Default::default()
            });
        }
        let producer = timeout(OPERATION_TIMEOUT, producer.build())
            .await
            .map_err(|_| Error::Broker)?
            .map_err(|_| Error::Broker)?;
        Ok(Publisher {
            alias,
            producer: Mutex::new(producer),
            native_schema,
        })
    }

    /// Opens a one-shot replay from earliest retained through the broker's
    /// last message ID, inclusive, for each physical stream of the topic.
    ///
    /// All partition snapshot IDs are captured before replay yields any
    /// messages; they are independent broker observations. Each reader has its own
    /// non-durable cursor and does not reset a named durable subscription.
    pub async fn replay(&self, topic: &Topic) -> Result<Replay, Error> {
        self.replay_range(topic, ReplayRange::default()).await
    }

    /// Applies the requested bounds within the same broker snapshot as
    /// [`Self::replay`]. Explicit bounds require a non-partitioned topic.
    /// A window with no matches returns no messages.
    pub async fn replay_range(&self, topic: &Topic, range: ReplayRange) -> Result<Replay, Error> {
        Replay::open(&self.0, topic, range).await
    }

    /// Attaches an independent non-durable reader at the current end of one
    /// persistent topic. A new attachment skips earlier messages, including
    /// those published since an earlier reader was dropped.
    ///
    /// Returns after the broker has accepted the reader. There is no saved
    /// cursor or replay boundary. The reader uses a generated name without
    /// touching any durable subscription. The topic must resolve to one
    /// physical stream.
    pub async fn tail_from_latest(&self, topic: &Topic) -> Result<Tail, Error> {
        let reader = self.0.reader().with_topic(topic.as_str()).into_reader();
        timeout(OPERATION_TIMEOUT, reader)
            .await
            .map_err(|_| Error::Broker)?
            .map(Tail)
            .map_err(|_| Error::Broker)
    }

    /// Opens a named, exclusive and durable subscription. Reopening leaves its
    /// existing cursor intact, regardless of the supplied creation position.
    pub async fn receiver(
        &self,
        topic: &Topic,
        subscription: &str,
        position: InitialPosition,
    ) -> Result<Receiver, Error> {
        self.receiver_topics(std::slice::from_ref(topic), subscription, position)
            .await
    }

    /// Opens a named, durable Shared subscription on one persistent topic.
    ///
    /// Use this mode to receive broker-delayed messages when delayed delivery
    /// is enabled on the broker. It still acknowledges deliveries individually.
    pub async fn receiver_shared(
        &self,
        topic: &Topic,
        subscription: &str,
        position: InitialPosition,
    ) -> Result<Receiver, Error> {
        let consumer = self
            .consumer(subscription, position)?
            .with_topic(topic.as_str());
        open_receiver(consumer, SubType::Shared).await
    }

    /// Opens a named Key_Shared subscription on one persistent topic. Pulsar
    /// assigns a key to one active consumer; the caller processes one held
    /// delivery at a time per receiver. Reopening preserves the broker cursor.
    pub async fn receiver_key_shared(
        &self,
        topic: &Topic,
        subscription: &str,
        position: InitialPosition,
    ) -> Result<Receiver, Error> {
        let consumer = self
            .consumer(subscription, position)?
            .with_topic(topic.as_str());
        open_receiver(consumer, SubType::KeyShared).await
    }

    /// Opens a named durable Failover subscription on one persistent topic.
    ///
    /// The broker elects an active consumer for each physical partition.
    /// Another consumer can take over an unsettled delivery when the active
    /// consumer leaves. This receiver uses individual acknowledgments.
    pub async fn receiver_failover(
        &self,
        topic: &Topic,
        subscription: &str,
        position: InitialPosition,
    ) -> Result<Receiver, Error> {
        let consumer = self
            .consumer(subscription, position)?
            .with_topic(topic.as_str());
        open_receiver(consumer, SubType::Failover).await
    }

    /// Opens a Shared or Key_Shared subscription that moves records to a
    /// distinct configured DLQ in the source namespace on budget exhaustion.
    ///
    /// The Pulsar SDK uses the redelivery count from the broker and awaits the
    /// copy's send receipt before sending the source ACK. Caller failures use
    /// `HeldMessage::retry` to redeliver; ordinary receivers are unchanged.
    pub async fn receiver_with_dead_letters(
        &self,
        topic: &Topic,
        subscription: &str,
        position: InitialPosition,
        mode: RetrySubscription,
        policy: &DeadLetterPolicy,
    ) -> Result<Receiver, Error> {
        if topic == &policy.topic
            || topic
                .as_str()
                .rsplit_once('/')
                .map(|(namespace, _)| namespace)
                != policy
                    .topic
                    .as_str()
                    .rsplit_once('/')
                    .map(|(namespace, _)| namespace)
        {
            return Err(Error::Invalid(
                "DLQ must be distinct and in the source namespace",
            ));
        }
        let consumer = self
            .consumer(subscription, position)?
            .with_topic(topic.as_str())
            .with_dead_letter_policy(pulsar::consumer::DeadLetterPolicy {
                max_redeliver_count: policy.max_redeliveries,
                dead_letter_topic: policy.topic.as_str().to_owned(),
            });
        open_receiver(consumer, mode.into()).await
    }

    /// Opens one durable Shared or Key_Shared subscription over the configured
    /// source and retry-letter topic. The retry topic must accept writes only
    /// from the application's trusted retry producers. Keep the same plan on
    /// every member of the subscription.
    pub async fn retry_letter_receiver(
        &self,
        plan: RetryLetters,
        subscription: &str,
        position: InitialPosition,
        mode: RetrySubscription,
    ) -> Result<RetryReceiver, Error> {
        let consumer = self
            .consumer(subscription, position)?
            .with_topics([plan.source.as_str(), plan.retry.as_str()]);
        let retry = self.publisher("retry", &plan.retry).await?;
        let dead = match self.publisher("dead", &plan.dead).await {
            Ok(publisher) => publisher,
            Err(error) => {
                let _ = retry.close().await;
                return Err(error);
            }
        };
        match open_receiver(consumer, mode.into()).await {
            Ok(inner) => Ok(RetryReceiver::new(inner, retry, dead, plan)),
            Err(error) => {
                let _ = retry.close().await;
                let _ = dead.close().await;
                Err(error)
            }
        }
    }

    /// Opens one named, exclusive listener over an explicit list of persistent
    /// topics. Supply the full membership list; duplicate paths are folded.
    ///
    /// The list must contain 1–32 entries. Each topic has its own durable
    /// cursor under the same subscription name. `position` applies only where
    /// that subscription does not already exist. No pattern lookup is used.
    pub async fn receiver_topics(
        &self,
        topics: &[Topic],
        subscription: &str,
        position: InitialPosition,
    ) -> Result<Receiver, Error> {
        if !(1..=32).contains(&topics.len()) {
            return Err(Error::Invalid("expected 1 to 32 explicit topic paths"));
        }
        let paths: BTreeSet<_> = topics.iter().map(Topic::as_str).collect();
        let consumer = self.consumer(subscription, position)?.with_topics(paths);
        open_receiver(consumer, SubType::Exclusive).await
    }

    /// Subscribes to persistent topics in one explicit `tenant/namespace`.
    ///
    /// `name_pattern` is a Rust regex matching the entire topic name within
    /// that namespace, for example `orders-.*`. The client refreshes matching
    /// topics while the receiver is polled. Each newly discovered topic gets a
    /// durable exclusive subscription; an existing cursor is never reset.
    pub async fn receiver_pattern(
        &self,
        namespace: &str,
        name_pattern: &str,
        subscription: &str,
        position: InitialPosition,
    ) -> Result<Receiver, Error> {
        let (tenant, name) = namespace
            .split_once('/')
            .ok_or(Error::Invalid("expected tenant/namespace"))?;
        if namespace.len() > 512 || !valid_name_part(tenant) || !valid_name_part(name) {
            return Err(Error::Invalid("expected tenant/namespace"));
        }
        // The SDK lists both domains and matches the regex against native paths.
        // Validate the standalone expression before placing it inside our scope.
        let invalid = |_| Error::Invalid("invalid topic name pattern");
        Regex::new(name_pattern).map_err(invalid)?;
        let pattern = Regex::new(&format!(
            r"\Apersistent://{}/(?:{name_pattern})\z",
            regex::escape(namespace)
        ))
        .map_err(invalid)?;
        let consumer = self
            .consumer(subscription, position)?
            .with_lookup_namespace(namespace)
            .with_topic_regex(pattern);
        open_receiver(consumer, SubType::Exclusive).await
    }

    fn consumer(
        &self,
        subscription: &str,
        position: InitialPosition,
    ) -> Result<ConsumerBuilder<TokioExecutor>, Error> {
        let subscription = SubscriptionName::try_new(subscription)
            .map_err(|_| Error::Invalid("invalid subscription name"))?;
        let position = match position {
            InitialPosition::Latest => pulsar::consumer::InitialPosition::Latest,
            InitialPosition::Earliest => pulsar::consumer::InitialPosition::Earliest,
        };
        let options = ConsumerOptions::default()
            .durable(true)
            .with_initial_position(position)
            .with_receiver_queue_size(16);
        Ok(self
            .0
            .consumer()
            .with_subscription(subscription.as_str())
            .with_batch_size(16)
            .with_options(options))
    }
}

impl From<RetrySubscription> for SubType {
    fn from(mode: RetrySubscription) -> Self {
        match mode {
            RetrySubscription::Shared => Self::Shared,
            RetrySubscription::KeyShared => Self::KeyShared,
        }
    }
}

async fn open_receiver(
    builder: ConsumerBuilder<TokioExecutor>,
    subscription_type: SubType,
) -> Result<Receiver, Error> {
    let consumer = builder.with_subscription_type(subscription_type);
    let native_retry = matches!(subscription_type, SubType::Shared | SubType::KeyShared);
    timeout(OPERATION_TIMEOUT, consumer.build::<Vec<u8>>())
        .await
        .map_err(|_| Error::Broker)?
        .map(|consumer| Receiver::new(consumer, native_retry))
        .map_err(|_| Error::Broker)
}

fn allowed_endpoint(endpoint: &Url) -> bool {
    endpoint.host().is_some()
        && endpoint.username().is_empty()
        && endpoint.password().is_none()
        && matches!(endpoint.path(), "" | "/")
        && endpoint.query().is_none()
        && endpoint.fragment().is_none()
        && match (endpoint.scheme(), endpoint.host()) {
            ("pulsar+ssl", _) => true,
            ("pulsar", Some(Host::Ipv4(ip))) => ip.is_loopback(),
            ("pulsar", Some(Host::Ipv6(ip))) => ip.is_loopback(),
            ("pulsar", Some(Host::Domain(host))) => {
                // `url` treats numeric hosts on non-special schemes as opaque.
                host.parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
            }
            _ => false,
        }
}

/// An ordinary Raddle transport waiting for a Pulsar send receipt.
pub struct Publisher {
    alias: SubscriptionName,
    producer: Mutex<Producer<TokioExecutor>>,
    native_schema: bool,
}

impl Transport for Publisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.send(destination, envelope, None, None).await
    }
}

impl Publisher {
    /// Publishes caller-encoded native data using the configured topic and
    /// producer schema. Body encoding must match that schema. Waits for the
    /// same broker confirmation used by the canonical envelope path.
    pub async fn publish_native(
        &self,
        destination: &str,
        body: &[u8],
        key: Option<&str>,
        properties: &BTreeMap<String, String>,
    ) -> Result<(), TransportError> {
        if !native::bounded(
            body,
            key,
            properties
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str())),
        ) {
            return Err(TransportError::Rejected);
        }
        self.send_message(
            destination,
            Message {
                payload: body.to_vec(),
                partition_key: key.map(str::to_owned),
                properties: properties
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect(),
                ..Default::default()
            },
        )
        .await
    }

    /// Publishes with an explicit native UTF-8 partition key for Key_Shared
    /// delivery. The key comes from the application, never from an envelope
    /// header, and does not provide tenant or destination authority.
    pub async fn publish_keyed(
        &self,
        destination: &str,
        envelope: &Envelope,
        key: &str,
    ) -> Result<(), TransportError> {
        if key.is_empty() || key.len() > 256 {
            return Err(TransportError::Rejected);
        }
        self.send(destination, envelope, None, Some(key)).await
    }

    /// Publishes now with a broker delivery timestamp on the configured topic.
    ///
    /// Pulsar honors this timestamp for Shared and Key_Shared subscriptions
    /// with delayed delivery enabled, subject to broker clock and tick settings.
    /// Success confirms broker acceptance, not delivery or consumer ACK.
    /// An unconfirmed send is transient and may already have been accepted.
    pub async fn publish_at(
        &self,
        destination: &str,
        envelope: &Envelope,
        deliver_at: SystemTime,
    ) -> Result<(), TransportError> {
        let since_epoch = deliver_at
            .duration_since(UNIX_EPOCH)
            .map_err(|_| TransportError::Rejected)?;
        let millis = i64::try_from(since_epoch.as_nanos().div_ceil(1_000_000))
            .map_err(|_| TransportError::Rejected)?;
        self.send(destination, envelope, Some(millis), None).await
    }

    /// Like [`Self::publish_at`], with a delay measured from the caller's clock.
    pub async fn publish_after(
        &self,
        destination: &str,
        envelope: &Envelope,
        delay: Duration,
    ) -> Result<(), TransportError> {
        let deliver_at = SystemTime::now()
            .checked_add(delay)
            .ok_or(TransportError::Rejected)?;
        self.publish_at(destination, envelope, deliver_at).await
    }

    async fn send(
        &self,
        destination: &str,
        envelope: &Envelope,
        deliver_at_time: Option<i64>,
        key: Option<&str>,
    ) -> Result<(), TransportError> {
        if self.native_schema {
            return Err(TransportError::Rejected);
        }
        let bytes = envelope.to_vec().map_err(|_| TransportError::Rejected)?;
        if bytes.len() > raddle::wire::EnvelopeLimits::default().max_bytes {
            return Err(TransportError::Rejected);
        }
        self.send_message(
            destination,
            Message {
                payload: bytes,
                deliver_at_time,
                partition_key: key.map(str::to_owned),
                ..Default::default()
            },
        )
        .await
    }

    pub(crate) async fn send_message(
        &self,
        destination: &str,
        message: Message,
    ) -> Result<(), TransportError> {
        if destination != self.alias.as_str() {
            return Err(TransportError::Rejected);
        }
        let send = async {
            let pending = self
                .producer
                .lock()
                .await
                .send_non_blocking(message)
                .await?;
            pending.await.map(|_| ())
        };
        timeout(OPERATION_TIMEOUT, send)
            .await
            .map_err(|_| TransportError::Transient)?
            .map_err(|_| TransportError::Transient)
    }

    /// Closes the producer after in-flight callers have joined.
    pub async fn close(self) -> Result<(), Error> {
        let mut producer = self.producer.into_inner();
        timeout(OPERATION_TIMEOUT, producer.close())
            .await
            .map_err(|_| Error::Broker)?
            .map_err(|_| Error::Broker)
    }
}
