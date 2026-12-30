use crate::{
    EndpointDirection, EndpointHealth, EndpointStatus, ReceiverHealth, ReceiverState,
    TransportHealth,
};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use lapin::options::{
    BasicCancelOptions, BasicConsumeOptions, BasicPublishOptions, BasicQosOptions,
    ConfirmSelectOptions, ExchangeDeleteOptions, QueueDeclareOptions, QueueDeleteOptions,
};
use lapin::types::{AMQPValue, FieldTable, LongString};
use lapin::{BasicProperties, Channel, Confirmation, ConnectionProperties, Consumer};
use raddle::transport::{Topic, TopicError, Transport, TransportError};
use raddle::wire::Envelope;

use crate::topology::{concrete_topic, prefixed_name, validate_name};
use crate::{
    DeadLetterFailure, DeadLetterReport, Error, HeldMessage, ManagedResource, Topology, native,
};

/// A configured remote route; queue routing may use the empty default exchange.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Route {
    /// Stable application alias.
    pub alias: String,
    /// Existing exchange name.
    pub exchange: String,
    /// Binding/routing key.
    pub routing_key: String,
}

/// Explicit RabbitMQ infrastructure queue role.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SystemQueue<'a> {
    /// A new node-local response queue with an automatically assigned name.
    Reply,
    /// A control queue for an application-provided node ID.
    Control(&'a str),
}

/// An open system queue and its explicit-ack consumer.
pub struct SystemReceiver {
    /// Queue name before projection. Use it with publishers on the same prefixed view.
    pub logical_name: String,
    /// Exact broker queue name. Use this for an independently configured AMQP route.
    pub queue_name: String,
    /// Consumer on that queue; explicitly close it after draining.
    pub receiver: Receiver,
}

/// Shared broker connection; production URIs must use verified TLS.
#[derive(Clone)]
pub struct Connection {
    inner: Arc<lapin::Connection>,
    prefix: Option<String>,
}
impl Connection {
    /// Returns a view of this connection that prepends `prefix-` to logical
    /// queue and exchange names. Ordinary binding/routing keys are unchanged;
    /// a routing key on the default exchange is a queue name.
    ///
    /// Set distinct compatible prefixes for applications sharing a virtual
    /// host. A prefix is a naming convention, not a broker permission.
    pub fn with_identifier_prefix(&self, prefix: &str) -> Result<Self, Error> {
        validate_name(prefix)?;
        Ok(Self {
            inner: Arc::clone(&self.inner),
            prefix: Some(prefix.into()),
        })
    }

    fn resource_name<'a>(&self, name: &'a str) -> Result<Cow<'a, str>, Error> {
        match &self.prefix {
            Some(prefix) => Ok(Cow::Owned(prefixed_name(prefix, name)?)),
            None => Ok(Cow::Borrowed(name)),
        }
    }

    /// Explicitly declares a fully validated application-owned topology.
    /// Compatible redeclaration is idempotent; incompatible existing broker
    /// properties fail. Broker failures may leave a partial plan: declarations
    /// are not transactional and are never rolled back or deleted implicitly.
    pub async fn declare_topology(&self, topology: &Topology) -> Result<(), Error> {
        let topology = topology.in_prefix(self.prefix.as_deref())?;
        let channel = self
            .inner
            .create_channel()
            .await
            .map_err(|_| Error::Broker)?;
        let declared = topology.declare(&channel).await;
        let closed = channel
            .close(200, "topology declared".into())
            .await
            .map_err(|_| Error::Broker);
        declared.and(closed)
    }

    /// Explicitly removes one owned resource from this topology. The broker
    /// refuses a queue with messages or consumers, or an exchange still in
    /// use. External resources and names absent from the plan are refused
    /// before making a broker request.
    pub async fn remove_idle(
        &self,
        topology: &Topology,
        resource: ManagedResource<'_>,
    ) -> Result<(), Error> {
        if !topology.manages(resource) {
            return Err(Error::Invalid("resource is not managed by this topology"));
        }
        // Reject projected name collisions even if setup was never called.
        topology.in_prefix(self.prefix.as_deref())?;
        let name = self.resource_name(match resource {
            ManagedResource::Queue(name) | ManagedResource::Exchange(name) => name,
        })?;
        let channel = self
            .inner
            .create_channel()
            .await
            .map_err(|_| Error::Broker)?;
        let removed = match resource {
            ManagedResource::Queue(_) => channel
                .queue_delete(
                    name.as_ref().into(),
                    QueueDeleteOptions {
                        if_empty: true,
                        if_unused: true,
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ()),
            ManagedResource::Exchange(_) => {
                channel
                    .exchange_delete(
                        name.as_ref().into(),
                        ExchangeDeleteOptions {
                            if_unused: true,
                            ..Default::default()
                        },
                    )
                    .await
            }
        };
        let closed = channel.close(200, "topology removal finished".into()).await;
        removed.and(closed).map_err(|_| Error::Broker)
    }

    /// Connects with automatic recovery. Plaintext is restricted to numeric loopback.
    pub async fn connect(uri: &str) -> Result<Self, Error> {
        let parsed = url::Url::parse(uri).map_err(|_| Error::Invalid("invalid URI"))?;
        validate_endpoint(&parsed)?;
        let inner =
            lapin::Connection::connect(uri, ConnectionProperties::default().enable_auto_recover())
                .await
                .map_err(|_| Error::Broker)?;
        Ok(Self {
            inner: Arc::new(inner),
            prefix: None,
        })
    }
    /// Samples the existing AMQP connection without sending traffic.
    /// This does not establish that a destination exists or is reachable.
    pub fn health(&self) -> TransportHealth {
        TransportHealth::sample(&self.inner)
    }

    /// Enables publisher confirms on a dedicated channel and freezes named routes.
    pub async fn publisher(
        &self,
        routes: impl IntoIterator<Item = Route>,
    ) -> Result<Publisher, Error> {
        let configured = self.publisher_routes(routes)?;
        let channel = self
            .inner
            .create_channel()
            .await
            .map_err(|_| Error::Broker)?;
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await
            .map_err(|_| Error::Broker)?;
        Ok(Publisher {
            channel,
            routes: configured,
            topic_alias: None,
            retry_missing_queues: false,
            _connection: Arc::clone(&self.inner),
        })
    }

    /// Opens a confirmed publisher for one alias on a configured topic exchange.
    /// `route.routing_key` is the default for ordinary sends. Explicit topic
    /// publication can select a different concrete key on the same exchange.
    /// Declare the topology separately; this operation does not provision it.
    pub async fn topic_publisher(
        &self,
        topology: &Topology,
        route: Route,
    ) -> Result<Publisher, Error> {
        if !topology.declares_topic_exchange(&route.exchange) || !concrete_topic(&route.routing_key)
        {
            return Err(Error::Invalid("invalid topic publisher route"));
        }
        let alias = route.alias.clone();
        let mut publisher = self.publisher([route]).await?;
        publisher.topic_alias = Some(alias);
        Ok(publisher)
    }

    /// Validates routes and their broker name projection without opening a channel.
    pub fn validate_publisher_routes(&self, routes: &[Route]) -> Result<(), Error> {
        self.publisher_routes(routes.iter().take(257).cloned())
            .map(|_| ())
    }

    fn publisher_routes(
        &self,
        routes: impl IntoIterator<Item = Route>,
    ) -> Result<HashMap<String, Route>, Error> {
        let mut configured = HashMap::new();
        for mut route in routes.into_iter().take(257) {
            raddle::SubscriptionName::try_new(route.alias.clone())
                .map_err(|_| Error::Invalid("invalid route alias"))?;
            if route.exchange.len() > 255
                || route.routing_key.len() > 255
                || configured.len() >= 256
            {
                return Err(Error::Invalid("route exceeds limits"));
            }
            if let Some(prefix) = &self.prefix {
                if route.exchange.is_empty() {
                    route.routing_key = prefixed_name(prefix, &route.routing_key)?;
                } else {
                    route.exchange = prefixed_name(prefix, &route.exchange)?;
                }
            }
            if configured.insert(route.alias.clone(), route).is_some() {
                return Err(Error::Invalid("duplicate route alias"));
            }
        }
        if configured.is_empty() {
            return Err(Error::Invalid("no routes"));
        }
        Ok(configured)
    }
    /// Creates an explicit-ack consumer with a finite broker prefetch window.
    pub async fn receiver(&self, queue: &str, prefetch: u16) -> Result<Receiver, Error> {
        let queue = self.resource_name(queue)?;
        self.open_receiver(&queue, prefetch, None).await
    }

    /// Explicitly creates and consumes a durable classic system queue.
    ///
    /// These queues are not part of regular topology declaration. RabbitMQ
    /// auto-deletes them after the last consumer leaves, or expires an unused
    /// queue after 30 minutes for replies or 3 minutes for node control.
    pub async fn system_receiver(
        &self,
        role: SystemQueue<'_>,
        prefetch: u16,
    ) -> Result<SystemReceiver, Error> {
        let (logical_name, expiry_ms) = match role {
            SystemQueue::Reply => (
                format!("raddle.response.{}", uuid::Uuid::new_v4()),
                1_800_000,
            ),
            SystemQueue::Control(node) => {
                validate_name(node)?;
                (format!("raddle.control.{node}"), 180_000)
            }
        };
        let queue_name = self.resource_name(&logical_name)?.into_owned();
        let receiver = self
            .open_receiver(&queue_name, prefetch, Some(expiry_ms))
            .await?;
        Ok(SystemReceiver {
            logical_name,
            queue_name,
            receiver,
        })
    }

    /// Opens a durable, non-auto-delete reply queue (with no `x-expires`
    /// argument) for Wolverine V6.62.0 `AutoProvision` interoperability.
    ///
    /// Declaring a `wolverine.response.*` or durable non-auto-delete queue
    /// prevents AMQP 406 `PRECONDITION_FAILED` mismatches when a Wolverine
    /// peer declares the reply destination before publishing a response.
    #[cfg(feature = "wolverine-interop")]
    pub async fn wolverine_reply_receiver(
        &self,
        logical_name: &str,
        prefetch: u16,
    ) -> Result<SystemReceiver, Error> {
        if logical_name.is_empty()
            || logical_name.len() > 255
            || logical_name.bytes().any(|b| b <= 0x20 || b == 0x7F)
            || !(1..=256).contains(&prefetch)
        {
            return Err(Error::Invalid("invalid wolverine reply queue bounds"));
        }
        let queue_name = self.resource_name(logical_name)?.into_owned();
        let channel = self
            .inner
            .create_channel()
            .await
            .map_err(|_| Error::Broker)?;
        channel
            .queue_declare(
                queue_name.clone().into(),
                QueueDeclareOptions {
                    durable: true,
                    auto_delete: false,
                    exclusive: false,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|_| Error::Broker)?;
        channel
            .basic_qos(prefetch, BasicQosOptions::default())
            .await
            .map_err(|_| Error::Broker)?;
        let tag = format!("raddle-wv-{}", uuid::Uuid::new_v4());
        let consumer = channel
            .basic_consume(
                queue_name.clone().into(),
                tag.clone().into(),
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await
            .map_err(|_| Error::Broker)?;
        Ok(SystemReceiver {
            logical_name: logical_name.to_owned(),
            queue_name: queue_name.clone(),
            receiver: Receiver {
                channel,
                consumer,
                tag,
                queue: Arc::from(queue_name),
                _connection: Arc::clone(&self.inner),
                prefetch,
                expiry_ms: None,
                deliveries: 0,
                last_queue_activity_at: SystemTime::now(),
                ended: false,
            },
        })
    }

    async fn open_receiver(
        &self,
        queue: &str,
        prefetch: u16,
        expiry_ms: Option<u32>,
    ) -> Result<Receiver, Error> {
        if queue.is_empty() || queue.len() > 255 || !(1..=256).contains(&prefetch) {
            return Err(Error::Invalid("invalid consumer bounds"));
        }
        let channel = self
            .inner
            .create_channel()
            .await
            .map_err(|_| Error::Broker)?;
        if let Some(expiry_ms) = expiry_ms {
            let mut arguments = FieldTable::default();
            arguments.insert(
                "x-queue-type".into(),
                AMQPValue::LongString("classic".into()),
            );
            arguments.insert("x-expires".into(), AMQPValue::LongUInt(expiry_ms));
            channel
                .queue_declare(
                    queue.into(),
                    QueueDeclareOptions {
                        durable: true,
                        auto_delete: true,
                        ..Default::default()
                    },
                    arguments,
                )
                .await
                .map_err(|_| Error::Broker)?;
        }
        channel
            .basic_qos(prefetch, BasicQosOptions::default())
            .await
            .map_err(|_| Error::Broker)?;
        let tag = format!("raddle-{}", uuid::Uuid::new_v4());
        let consumer = channel
            .basic_consume(
                queue.into(),
                tag.clone().into(),
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await
            .map_err(|_| Error::Broker)?;
        Ok(Receiver {
            channel,
            consumer,
            tag,
            queue: Arc::from(queue),
            _connection: Arc::clone(&self.inner),
            prefetch,
            expiry_ms,
            deliveries: 0,
            last_queue_activity_at: SystemTime::now(),
            ended: false,
        })
    }
    /// Closes the shared socket after application-owned work has drained.
    pub async fn close(&self) -> Result<(), Error> {
        self.inner
            .close(200, "shutdown".into())
            .await
            .map_err(|_| Error::Broker)
    }
}

/// A confirmed publisher. No route is derived from untrusted reply URLs.
pub struct Publisher {
    channel: Channel,
    routes: HashMap<String, Route>,
    topic_alias: Option<String>,
    retry_missing_queues: bool,
    _connection: Arc<lapin::Connection>,
}

/// Result at the mandatory publisher-confirm boundary, before durable settlement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishOutcome {
    /// Broker ACK without a mandatory return.
    Confirmed,
    /// Broker returned the publication.
    Unroutable,
    /// Broker negatively acknowledged the publication.
    Nacked,
    /// Local validation failed or the publication expired before sending.
    Rejected,
    /// No definitive confirmation was available.
    Uncertain,
}
impl Transport for Publisher {
    fn supports_confirmed_expiration(&self) -> bool {
        true
    }

    async fn publish_scoped_expiring_confirmed(
        &self,
        destination: &str,
        tenant: &str,
        envelope: &Envelope,
        expires_at: SystemTime,
    ) -> Result<(), TransportError> {
        self.preflight_publish(destination, Some(tenant))?;
        let (bytes, properties) = Self::encode_publication(envelope, Some(expires_at))?
            .ok_or(TransportError::Rejected)?;
        self.publish_native_to(destination, None, &bytes, &properties)
            .await
    }

    fn supports_expiration(&self) -> bool {
        true
    }

    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.publish_envelope(destination, None, envelope, None)
            .await
    }

    async fn publish_expiring(
        &self,
        destination: &str,
        envelope: &Envelope,
        expires_at: SystemTime,
    ) -> Result<(), TransportError> {
        self.publish_envelope(destination, None, envelope, Some(expires_at))
            .await
    }

    fn preflight_topic(
        &self,
        destination: &str,
        _topic: &Topic,
        envelope: &Envelope,
        _expires_at: Option<SystemTime>,
    ) -> Result<(), TopicError> {
        if self.topic_alias.as_deref() != Some(destination) {
            return Err(TopicError::Unsupported);
        }
        envelope
            .require_legacy_dispatch()
            .map_err(|_| TopicError::UnsupportedDeliveryOverrides)
    }

    async fn publish_topic(
        &self,
        destination: &str,
        topic: &Topic,
        _tenant: &str,
        envelope: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> Result<(), TransportError> {
        self.preflight_topic(destination, topic, envelope, expires_at)
            .map_err(|_| TransportError::Rejected)?;
        self.publish_envelope(destination, Some(topic.as_str()), envelope, expires_at)
            .await
    }
}

impl Publisher {
    /// Treat a mandatory `NO_ROUTE` return on the default exchange as transient.
    /// Use this for an outbox whose target queues may be provisioned after a send.
    /// The caller's retry policy owns the delay and attempt limit.
    #[must_use]
    pub fn retry_missing_queues(mut self) -> Self {
        self.retry_missing_queues = true;
        self
    }

    /// Samples the confirmed channel for a configured alias without sending traffic.
    /// An available publisher does not prove that the route is bound or a future send will succeed.
    pub fn health(&self, alias: &str) -> Option<EndpointHealth<'_>> {
        let route = self.routes.get(alias)?;
        let channel = self.channel.status();
        let status = match TransportHealth::sample(&self._connection) {
            TransportHealth::Disconnected => EndpointStatus::Unavailable,
            TransportHealth::Blocked | TransportHealth::Connected
                if !channel.connected() || !channel.confirm() =>
            {
                EndpointStatus::Unavailable
            }
            TransportHealth::Blocked => EndpointStatus::Blocked,
            TransportHealth::Connected => EndpointStatus::Available,
        };
        Some(EndpointHealth {
            name: &route.alias,
            direction: EndpointDirection::Sending,
            status,
            in_flight_limit: None,
        })
    }

    /// Sends a persistent envelope and distinguishes a return from a missing
    /// confirmation. An elapsed deadline never produces a synthetic ACK.
    pub async fn publish_observed(
        &self,
        destination: &str,
        envelope: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> PublishOutcome {
        let Ok(Some((bytes, properties))) = Self::encode_publication(envelope, expires_at) else {
            return PublishOutcome::Rejected;
        };
        match self.mandatory(destination, None, &bytes, &properties).await {
            Ok(Confirmation::Ack(None)) => PublishOutcome::Confirmed,
            Ok(Confirmation::Ack(Some(_))) => PublishOutcome::Unroutable,
            Ok(Confirmation::Nack(_)) => PublishOutcome::Nacked,
            Err(TransportError::Rejected) => PublishOutcome::Rejected,
            _ => PublishOutcome::Uncertain,
        }
    }

    async fn publish_envelope(
        &self,
        destination: &str,
        topic: Option<&str>,
        envelope: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> Result<(), TransportError> {
        let Some((bytes, properties)) = Self::encode_publication(envelope, expires_at)? else {
            return Ok(());
        };
        self.publish_native_to(destination, topic, &bytes, &properties)
            .await
    }

    fn encode_publication(
        envelope: &Envelope,
        expires_at: Option<SystemTime>,
    ) -> Result<Option<(Vec<u8>, BasicProperties)>, TransportError> {
        let bytes = envelope.to_vec().map_err(|_| TransportError::Rejected)?;
        let mut properties = BasicProperties::default()
            .with_delivery_mode(2)
            .with_content_type("application/json".into())
            .with_message_id(envelope.id().to_string().into());
        if let Some(expires_at) = expires_at {
            let Ok(remaining) = expires_at.duration_since(SystemTime::now()) else {
                return Ok(None);
            };
            if remaining.is_zero() {
                return Ok(None);
            }
            // Do not round a still-live delivery down to zero milliseconds.
            let milliseconds = remaining.as_nanos().div_ceil(1_000_000);
            properties = properties.with_expiration(milliseconds.to_string().into());
        }
        Ok(Some((bytes, properties)))
    }

    /// Publishes an explicitly mapped body with bounded native properties.
    /// Only the configured alias chooses the destination. Success requires a
    /// mandatory publish that the broker ACKs without returning.
    pub async fn publish_native(
        &self,
        destination: &str,
        body: &[u8],
        properties: &BasicProperties,
    ) -> Result<(), TransportError> {
        self.publish_native_to(destination, None, body, properties)
            .await
    }

    /// Publishes a Wolverine-mapped payload under the 64-field interop header
    /// budget with explicit routing-key override and opt-in `mandatory: false`
    /// permitted strictly on non-default exchange routes.
    #[cfg(feature = "wolverine-interop")]
    pub async fn publish_wolverine_native(
        &self,
        destination: &str,
        topic: Option<&str>,
        mandatory: bool,
        body: &[u8],
        properties: &BasicProperties,
    ) -> Result<(), TransportError> {
        let route = self
            .routes
            .get(destination)
            .ok_or(TransportError::Rejected)?;
        if !mandatory && route.exchange.is_empty() {
            return Err(TransportError::Rejected);
        }
        if !native::within_interop_limits(body, properties) {
            return Err(TransportError::Rejected);
        }
        let confirm = self
            .channel
            .basic_publish(
                route.exchange.clone().into(),
                topic.unwrap_or(&route.routing_key).into(),
                BasicPublishOptions {
                    mandatory,
                    ..Default::default()
                },
                body,
                properties.clone(),
            )
            .await
            .map_err(|_| TransportError::Transient)?
            .await
            .map_err(|_| TransportError::Transient)?;
        match confirm {
            Confirmation::Ack(None) => Ok(()),
            Confirmation::Ack(Some(_)) => Err(TransportError::Rejected),
            Confirmation::Nack(_) => Err(TransportError::Transient),
            Confirmation::NotRequested => Err(TransportError::Rejected),
        }
    }

    /// Publishes a reply directly to a queue name that has ALREADY passed
    /// `WolverineEndpointBinding::validate_reply_uri` against an explicit
    /// `ReplyUriAllowlist`.
    #[cfg(feature = "wolverine-interop")]
    pub(crate) async fn publish_wolverine_reply_queue(
        &self,
        queue: &str,
        body: &[u8],
        properties: &BasicProperties,
    ) -> Result<(), TransportError> {
        if queue.is_empty()
            || queue.len() > 255
            || queue.bytes().any(|b| b <= 0x20 || b == 0x7F)
            || !native::within_interop_limits(body, properties)
        {
            return Err(TransportError::Rejected);
        }
        let confirm = self
            .channel
            .basic_publish(
                "".into(),
                queue.into(),
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                body,
                properties.clone(),
            )
            .await
            .map_err(|_| TransportError::Transient)?
            .await
            .map_err(|_| TransportError::Transient)?;
        match confirm {
            Confirmation::Ack(None) => Ok(()),
            Confirmation::Ack(Some(_)) => Err(TransportError::Rejected),
            Confirmation::Nack(_) => Err(TransportError::Transient),
            Confirmation::NotRequested => Err(TransportError::Rejected),
        }
    }

    /// Publishes an `InteropFriendly` Wolverine dead-letter copy to a
    /// configured DLQ alias on the same connection before acknowledging the
    /// original delivery.
    #[cfg(feature = "wolverine-interop")]
    pub async fn dead_letter_wolverine(
        &self,
        destination: &str,
        original: &mut HeldMessage,
        body: &[u8],
        properties: &BasicProperties,
    ) -> Result<DeadLetterReport, TransportError> {
        let route = self
            .routes
            .get(destination)
            .ok_or(TransportError::Rejected)?;
        if !Arc::ptr_eq(&self._connection, &original.connection)
            || route.exchange.is_empty() && route.routing_key == original.source_queue.as_ref()
            || route.exchange == original.delivery.exchange.as_str()
                && route.routing_key == original.delivery.routing_key.as_str()
        {
            return Err(TransportError::Rejected);
        }
        if let Some(confirmed) = &original.failure_route {
            if confirmed != route {
                return Err(TransportError::Rejected);
            }
        } else {
            if original.settled || !original.delivery.acker.usable() {
                return Err(TransportError::Rejected);
            }
            self.publish_wolverine_native(destination, None, true, body, properties)
                .await?;
            original.failure_route = Some(route.clone());
        }
        let source_settlement = if original.settled {
            Ok(())
        } else {
            original.complete().await
        };
        Ok(DeadLetterReport { source_settlement })
    }

    async fn publish_native_to(
        &self,
        destination: &str,
        topic: Option<&str>,
        body: &[u8],
        properties: &BasicProperties,
    ) -> Result<(), TransportError> {
        let confirm = self.mandatory(destination, topic, body, properties).await?;
        match confirm {
            Confirmation::Ack(None) => Ok(()),
            Confirmation::Ack(Some(returned))
                if self.retry_missing_queues
                    && self.routes[destination].exchange.is_empty()
                    && returned.reply_code == 312 =>
            {
                Err(TransportError::Transient)
            }
            Confirmation::Ack(Some(_)) => Err(TransportError::Rejected),
            Confirmation::Nack(_) => Err(TransportError::Transient),
            Confirmation::NotRequested => Err(TransportError::Rejected),
        }
    }

    async fn mandatory(
        &self,
        destination: &str,
        topic: Option<&str>,
        body: &[u8],
        properties: &BasicProperties,
    ) -> Result<Confirmation, TransportError> {
        let route = self
            .routes
            .get(destination)
            .ok_or(TransportError::Rejected)?;
        if !native::within_limits(body, properties) {
            return Err(TransportError::Rejected);
        }
        self.channel
            .basic_publish(
                route.exchange.clone().into(),
                topic.unwrap_or(&route.routing_key).into(),
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                body,
                properties.clone(),
            )
            .await
            .map_err(|_| TransportError::Transient)?
            .await
            .map_err(|_| TransportError::Transient)
    }
    /// Checks a logical source queue and failure alias before starting intake.
    /// Broker bindings and the actual delivery route are unknown until runtime.
    pub fn validate_dead_letter_source(
        &self,
        destination: &str,
        connection: &Connection,
        queue: &str,
    ) -> Result<(), Error> {
        self.check_source(
            destination,
            &connection.inner,
            &connection.resource_name(queue)?,
        )
    }

    /// Checks the physical source of an already open receiver before intake.
    pub fn validate_dead_letter_receiver(
        &self,
        destination: &str,
        receiver: &Receiver,
    ) -> Result<(), Error> {
        self.check_source(destination, &receiver._connection, &receiver.queue)
    }

    fn check_source(
        &self,
        destination: &str,
        connection: &Arc<lapin::Connection>,
        queue: &str,
    ) -> Result<(), Error> {
        let route = self
            .routes
            .get(destination)
            .ok_or(Error::Invalid("unknown failure alias"))?;
        if !Arc::ptr_eq(&self._connection, connection)
            || route.exchange.is_empty() && route.routing_key == queue
        {
            return Err(Error::Invalid("invalid dead-letter source"));
        }
        Ok(())
    }

    /// Copies a failure to a configured alias on the same connection before
    /// acknowledging the original. Unroutable/uncertain copies keep the source
    /// unsettled. After confirmation, a repeat only attempts source settlement.
    ///
    /// A restart after confirmation but before source ACK can repeat a copy;
    /// retain the stable identity for durable deduplication on any recovery bridge.
    pub async fn dead_letter(
        &self,
        destination: &str,
        original: &mut HeldMessage,
        failure: DeadLetterFailure<'_>,
    ) -> Result<DeadLetterReport, TransportError> {
        self.dead_letter_inner(destination, original, failure, None)
            .await
    }

    /// Like [`Self::dead_letter`], but bounds publication through confirmation
    /// only (1 ms through 30 s). A timeout is an uncertain copy; it never
    /// cancels a source ACK.
    pub async fn dead_letter_with_confirmation_timeout(
        &self,
        destination: &str,
        original: &mut HeldMessage,
        failure: DeadLetterFailure<'_>,
        wait: Duration,
    ) -> Result<DeadLetterReport, TransportError> {
        if !(Duration::from_millis(1)..=Duration::from_secs(30)).contains(&wait) {
            return Err(TransportError::Rejected);
        }
        self.dead_letter_inner(destination, original, failure, Some(wait))
            .await
    }

    async fn dead_letter_inner(
        &self,
        destination: &str,
        original: &mut HeldMessage,
        failure: DeadLetterFailure<'_>,
        wait: Option<Duration>,
    ) -> Result<DeadLetterReport, TransportError> {
        let route = self
            .routes
            .get(destination)
            .ok_or(TransportError::Rejected)?;
        if !Arc::ptr_eq(&self._connection, &original.connection)
            || route.exchange.is_empty() && route.routing_key == original.source_queue.as_ref()
            || route.exchange == original.delivery.exchange.as_str()
                && route.routing_key == original.delivery.routing_key.as_str()
        {
            return Err(TransportError::Rejected);
        }
        if let Some(confirmed) = &original.failure_route {
            if confirmed != route {
                return Err(TransportError::Rejected);
            }
        } else {
            if original.settled || !original.delivery.acker.usable() {
                return Err(TransportError::Rejected);
            }
            let (body, incoming) = original.native().map_err(|_| TransportError::Rejected)?;
            let properties = failure_properties(incoming, &original.source_queue, failure)?;
            confirm_copy(wait, self.publish_native(destination, body, &properties)).await?;
            original.failure_route = Some(route.clone());
        }
        let source_settlement = if original.settled {
            Ok(())
        } else {
            original.complete().await
        };
        Ok(DeadLetterReport { source_settlement })
    }

    /// Closes the channel. Join concurrent publications before calling this.
    pub async fn close(self) -> Result<(), Error> {
        self.channel
            .close(200, "shutdown".into())
            .await
            .map_err(|_| Error::Broker)
    }
}

async fn confirm_copy(
    wait: Option<Duration>,
    publish: impl Future<Output = Result<(), TransportError>>,
) -> Result<(), TransportError> {
    match wait {
        Some(wait) => tokio::time::timeout(wait, publish)
            .await
            .map_err(|_| TransportError::Transient)?,
        None => publish.await,
    }
}

fn failure_properties(
    original: &BasicProperties,
    queue: &str,
    failure: DeadLetterFailure<'_>,
) -> Result<BasicProperties, TransportError> {
    if failure.exception_type.is_empty()
        || failure.exception_type.len() > 1024
        || failure.message.len() > 8192
        || failure.attempts == 0
    {
        return Err(TransportError::Rejected);
    }
    let mut headers = original.headers().clone().unwrap_or_default();
    let mut diagnostics = FieldTable::default();
    for (name, text) in [
        ("exception-type", failure.exception_type),
        ("exception-message", failure.message),
        ("source-queue", queue),
    ] {
        diagnostics.insert(name.into(), AMQPValue::LongString(LongString::from(text)));
    }
    let stack_end = failure
        .stack
        .char_indices()
        .nth(8192)
        .map_or(failure.stack.len(), |(i, _)| i);
    diagnostics.insert(
        "exception-stack".into(),
        AMQPValue::LongString(LongString::from(&failure.stack[..stack_end])),
    );
    diagnostics.insert(
        "failed-at".into(),
        AMQPValue::LongLongInt(failure.failed_at_ms),
    );
    diagnostics.insert("attempts".into(), AMQPValue::LongUInt(failure.attempts));
    headers.insert("raddle-failure".into(), AMQPValue::FieldTable(diagnostics));
    // Do not reapply a producer's expiration, user credential assertion or
    // reply address to the recovered copy.
    let mut properties = BasicProperties::default()
        .with_delivery_mode(2)
        .with_headers(headers);
    if let Some(content_type) = original.content_type() {
        properties = properties.with_content_type(content_type.clone());
    }
    if let Some(id) = original.message_id() {
        properties = properties.with_message_id(id.clone());
    }
    if let Some(id) = original.correlation_id() {
        properties = properties.with_correlation_id(id.clone());
    }
    if let Some(kind) = original.kind() {
        properties = properties.with_type(kind.clone());
    }
    Ok(properties)
}

/// One finite-prefetch consumer stream.
pub struct Receiver {
    channel: Channel,
    consumer: Consumer,
    tag: String,
    queue: Arc<str>,
    _connection: Arc<lapin::Connection>,
    prefetch: u16,
    expiry_ms: Option<u32>,
    deliveries: u64,
    last_queue_activity_at: SystemTime,
    ended: bool,
}
impl Receiver {
    /// Samples intake without I/O. Consumer cancellation becomes visible when
    /// `receive` observes the stream ending. This does not test queue existence
    /// or single-active-consumer selection.
    pub fn health(&self) -> ReceiverHealth<'_> {
        let channel = self.channel.status();
        let accepting = !self.ended
            && channel.connected()
            && TransportHealth::sample(&self._connection) != TransportHealth::Disconnected;
        ReceiverHealth {
            name: &self.queue,
            state: if accepting {
                ReceiverState::Accepting
            } else {
                ReceiverState::Unavailable
            },
            in_flight_limit: if accepting {
                channel.qos().prefetch_count
            } else {
                None
            },
            deliveries: self.deliveries,
            last_queue_activity_at: self.last_queue_activity_at,
        }
    }

    /// Receives one delivery or returns `None` when the caller's wait expires.
    pub async fn receive(&mut self, wait: Duration) -> Result<Option<HeldMessage>, Error> {
        use futures_util::stream::StreamExt;
        if wait.is_zero() || wait > Duration::from_secs(60) {
            return Err(Error::Invalid("invalid receive timeout"));
        }
        match tokio::time::timeout(wait, self.consumer.next()).await {
            Err(_) => Ok(None),
            Ok(Some(Ok(delivery))) => {
                self.last_queue_activity_at = SystemTime::now();
                self.deliveries = self.deliveries.saturating_add(1);
                Ok(Some(HeldMessage {
                    delivery,
                    settled: false,
                    connection: Arc::clone(&self._connection),
                    source_queue: Arc::clone(&self.queue),
                    failure_route: None,
                }))
            }
            Ok(Some(Err(_))) => {
                self.ended = true;
                Err(Error::Broker)
            }
            Ok(None) => {
                self.ended = true;
                Err(Error::Closed)
            }
        }
    }
    /// Cancels intake for explicit application backpressure. This closes the
    /// consumer channel; unsettled deliveries may return to a retained queue.
    pub async fn pause_too_busy(self) -> Result<StoppedReceiver, Error> {
        self.halt(ReceiverState::TooBusy).await
    }

    /// Stops this consumer, retaining its registration for an explicit restart.
    /// Drain application work first if redelivery is not desired.
    pub async fn stop(self) -> Result<StoppedReceiver, Error> {
        self.halt(ReceiverState::Stopped).await
    }

    async fn halt(self, state: ReceiverState) -> Result<StoppedReceiver, Error> {
        self.shutdown().await?;
        Ok(StoppedReceiver {
            connection: Connection {
                inner: self._connection,
                prefix: None,
            },
            queue: self.queue,
            prefetch: self.prefetch,
            expiry_ms: self.expiry_ms,
            deliveries: self.deliveries,
            last_queue_activity_at: self.last_queue_activity_at,
            state,
        })
    }

    /// Cancels consumption and closes the channel, requeuing outstanding deliveries.
    pub async fn close(self) -> Result<(), Error> {
        self.shutdown().await
    }

    async fn shutdown(&self) -> Result<(), Error> {
        let cancel = self
            .channel
            .basic_cancel(self.tag.as_str().into(), BasicCancelOptions::default())
            .await;
        let close = self.channel.close(200, "shutdown".into()).await;
        cancel.and(close).map_err(|_| Error::Broker)
    }
}

/// A deliberately inactive consumer. No automatic restart or queue polling.
#[must_use = "call start to resume intake"]
pub struct StoppedReceiver {
    connection: Connection,
    queue: Arc<str>,
    prefetch: u16,
    expiry_ms: Option<u32>,
    deliveries: u64,
    last_queue_activity_at: SystemTime,
    state: ReceiverState,
}

impl StoppedReceiver {
    /// Reports why the consumer stopped, independent of connection health.
    pub fn health(&self) -> ReceiverHealth<'_> {
        ReceiverHealth {
            name: &self.queue,
            state: self.state,
            in_flight_limit: None,
            deliveries: self.deliveries,
            last_queue_activity_at: self.last_queue_activity_at,
        }
    }

    /// Opens a fresh channel on the same physical queue with the original
    /// prefetch. Auto-deleting system queues retain their declaration options.
    pub async fn start(self) -> Result<Receiver, Error> {
        let mut receiver = self
            .connection
            .open_receiver(&self.queue, self.prefetch, self.expiry_ms)
            .await?;
        receiver.deliveries = self.deliveries;
        receiver.last_queue_activity_at = self.last_queue_activity_at;
        Ok(receiver)
    }
}

fn validate_endpoint(parsed: &url::Url) -> Result<(), Error> {
    if parsed.host().is_none() || parsed.fragment().is_some() {
        return Err(Error::Invalid("invalid broker endpoint"));
    }
    let loopback = match parsed.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        // For non-special schemes URL preserves IPv4 literals as opaque domains.
        Some(url::Host::Domain(host)) => host
            .parse::<std::net::Ipv4Addr>()
            .is_ok_and(|ip| ip.is_loopback()),
        _ => false,
    };
    match parsed.scheme() {
        "amqps" => Ok(()),
        "amqp" if loopback => Ok(()),
        _ => Err(Error::Invalid("TLS required outside numeric loopback")),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::validate_endpoint;

    #[tokio::test]
    async fn withheld_copy_confirmation_returns_an_uncertain_publish() {
        use std::time::Duration;
        let copy = super::confirm_copy(Some(Duration::from_millis(1)), std::future::pending());
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), copy).await,
            Ok(Err(super::TransportError::Transient))
        ));
    }

    #[test]
    fn plaintext_is_limited_to_numeric_loopback_including_ipv6() {
        for uri in [
            "amqp://127.0.0.1/",
            "amqp://[::1]/",
            "amqps://broker.example/",
        ] {
            assert!(validate_endpoint(&url::Url::parse(uri).unwrap()).is_ok());
        }
        for uri in [
            "amqp://localhost/",
            "amqp://192.0.2.1/",
            "amqp://[2001:db8::1]/",
            "https://broker.example/",
            "amqps://broker.example/#fragment",
        ] {
            assert!(validate_endpoint(&url::Url::parse(uri).unwrap()).is_err());
        }
    }
}
