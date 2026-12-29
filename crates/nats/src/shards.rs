//! Numbered JetStream work queues with PostgreSQL exclusive companions.

use std::{sync::Arc, time::Duration};

use async_nats::jetstream::consumer::AckPolicy;
use async_nats::jetstream::message::PublishMessage;
use chrono::Utc;
use raddle::{
    grouping::GroupId,
    sequencing::SlotSet,
    transport::{Transport, TransportError},
    wire::{Envelope, WireMessage},
};
use raddle_postgres::{
    Delivery, DeliveryKind, ExclusiveInbox, Store, Worker,
    cluster::{Cluster, Lease},
};
use sha2::{Digest, Sha256};

use crate::{
    ConsumerConfig, DeliverPolicy, Error, JetStream, Provision, PublishOptions, RetentionPolicy,
    Source, StreamConfig, jetstream::publication_error,
};

type Group = dyn Fn(&Envelope) -> Result<GroupId, Error> + Send + Sync;

#[derive(Clone)]
enum Routing {
    Typed(Arc<Group>),
    Resolved(fn(&Envelope) -> Result<(), Error>),
}

impl Routing {
    fn check(&self, envelope: &Envelope) -> Result<(), Error> {
        envelope
            .require_plaintext()
            .map_err(|_| Error::Unsupported)?;
        match self {
            Self::Typed(_) => envelope
                .require_legacy_dispatch()
                .map_err(|_| Error::Unsupported),
            Self::Resolved(validate) => {
                if !envelope
                    .dispatch()
                    .is_some_and(|d| d.is_resolved() && d.group().is_some())
                {
                    return Err(Error::Unsupported);
                }
                validate(envelope)
            }
        }
    }
}

/// A fixed set of subjects for one typed contract and configured tenant.
/// The source endpoint is the base alias. All participants must use the
/// same deterministic grouping rule, account, alias and count.
#[derive(Clone)]
pub struct Shards {
    source: Source,
    slots: Arc<SlotSet>,
    bindings: Arc<[Shard]>,
    routing: Routing,
}

/// One numbered subject with its own stream, durable and local destination.
pub struct Shard {
    subject: String,
    stream: String,
    destination: String,
    source: String,
    topology: String,
}

impl Shards {
    /// Builds the topology without opening connections or starting listeners.
    pub fn new<M: WireMessage>(
        source: Source,
        count: usize,
        group: impl Fn(&M) -> GroupId + Send + Sync + 'static,
    ) -> Result<Self, Error> {
        Self::build::<M>(
            source,
            count,
            Routing::Typed(Arc::new(move |envelope| {
                let message = envelope
                    .decode::<M>()
                    .map_err(|_| Error::Invalid("shard contract"))?;
                Ok(group(&message))
            })),
        )
    }

    /// Binds a typed contract with an already resolved native group. A supplied
    /// transport partition key stays in the envelope; it does not choose a slot.
    pub fn resolved<M: WireMessage>(source: Source, count: usize) -> Result<Self, Error> {
        Self::build::<M>(
            source,
            count,
            Routing::Resolved(|envelope| {
                envelope
                    .decode::<M>()
                    .map(|_| ())
                    .map_err(|_| Error::Invalid("shard contract"))
            }),
        )
    }

    fn build<M: WireMessage>(
        source: Source,
        count: usize,
        routing: Routing,
    ) -> Result<Self, Error> {
        source.validate()?;
        let slots = SlotSet::new(&source.endpoint, count).map_err(Error::Invalid)?;
        let mut topology = format!(
            "{:x}",
            Sha256::digest(format!(
                "{}\0{}\0{}\0{count}\0{}\0{}",
                source.client,
                source.tenant,
                source.endpoint,
                M::NAME,
                M::VERSION
            ))
        );
        if matches!(routing, Routing::Resolved(_)) {
            topology.insert_str(0, "resolved:");
        }
        let bindings = (1..=count)
            .map(|n| {
                let subject = format!("{}{n}", source.endpoint);
                crate::validate_subject(&subject, false)?;
                let destination = format!("global-{subject}");
                ExclusiveInbox::agent_name(&destination)
                    .map_err(|_| Error::Invalid("shard destination"))?;
                let stream = subject.replace('.', "_").to_ascii_uppercase();
                crate::jetstream::stream_name(&stream)?;
                Ok(Shard {
                    source: format!(
                        "nats.shard.{:x}",
                        Sha256::digest(format!("{}\0{subject}", source.client))
                    ),
                    subject,
                    stream,
                    destination,
                    topology: topology.clone(),
                })
            })
            .collect::<Result<Arc<[_]>, Error>>()?;
        Ok(Self {
            source,
            slots,
            bindings,
            routing,
        })
    }

    /// Zero-based slots in numbered subject order.
    pub fn bindings(&self) -> &[Shard] {
        &self.bindings
    }

    /// Selects a stable slot from the configured tenant and logical group.
    pub fn slot(&self, envelope: &Envelope) -> Result<usize, Error> {
        self.routing.check(envelope)?;
        let typed;
        let group = match &self.routing {
            Routing::Typed(extract) => {
                typed = extract(envelope)?;
                &typed
            }
            Routing::Resolved(_) => envelope
                .dispatch()
                .and_then(|d| d.group())
                .ok_or(Error::Unsupported)?,
        };
        Ok(self
            .slots
            .slot(&self.source.tenant, Some(group), envelope.id()))
    }

    /// Creates or verifies all streams before returning a confirmed sender.
    /// No listener or consumer is created. Drain before reconfiguration.
    pub async fn publisher(&self, broker: JetStream, mode: Provision) -> Result<Publisher, Error> {
        self.check(&broker, mode)?;
        for shard in self.bindings() {
            broker.provision_stream(shard.config(), mode).await?;
        }
        Ok(Publisher {
            broker,
            shards: self.clone(),
        })
    }

    fn check(&self, broker: &JetStream, mode: Provision) -> Result<(), Error> {
        if mode == Provision::Update || broker.dedup_scope().is_some_and(|s| s != &self.source) {
            return Err(Error::Invalid("shard provision or source"));
        }
        Ok(())
    }
}

/// A caller-owned Host assignment. Configure `worker` and `store` against the
/// same database and schema as `cluster`. No lease renewal or background loop.
pub struct Assignment {
    /// Migrated durable store for incoming messages.
    pub store: Store,
    /// Worker registered for the slot's companion destination.
    pub worker: Worker,
    /// Cluster that issued the lease.
    pub cluster: Cluster,
    /// Current exclusive companion assignment.
    pub lease: Lease,
}

/// Errors leave any unconfirmed delivery eligible for redelivery. An ACK
/// failure after commit does not imply that durable custody rolled back.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShardError {
    /// Broker failure or incompatible binding.
    #[error(transparent)]
    Broker(#[from] Error),
    /// Assignment, admission or execution failure.
    #[error(transparent)]
    Store(#[from] raddle_postgres::Error),
}

/// One caller-polled durable companion and its fixed JetStream pull consumer.
pub struct Listener {
    shards: Shards,
    index: usize,
    receiver: crate::Receiver,
    store: Store,
    inbox: ExclusiveInbox,
    cluster: Cluster,
    lease: Lease,
}

impl Shards {
    /// Opens a filtered durable only for the named companion. The caller owns
    /// lease renewal and must join in-flight calls before graceful transfer.
    pub async fn listen(
        &self,
        broker: &JetStream,
        index: usize,
        mode: Provision,
        assignment: Assignment,
    ) -> Result<Listener, ShardError> {
        self.check(broker, mode)?;
        let shard = self
            .bindings
            .get(index)
            .ok_or(Error::Invalid("shard index"))?;
        let Assignment {
            store,
            worker,
            cluster,
            lease,
        } = assignment;
        if lease.agent()
            != ExclusiveInbox::agent_name(&shard.destination)
                .map_err(raddle_postgres::Error::from)?
        {
            return Err(Error::Invalid("wrong shard assignment").into());
        }
        let inbox = worker.into_exclusive_inbox(&self.source.tenant, &shard.destination)?;
        check_assignment(&store, &cluster, &lease, &shard.destination).await?;
        broker.provision_stream(shard.config(), mode).await?;
        let config = shard.consumer();
        let wait = config.ack_wait;
        let receiver = broker
            .receiver(&shard.stream, config, mode, self.source.clone(), wait)
            .await?;
        Ok(Listener {
            shards: self.clone(),
            index,
            receiver,
            store,
            inbox,
            cluster,
            lease,
        })
    }
}

async fn check_assignment(
    store: &Store,
    cluster: &Cluster,
    lease: &Lease,
    destination: &str,
) -> Result<(), raddle_postgres::Error> {
    let mut scope = store.begin().await?;
    scope
        .enforce_exclusive_admission(cluster, lease, destination)
        .await?;
    scope.rollback().await
}

impl Listener {
    /// Pulls at most one message. A stale pull cannot admit work: the second
    /// check holds the assignment only through the durable custody commit.
    pub async fn intake(&mut self, wait: Duration) -> Result<Option<crate::Position>, ShardError> {
        let shard = &self.shards.bindings[self.index];
        check_assignment(&self.store, &self.cluster, &self.lease, &shard.destination).await?;
        let Some(mut message) = self.receiver.pull_shard(wait).await? else {
            return Ok(None);
        };
        let position = message.position().clone();
        if message.subject() != shard.subject
            || position.stream != shard.stream
            || position.consumer != shard.stream
        {
            return Err(Error::Drift.into());
        }
        let envelope = message
            .decode()
            .map_err(|_| Error::Invalid("shard envelope"))?;
        self.admit(&envelope, Some(&message)).await?;
        message.complete().await?;
        Ok(Some(position))
    }

    /// Admits a resolved original directly to this listener's assigned slot.
    /// No broker send or fallback occurs, including on uncertain commit.
    /// Reconcile or retry the same identity. This does not drain broker backlog.
    pub async fn admit_local(&mut self, envelope: &Envelope) -> Result<uuid::Uuid, ShardError> {
        if !matches!(self.shards.routing, Routing::Resolved(_)) {
            return Err(Error::Unsupported.into());
        }
        self.admit(envelope, None).await
    }

    async fn admit(
        &self,
        envelope: &Envelope,
        message: Option<&crate::HeldMessage>,
    ) -> Result<uuid::Uuid, ShardError> {
        if self.shards.slot(envelope)? != self.index {
            return Err(Error::Invalid("misrouted group").into());
        }
        let shard = &self.shards.bindings[self.index];
        let mut scope = self.store.begin().await?;
        if message.is_some_and(|m| !m.is_owned()) {
            return Err(Error::Lost.into());
        }
        let now = Utc::now();
        let mut delivery = Delivery::new(DeliveryKind::ExclusiveInbox, &shard.destination, now);
        delivery.partition_key = Some(shard.destination.clone());
        let tenant = &self.shards.source.tenant;
        let job = match self.shards.routing {
            Routing::Resolved(_) => {
                scope
                    .stage_received_exclusive(
                        &shard.source,
                        tenant,
                        envelope,
                        &delivery,
                        (&self.cluster, &self.lease),
                        None,
                    )
                    .await?
            }
            Routing::Typed(_) => {
                scope
                    .enforce_exclusive_admission(&self.cluster, &self.lease, &shard.destination)
                    .await
                    .map_err(raddle_postgres::Error::from)?;
                if message.is_some_and(|m| !m.is_owned()) {
                    return Err(Error::Lost.into());
                }
                scope
                    .stage_received(&shard.source, tenant, envelope, &[delivery])
                    .await?
                    .pop()
                    .ok_or(Error::Invalid("missing inbox job"))?
            }
        };
        scope.commit(now).await?;
        Ok(job)
    }

    /// Recovers expired claims and runs at most one durable job independently
    /// of broker availability. A false result is not an ownership signal.
    pub async fn dispatch(&mut self, release_limit: u32) -> Result<bool, raddle_postgres::Error> {
        self.inbox
            .poll_assigned(&self.cluster, &self.lease, release_limit)
            .await
    }
}

impl Shard {
    /// Exact subject, without wildcard tokens.
    pub fn subject(&self) -> &str {
        &self.subject
    }
    /// Expected stream and stream-local durable name.
    pub fn stream(&self) -> &str {
        &self.stream
    }
    /// Register the worker and exclusive inbox agent under this destination.
    pub fn destination(&self) -> &str {
        &self.destination
    }

    fn config(&self) -> StreamConfig {
        StreamConfig {
            name: self.stream.clone(),
            subjects: vec![self.subject.clone()],
            retention: RetentionPolicy::WorkQueue,
            max_messages: -1,
            max_bytes: -1,
            max_messages_per_subject: -1,
            metadata: [("raddle.shards.v1".into(), self.topology.clone())].into(),
            ..Default::default()
        }
    }

    fn consumer(&self) -> ConsumerConfig {
        ConsumerConfig {
            durable_name: Some(self.stream.clone()),
            filter_subject: self.subject.clone(),
            deliver_policy: DeliverPolicy::All,
            ack_policy: AckPolicy::Explicit,
            ack_wait: Duration::from_secs(30),
            max_ack_pending: 1,
            max_deliver: -1,
            ..Default::default()
        }
    }
}

/// A scoped, send-only JetStream route. A PubAck confirms broker custody only.
pub struct Publisher {
    broker: JetStream,
    shards: Shards,
}

impl Publisher {
    fn prepare(&self, envelope: &Envelope) -> Result<(&Shard, PublishMessage), TransportError> {
        let slot = self.shards.slot(envelope).map_err(publication_error)?;
        let shard = &self.shards.bindings[slot];
        let message = self
            .broker
            .prepare_subject(
                &shard.subject,
                envelope,
                PublishOptions {
                    expected_stream: Some(shard.stream.clone()),
                    ..Default::default()
                },
            )
            .map_err(publication_error)?;
        Ok((shard, message))
    }
}

impl Transport for Publisher {
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        if destination != self.shards.slots.domain() || tenant != Some(&self.shards.source.tenant) {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    fn preflight_dispatch(
        &self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        if destination != self.shards.slots.domain() {
            return Err(TransportError::Rejected);
        }
        self.prepare(envelope).map(|_| ())
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.preflight_publish(destination, tenant)?;
        let (shard, message) = self.prepare(envelope)?;
        let receipt = self
            .broker
            .publish_message(&shard.subject, message)
            .await
            .map_err(publication_error)?;
        if receipt.stream != shard.stream {
            return Err(TransportError::Transient);
        }
        Ok(())
    }
}
