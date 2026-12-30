//! Redis Streams slots with assigned PostgreSQL companions.

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{
    sequencing::SlotSet,
    transport::{Transport, TransportError},
    wire::{Envelope, WireMessage},
};
use raddle_postgres::{
    Delivery, DeliveryKind, ExclusiveInbox, Store, Worker,
    cluster::{Cluster, Lease},
};
use redis::aio::ConnectionLike;
use uuid::Uuid;

use crate::{Broker, Error, GroupStart, Ownership, Receiver, Route, Source};

/// One consumer group per numbered stream, shared by successive owners.
pub const GROUP: &str = "wolverine";

/// One configured tenant and contract. The source endpoint is the base alias.
#[derive(Clone)]
pub struct Streams {
    source: Source,
    slots: Arc<SlotSet>,
    bindings: Arc<[Binding]>,
    validate: fn(&Envelope) -> Result<(), Error>,
}

/// Zero-based slot `i` uses numbered stream `<base>{i+1}`.
pub struct Binding {
    stream: String,
    destination: String,
    source: String,
}

impl Binding {
    /// Physical Redis key and frozen route alias.
    pub fn stream(&self) -> &str {
        &self.stream
    }
    /// Exclusive inbox destination, also used for the cluster agent spec.
    pub fn destination(&self) -> &str {
        &self.destination
    }
}

impl Streams {
    /// Builds a topology for canonical plaintext envelopes with resolved groups.
    pub fn new<M: WireMessage>(source: Source, count: usize) -> Result<Self, Error> {
        source.validate()?;
        let slots = SlotSet::new(&source.endpoint, count).map_err(Error::Invalid)?;
        let bindings = (1..=count)
            .map(|n| {
                let stream = format!("{}{n}", source.endpoint);
                crate::config::name(&stream)?;
                let destination = format!("global-{stream}");
                ExclusiveInbox::agent_name(&destination)
                    .map_err(|_| Error::Invalid("shard destination"))?;
                let origin = format!("redis.{}.{}.{stream}", source.client.len(), source.client);
                if origin.len() > 128 {
                    return Err(Error::Invalid("shard source"));
                }
                Ok(Binding {
                    stream,
                    destination,
                    source: origin,
                })
            })
            .collect::<Result<Arc<[_]>, Error>>()?;
        Ok(Self {
            source,
            slots,
            bindings,
            validate: |e| {
                e.decode::<M>()
                    .map(|_| ())
                    .map_err(|_| Error::Invalid("shard contract"))
            },
        })
    }

    /// Bindings in stable slot order.
    pub fn bindings(&self) -> &[Binding] {
        &self.bindings
    }

    /// Supply these exact routes to a dedicated database-zero broker.
    pub fn routes(&self) -> Vec<Route> {
        self.bindings
            .iter()
            .map(|b| Route {
                alias: b.stream.clone(),
                stream: b.stream.clone(),
            })
            .collect()
    }

    fn check(&self, broker: &Broker) -> Result<(), Error> {
        if broker.connection.get_db() != 0
            || broker.routes.len() != self.slots.len()
            || self
                .bindings
                .iter()
                .any(|b| broker.routes.get(&b.stream) != Some(&b.stream))
        {
            return Err(Error::Invalid("shard database or routes"));
        }
        Ok(())
    }

    /// The logical group selects the stream. The native partition key is retained.
    pub fn slot(&self, envelope: &Envelope) -> Result<usize, Error> {
        envelope
            .require_plaintext()
            .map_err(|_| Error::Unsupported)?;
        let group = envelope
            .dispatch()
            .filter(|d| d.is_resolved())
            .and_then(|d| d.group())
            .ok_or(Error::Unsupported)?;
        (self.validate)(envelope)?;
        Ok(self
            .slots
            .slot(&self.source.tenant, Some(group), envelope.id()))
    }

    /// Send-only route. Does not create or advance any consumer group.
    pub fn publisher(&self, broker: Broker) -> Result<Publisher, Error> {
        self.check(&broker)?;
        Ok(Publisher {
            streams: self.clone(),
            broker,
        })
    }

    /// Open the group's dedicated reader. Start position affects creation only.
    /// Assignment, renewal and joining in-flight calls belong to the caller.
    pub async fn listen(
        &self,
        broker: &Broker,
        index: usize,
        ownership: Ownership,
        start: GroupStart,
        assignment: Assignment,
    ) -> Result<Listener, ShardError> {
        self.check(broker)?;
        let binding = self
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
            != ExclusiveInbox::agent_name(&binding.destination)
                .map_err(raddle_postgres::Error::from)?
        {
            return Err(Error::Invalid("wrong shard assignment").into());
        }
        let inbox = worker.into_exclusive_inbox(&self.source.tenant, &binding.destination)?;
        check_assignment(&store, &cluster, &lease, &binding.destination).await?;
        let receiver = broker
            .receiver(
                &binding.stream,
                GROUP,
                self.source.clone(),
                ownership,
                start,
            )
            .await?;
        Ok(Listener {
            streams: self.clone(),
            index,
            receiver,
            store,
            inbox,
            cluster,
            lease,
        })
    }
}

/// Scoped XADD route for one configured topology.
pub struct Publisher {
    streams: Streams,
    broker: Broker,
}

impl Transport for Publisher {
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        if destination != self.streams.slots.domain() || tenant != Some(&self.streams.source.tenant)
        {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    fn preflight_dispatch(
        &self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        if destination != self.streams.slots.domain() || self.streams.slot(envelope).is_err() {
            return Err(TransportError::Rejected);
        }
        // Match Broker::send before any sibling takes custody. Validation
        // measures the canonical encoding, including dispatch and headers.
        envelope
            .validate(self.broker.config.envelope)
            .map_err(|_| TransportError::Rejected)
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
        let i = self
            .streams
            .slot(envelope)
            .map_err(|_| TransportError::Rejected)?;
        self.broker
            .publish(&self.streams.bindings[i].stream, envelope)
            .await
    }
}

/// Host-issued ownership and matching application database.
pub struct Assignment {
    /// Migrated store used for intake.
    pub store: Store,
    /// Handler registry for the companion in the same database and schema.
    pub worker: Worker,
    /// Issuer of the current assignment.
    pub cluster: Cluster,
    /// Exact companion lease.
    pub lease: Lease,
}

/// Redis settlement can fail after the job has committed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShardError {
    /// Invalid binding, lost pending generation or uncertain broker operation.
    #[error(transparent)]
    Broker(#[from] Error),
    /// Admission or assignment failure.
    #[error(transparent)]
    Store(#[from] raddle_postgres::Error),
}

/// Identity of a confirmed settlement, independent of handler completion.
#[derive(Debug)]
pub struct Settlement {
    /// Original Redis stream entry ID.
    pub entry: String,
    /// Pending generation at settlement.
    pub attempt: usize,
    /// Durable inbox job, shared by equivalent retries and local admissions.
    pub job: Uuid,
}

/// One assigned receiver. Poll serially; never await admission from its handler.
pub struct Listener {
    streams: Streams,
    index: usize,
    receiver: Receiver,
    store: Store,
    inbox: ExclusiveInbox,
    cluster: Cluster,
    lease: Lease,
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
    /// Read or reclaim one entry. There is no SQL transaction across Redis I/O.
    /// The assignment is checked again when taking custody, before fenced XACK.
    pub async fn intake(
        &mut self,
        wait: Duration,
        reclaim_after: Duration,
    ) -> Result<Option<Settlement>, ShardError> {
        check_assignment(
            &self.store,
            &self.cluster,
            &self.lease,
            &self.streams.bindings[self.index].destination,
        )
        .await?;
        let Some(mut message) = self.receiver.receive(1, wait, reclaim_after).await?.pop() else {
            return Ok(None);
        };
        let envelope = message
            .decode()
            .map_err(|_| Error::Invalid("shard envelope"))?;
        let job = self.admit_local(&envelope).await?;
        message.complete().await?;
        Ok(Some(Settlement {
            entry: message.id().into(),
            attempt: message.attempt(),
            job,
        }))
    }

    /// Commit the original directly on its assigned slot. Does not publish on
    /// failure. A commit error may be uncertain; reconcile by original identity.
    pub async fn admit_local(&mut self, envelope: &Envelope) -> Result<Uuid, ShardError> {
        if self.streams.slot(envelope)? != self.index {
            return Err(Error::Invalid("misrouted group").into());
        }
        let binding = &self.streams.bindings[self.index];
        let now = Utc::now();
        let mut delivery = Delivery::new(DeliveryKind::ExclusiveInbox, &binding.destination, now);
        delivery.partition_key = Some(binding.destination.clone());
        let mut scope = self.store.begin().await?;
        let id = scope
            .stage_received_exclusive(
                &binding.source,
                &self.streams.source.tenant,
                envelope,
                &delivery,
                (&self.cluster, &self.lease),
                None,
            )
            .await?;
        scope.commit(now).await?;
        Ok(id)
    }

    /// Recover expired claims and process one dormant job. False can mean
    /// busy, latched or empty; it does not confirm an assignment.
    pub async fn dispatch(&mut self, release_limit: u32) -> Result<bool, raddle_postgres::Error> {
        self.inbox
            .poll_assigned(&self.cluster, &self.lease, release_limit)
            .await
    }
}
