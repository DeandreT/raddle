//! Assigned RabbitMQ intake into an exclusive PostgreSQL inbox.

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::wire::Envelope;
use raddle_host::{PostgresAgentListener, ServiceFailure};
use raddle_postgres::{
    Delivery, DeliveryKind, ExclusiveInbox, Store, Worker,
    cluster::{Cluster, ClusterError, Lease},
};
use raddle_rabbitmq::{Connection, NativeAckShards, Receiver};
use tokio::sync::watch;
use uuid::Uuid;

use crate::TrustedOrigin;

/// One trusted numbered RabbitMQ queue and its `global-` inbox.
/// Use the same configuration for local publication and broker intake.
#[derive(Clone)]
pub struct RabbitCompanion {
    shards: NativeAckShards,
    index: usize,
    origin: TrustedOrigin,
    destination: String,
    verify: Arc<dyn Fn(&Envelope) -> bool + Send + Sync>,
}

/// The assigned receiver could not be attached.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RabbitCompanionError {
    /// Broker session, queue or delivery failure.
    #[error(transparent)]
    Broker(#[from] raddle_rabbitmq::Error),
    /// Invalid binding, lost authority or durable storage failure.
    #[error(transparent)]
    Store(#[from] raddle_postgres::Error),
}

impl RabbitCompanion {
    /// Bind a zero-based slot. Supply the tenant and stable source from trusted
    /// configuration. `verify` must authorize the producer, contract and group.
    pub fn new(
        shards: NativeAckShards,
        index: usize,
        origin: TrustedOrigin,
        verify: impl Fn(&Envelope) -> bool + Send + Sync + 'static,
    ) -> Result<Self, raddle_postgres::Error> {
        let queue = shards
            .queue_names()
            .get(index)
            .ok_or(raddle_postgres::Error::Invalid("unknown RabbitMQ shard"))?;
        let destination = format!("global-{queue}");
        ExclusiveInbox::agent_name(&destination)?;
        if origin.tenant().contains('\0') || origin.source().contains('\0') {
            return Err(raddle_postgres::Error::Invalid("invalid RabbitMQ origin"));
        }
        Ok(Self {
            shards,
            index,
            origin,
            destination,
            verify: Arc::new(verify),
        })
    }

    /// Use this destination for both `AgentSpec::exclusive_inbox` and the worker.
    pub fn destination(&self) -> &str {
        &self.destination
    }

    /// Validate an original before choosing the owner shortcut or broker route.
    pub fn accepts(&self, envelope: &Envelope) -> bool {
        envelope.validate(Default::default()).is_ok()
            && envelope.require_plaintext().is_ok()
            && envelope
                .dispatch()
                .filter(|d| d.is_resolved())
                .and_then(|d| d.group())
                .is_some_and(|group| {
                    self.shards.slot_for(self.origin.tenant(), group, envelope) == self.index
                })
            && (self.verify)(envelope)
    }

    /// Commit one original under the exact local assignment. Equivalent broker
    /// redelivery returns the same job. Never republish on an uncertain commit.
    pub async fn admit_local(
        &self,
        store: &Store,
        cluster: &Cluster,
        lease: &Lease,
        envelope: &Envelope,
    ) -> Result<Uuid, raddle_postgres::Error> {
        if !self.accepts(envelope) {
            return Err(raddle_postgres::Error::Invalid(
                "untrusted or misrouted RabbitMQ delivery",
            ));
        }
        let now = Utc::now();
        let mut delivery = Delivery::new(DeliveryKind::ExclusiveInbox, &self.destination, now);
        delivery.partition_key = Some(self.destination.clone());
        let mut scope = store.begin().await?;
        let staged = scope
            .stage_received_exclusive(
                self.origin.source(),
                self.origin.tenant(),
                envelope,
                &delivery,
                (cluster, lease),
                None,
            )
            .await;
        if matches!(staged, Err(raddle_postgres::Error::Capacity)) {
            // Release the assignment fence before polling for room.
            scope.rollback().await?;
            return staged;
        }
        let job = staged?;
        scope.commit(now).await?;
        Ok(job)
    }

    /// Call in `Host::postgres_startable_listener` with its issued lease.
    /// Use a dedicated unprefixed connection, a single-active queue, and the
    /// same database and schema for the store, worker and cluster.
    pub async fn listen(
        self,
        connection: &Connection,
        store: Store,
        worker: Worker,
        cluster: Cluster,
        lease: Lease,
    ) -> Result<impl PostgresAgentListener + use<>, RabbitCompanionError> {
        let inbox = worker.into_exclusive_inbox(self.origin.tenant(), &self.destination)?;
        let mut scope = store.begin().await?;
        scope
            .enforce_exclusive_admission(&cluster, &lease, &self.destination)
            .await
            .map_err(raddle_postgres::Error::from)?;
        scope.rollback().await?;
        let receiver = self.shards.receiver(connection, self.index).await?;
        if receiver.health().name != self.shards.queue_names()[self.index] {
            receiver.close().await?;
            return Err(raddle_rabbitmq::Error::Invalid("unexpected RabbitMQ queue prefix").into());
        }
        Ok(Listener {
            binding: self,
            receiver,
            store,
            inbox,
            cluster,
            lease,
        })
    }
}

struct Listener {
    binding: RabbitCompanion,
    receiver: Receiver,
    store: Store,
    inbox: ExclusiveInbox,
    cluster: Cluster,
    lease: Lease,
}

impl Listener {
    async fn poll(&mut self) -> Result<bool, ServiceFailure> {
        self.inbox
            .poll_assigned(&self.cluster, &self.lease, 8)
            .await
            .map_err(|_| ServiceFailure::Transient)
    }
}

impl PostgresAgentListener for Listener {
    async fn run(&mut self, mut stopping: watch::Receiver<bool>) -> Result<(), ServiceFailure> {
        self.inbox.wait_on_assignment_contention(stopping.clone());
        while !*stopping.borrow() {
            // Join each transaction before observing stop. A broker session
            // ending cannot release a running SQL callback to another owner.
            let progressed = self.poll().await?;
            let wait = Duration::from_millis(if progressed { 1 } else { 100 });
            let next = tokio::select! {
                biased;
                _ = stopping.wait_for(|stop| *stop) => break,
                received = self.receiver.receive(wait) => received,
            };
            let Some(mut held) = next.map_err(|_| ServiceFailure::Transient)? else {
                continue;
            };
            let envelope = held.decode().map_err(|_| ServiceFailure::Permanent)?;
            loop {
                if *stopping.borrow() {
                    return Ok(());
                }
                match self
                    .binding
                    .admit_local(&self.store, &self.cluster, &self.lease, &envelope)
                    .await
                {
                    Ok(_) => break,
                    // A full tenant may need this listener to complete an older
                    // job. Keep the delivery unsettled while making room.
                    Err(raddle_postgres::Error::Capacity) => {
                        if *stopping.borrow() {
                            return Ok(());
                        }
                        if self.poll().await? {
                            continue;
                        }
                    }
                    // NOWAIT contention with another short cluster operation.
                    // The failed transaction rolled back; keep the same delivery.
                    Err(raddle_postgres::Error::Cluster(ClusterError::Database(
                        sqlx::Error::Database(e),
                    ))) if e.code().as_deref() == Some("55P03") => {}
                    Err(_) => return Err(ServiceFailure::Permanent),
                }
                tokio::select! {
                    biased;
                    _ = stopping.wait_for(|stop| *stop) => return Ok(()),
                    _ = tokio::time::sleep(Duration::from_millis(25)) => {}
                }
            }
            held.complete()
                .await
                .map_err(|_| ServiceFailure::Transient)?;
        }
        Ok(())
    }

    async fn withdraw(self) -> Result<(), ServiceFailure> {
        self.receiver
            .close()
            .await
            .map_err(|_| ServiceFailure::Permanent)
    }
}
