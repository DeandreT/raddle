use chrono::{DateTime, Utc};
use raddle::{
    SubscriptionName,
    wire::{Envelope, EnvelopeLimits},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{Batch, Error, Item, Key, Partition, Store};

/// Inbox deduplication rule; changing it does not move existing items.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Identity {
    /// Same ID at any destination shares one logical partition and item key.
    #[default]
    IdOnly,
    /// Same ID may be admitted independently at different destinations.
    IdAndDestination,
}

/// Explicit placement for string-keyed saga state.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SagaPlacement {
    /// Stores saga documents with no partition key (legacy undefined partition).
    #[default]
    LegacyUndefined,
    /// Assigns each tenant and saga ID its own logical partition.
    PerIdentity,
}

/// Application-authorized tenant access in a selected container.
pub struct Tenant {
    store: Store,
    tenant: String,
    identity: Identity,
    sagas: SagaPlacement,
}

/// A direction of persisted message custody.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Lane {
    /// An incoming envelope for handling.
    Incoming,
    /// An outgoing envelope awaiting external confirmation.
    Outgoing,
}

/// Current message custody state.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum State {
    /// Pending, eligible once its due time has passed.
    Pending,
    /// Handled or confirmed, with a retained deduplication record.
    Handled,
    /// Dead and retained for explicit replay.
    Dead,
}

/// A conditional transition of an exact observed message.
pub enum Settlement {
    /// Mark successful handling or confirmed outward publication.
    Handled,
    /// Schedule a failed attempt at a later time.
    Retry(DateTime<Utc>),
    /// Stop attempts and retain custody in the dead-letter state.
    Dead,
    /// Return dead work to pending without changing its identity or bytes.
    Replay(DateTime<Utc>),
}

/// An immutable native envelope with conditional custody metadata.
#[derive(Clone, Serialize, Deserialize)]
pub struct Delivery {
    scope: String,
    bytes: String,
    lane: Lane,
    destination: String,
    state: State,
    due: DateTime<Utc>,
    due_ms: i64,
    failures: u32,
}

/// One bounded page of deliveries for a trusted tenant and configured route.
pub struct DuePage {
    /// The due items, each retaining its actual physical address and ETag.
    pub items: Vec<Item<Delivery>>,
    /// Opaque continuation for the same tenant, route, cutoff and partition scope.
    /// An empty page may still have a continuation.
    pub continuation: Option<String>,
}

impl Delivery {
    /// Decodes the original immutable envelope subject to the native limits.
    pub fn envelope(&self) -> Result<Envelope, Error> {
        Envelope::from_slice(self.bytes.as_bytes(), EnvelopeLimits::default())
            .map_err(|_| Error::Content)
    }

    /// The original delivery route.
    pub fn destination(&self) -> &str {
        &self.destination
    }

    /// Pending, handled or dead state.
    pub fn state(&self) -> State {
        self.state
    }

    /// Earliest time for an ordinary transition.
    pub fn due_at(&self) -> DateTime<Utc> {
        self.due
    }

    /// Number of persisted failures.
    pub fn failures(&self) -> u32 {
        self.failures
    }
}

impl Tenant {
    /// Selects one trusted tenant and explicit partition policies. No wire header
    /// is consulted, and no documents are moved or provisioned here.
    pub fn new(
        store: Store,
        tenant: &str,
        identity: Identity,
        sagas: SagaPlacement,
    ) -> Result<Self, Error> {
        if !valid(tenant) {
            return Err(Error::Invalid);
        }
        Ok(Self {
            store,
            tenant: tenant.into(),
            identity,
            sagas,
        })
    }

    /// Returns the key and partition required for an inbox or outgoing operation.
    pub fn delivery_key(
        &self,
        lane: Lane,
        destination: &SubscriptionName,
        id: Uuid,
    ) -> Result<Key, Error> {
        self.key_for_mode(lane, destination, id, self.identity)
    }

    /// Returns the saga's exact current key and logical partition.
    pub fn saga_key(&self, collection: &SubscriptionName, id: &str) -> Result<Key, Error> {
        if !valid(id) {
            return Err(Error::Invalid);
        }
        let id = format!("saga-{}", digest(&[&self.tenant, collection.as_str(), id]));
        let partition = match self.sagas {
            SagaPlacement::LegacyUndefined => Partition::Undefined,
            SagaPlacement::PerIdentity => Partition::Named(id.clone()),
        };
        Key::new(&id, partition)
    }

    /// Opens a batch pinned to one key's logical partition.
    pub fn batch_for(&self, key: &Key) -> Result<Batch, Error> {
        self.store.batch(key.partition().clone())
    }

    /// Stages immutable admission. Mixed application and custody writes are valid
    /// only when their physical partition is the same.
    pub fn admit(
        &self,
        batch: &mut Batch,
        lane: Lane,
        destination: &SubscriptionName,
        envelope: &Envelope,
        due: DateTime<Utc>,
    ) -> Result<(), Error> {
        batch.require_store(&self.store)?;
        let key = self.delivery_key(lane, destination, envelope.id())?;
        let bytes = String::from_utf8(envelope.to_vec().map_err(|_| Error::Content)?)
            .map_err(|_| Error::Content)?;
        batch.create(
            &key,
            &Delivery {
                scope: digest(&[&self.tenant]),
                bytes,
                lane,
                destination: destination.as_str().into(),
                state: State::Pending,
                due,
                due_ms: due.timestamp_millis(),
                failures: 0,
            },
        )
    }

    /// Reads a delivery from the active policy's partition.
    pub async fn load_delivery(
        &self,
        lane: Lane,
        destination: &SubscriptionName,
        id: Uuid,
    ) -> Result<Option<Item<Delivery>>, Error> {
        self.read_delivery(self.delivery_key(lane, destination, id)?, id)
            .await
    }

    /// Reads a retained inbox item in its old destination partition. A duplicate
    /// in the current partition does not make this legacy item disappear.
    pub async fn load_legacy_incoming(
        &self,
        destination: &SubscriptionName,
        id: Uuid,
    ) -> Result<Option<Item<Delivery>>, Error> {
        let key = self.key_for_mode(Lane::Incoming, destination, id, Identity::IdAndDestination)?;
        self.read_delivery(key, id).await
    }

    /// Reads a bounded native query page. With no partition, the service may
    /// cross physical partitions for discovery only; each settlement retains
    /// its original partition. No persistent snapshot or global order is implied.
    pub async fn due_deliveries(
        &self,
        lane: Lane,
        destination: &SubscriptionName,
        cutoff: DateTime<Utc>,
        partition: Option<&Partition>,
        limit: usize,
        continuation: Option<&str>,
    ) -> Result<DuePage, Error> {
        if !(1..=64).contains(&limit) {
            return Err(Error::Invalid);
        }
        let scope = digest(&[&self.tenant]);
        let (found, continuation): (Vec<Item<Delivery>>, _) = self
            .store
            .query(
                "SELECT * FROM c WHERE c.value.scope = @scope AND c.value.lane = @lane
               AND c.value.destination = @route AND c.value.state = 'Pending'
               AND c.value.due_ms <= @cutoff",
                json!([
                    {"name": "@scope", "value": scope},
                    {"name": "@lane", "value": lane},
                    {"name": "@route", "value": destination.as_str()},
                    {"name": "@cutoff", "value": cutoff.timestamp_millis()},
                ]),
                partition,
                limit,
                continuation,
            )
            .await?;
        let mut items = Vec::with_capacity(found.len());
        for item in found {
            let body = item.value();
            let id = body.envelope()?.id();
            if body.scope != scope
                || body.lane != lane
                || body.state != State::Pending
                || body.destination() != destination.as_str()
                || body.due_ms != body.due.timestamp_millis()
                || partition.is_some_and(|partition| item.key().partition() != partition)
                || !self.matches_delivery(item.key(), lane, destination, id)?
            {
                return Err(Error::Content);
            }
            if body.due <= cutoff {
                items.push(item);
            }
        }
        Ok(DuePage {
            items,
            continuation,
        })
    }

    /// Stages settlement, including for an explicitly loaded legacy item. The
    /// same batch can retain a document write only in the item's exact partition.
    pub fn settle(
        &self,
        batch: &mut Batch,
        item: &Item<Delivery>,
        now: DateTime<Utc>,
        action: Settlement,
    ) -> Result<(), Error> {
        batch.require_store(&self.store)?;
        let original = item.value();
        let id = original.envelope()?.id();
        let destination =
            SubscriptionName::try_new(&original.destination).map_err(|_| Error::Content)?;
        if original.scope != digest(&[&self.tenant])
            || !self.matches_delivery(item.key(), original.lane, &destination, id)?
        {
            return Err(Error::Invalid);
        }
        let mut next = original.clone();
        match (next.state, action) {
            (State::Dead, Settlement::Replay(due)) => {
                next.state = State::Pending;
                next.due = due;
                next.due_ms = due.timestamp_millis();
            }
            (State::Pending, Settlement::Handled) if next.due <= now => next.state = State::Handled,
            (State::Pending, Settlement::Dead) if next.due <= now => {
                next.state = State::Dead;
                next.failures = next.failures.saturating_add(1);
            }
            (State::Pending, Settlement::Retry(due)) if next.due <= now => {
                next.due = due;
                next.due_ms = due.timestamp_millis();
                next.failures = next.failures.saturating_add(1);
            }
            _ => return Err(Error::Ineligible),
        }
        batch.replace(item, &next)
    }

    /// Loads a typed saga at the configured placement.
    pub async fn load_saga<T: DeserializeOwned>(
        &self,
        collection: &SubscriptionName,
        id: &str,
    ) -> Result<Option<Item<T>>, Error> {
        self.store.load(&self.saga_key(collection, id)?).await
    }

    /// Stages saga creation without ever overwriting an existing identity.
    pub fn start_saga<T: Serialize>(
        &self,
        batch: &mut Batch,
        collection: &SubscriptionName,
        id: &str,
        value: &T,
    ) -> Result<(), Error> {
        batch.require_store(&self.store)?;
        batch.create(&self.saga_key(collection, id)?, value)
    }

    /// Stages an ETag-fenced update for the original tenant and saga.
    pub fn update_saga<T: Serialize>(
        &self,
        batch: &mut Batch,
        collection: &SubscriptionName,
        id: &str,
        item: &Item<T>,
        value: &T,
    ) -> Result<(), Error> {
        batch.require_store(&self.store)?;
        if self.saga_key(collection, id)? != *item.key() {
            return Err(Error::Invalid);
        }
        batch.replace(item, value)
    }

    /// Stages an ETag-fenced completion for the original tenant and saga.
    pub fn complete_saga<T>(
        &self,
        batch: &mut Batch,
        collection: &SubscriptionName,
        id: &str,
        item: &Item<T>,
    ) -> Result<(), Error> {
        batch.require_store(&self.store)?;
        if self.saga_key(collection, id)? != *item.key() {
            return Err(Error::Invalid);
        }
        batch.delete(item)
    }

    async fn read_delivery(&self, key: Key, id: Uuid) -> Result<Option<Item<Delivery>>, Error> {
        let item: Option<Item<Delivery>> = self.store.load(&key).await?;
        if let Some(item) = &item {
            let delivery = item.value();
            let original = delivery.envelope()?;
            let destination =
                SubscriptionName::try_new(&delivery.destination).map_err(|_| Error::Content)?;
            if original.id() != id
                || delivery.scope != digest(&[&self.tenant])
                || delivery.due_ms != delivery.due.timestamp_millis()
                || !self.matches_delivery(&key, delivery.lane, &destination, id)?
            {
                return Err(Error::Content);
            }
        }
        Ok(item)
    }

    fn matches_delivery(
        &self,
        key: &Key,
        lane: Lane,
        destination: &SubscriptionName,
        id: Uuid,
    ) -> Result<bool, Error> {
        Ok(self.delivery_key(lane, destination, id)? == *key
            || self.key_for_mode(lane, destination, id, Identity::IdAndDestination)? == *key)
    }

    fn key_for_mode(
        &self,
        lane: Lane,
        destination: &SubscriptionName,
        id: Uuid,
        mode: Identity,
    ) -> Result<Key, Error> {
        if id.is_nil() {
            return Err(Error::Invalid);
        }
        let id = id.to_string();
        let partition = match (lane, mode) {
            (Lane::Incoming, Identity::IdOnly) => format!("i-{}", digest(&[&self.tenant, &id])),
            (Lane::Incoming, _) => format!("d-{}", digest(&[&self.tenant, destination.as_str()])),
            (Lane::Outgoing, _) => format!("o-{}", digest(&[&self.tenant, destination.as_str()])),
        };
        Key::new(&id, Partition::Named(partition))
    }
}

fn valid(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)
}

fn digest(parts: &[&str]) -> String {
    let mut digest = Sha256::new();
    for part in parts {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    format!("{:x}", digest.finalize())
}
