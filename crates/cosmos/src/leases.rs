use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{Error, Item, Key, Partition, Store};

const LEASE_TIME: TimeDelta = TimeDelta::minutes(5);

/// Observed ownership of one container-local lock document.
///
/// Coordinate clocks across hosts. This lease only fences Cosmos lock
/// mutations; work in other partitions or external systems needs its own fence.
pub struct Lease {
    store: Store,
    key: Key,
    value: Lock,
}

#[derive(Serialize, Deserialize)]
struct Lock {
    owner: Uuid,
    expires: DateTime<Utc>,
}

impl Store {
    /// Acquires a container-local lock for five minutes, returning `None` if
    /// a live owner or a competing conditional write won. An expired owner
    /// can be replaced without deleting the lock document first.
    pub async fn try_lock(&self, name: &str, now: DateTime<Utc>) -> Result<Option<Lease>, Error> {
        if name.is_empty() || name.len() > 128 || name.chars().any(char::is_control) {
            return Err(Error::Invalid);
        }
        let id = format!("raddle-lock-{:x}", Sha256::digest(name.as_bytes()));
        let key = Key::new(&id, Partition::Named(id.clone()))?;
        let current = self.load::<Lock>(&key).await?;
        if current
            .as_ref()
            .is_some_and(|item| item.value().expires > now)
        {
            return Ok(None);
        }
        let value = Lock {
            owner: Uuid::new_v4(),
            expires: now.checked_add_signed(LEASE_TIME).ok_or(Error::Invalid)?,
        };
        let mut batch = self.batch(key.partition().clone())?;
        match current {
            Some(item) => batch.replace(&item, &value)?,
            None => batch.create(&key, &value)?,
        }
        match batch.commit().await {
            Ok(()) => Ok(Some(Lease {
                store: self.clone(),
                key,
                value,
            })),
            Err(Error::Conflict) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl Lease {
    /// Unique identifier of this particular acquisition; it is not an ordered counter.
    pub fn owner(&self) -> Uuid {
        self.value.owner
    }

    /// The last confirmed lease deadline.
    pub fn expires_at(&self) -> DateTime<Utc> {
        self.value.expires
    }

    /// Renews ownership only if the current lock still belongs to this lease
    /// and has not expired. A losing update never extends a successor lease.
    pub async fn renew(&mut self, now: DateTime<Utc>) -> Result<(), Error> {
        let current = self.current(now).await?;
        let renew_until = now.checked_add_signed(LEASE_TIME).ok_or(Error::Invalid)?;
        if renew_until <= current.value().expires {
            self.value.expires = current.value().expires;
            return Ok(());
        }
        let next = Lock {
            owner: self.value.owner,
            expires: renew_until,
        };
        let mut batch = self.store.batch(self.key.partition().clone())?;
        batch.replace(&current, &next)?;
        batch.commit().await?;
        self.value = next;
        Ok(())
    }

    /// Releases this exact live acquisition. A stale or expired owner cannot
    /// delete a successor.
    pub async fn release(self, now: DateTime<Utc>) -> Result<(), Error> {
        let current = self.current(now).await?;
        let mut batch = self.store.batch(self.key.partition().clone())?;
        batch.delete(&current)?;
        batch.commit().await
    }

    async fn current(&self, now: DateTime<Utc>) -> Result<Item<Lock>, Error> {
        let current = self
            .store
            .load::<Lock>(&self.key)
            .await?
            .ok_or(Error::Conflict)?;
        if current.value().owner != self.value.owner || current.value().expires <= now {
            return Err(Error::Conflict);
        }
        Ok(current)
    }
}
