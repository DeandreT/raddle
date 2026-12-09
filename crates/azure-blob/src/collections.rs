use std::sync::Arc;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use raddle::SubscriptionName;
use serde::{Serialize, de::DeserializeOwned};

use crate::{Condition, Container, Error, Revision};

/// Immediately persisted typed documents in one configured collection.
pub struct Documents<T>(Mapping<T>);

/// Optimistically concurrent saga state in one configured collection.
pub struct Sagas<T> {
    mapping: Mapping<T>,
    binding: Arc<()>,
}

/// A saga revision bound to its original collection, tenant and identity.
pub struct Saga<T> {
    binding: Arc<()>,
    key: String,
    identity: String,
    revision: Revision,
    state: T,
}

impl<T> Saga<T> {
    /// Reads this revision's state.
    pub fn state(&self) -> &T {
        &self.state
    }

    /// Changes the pending state; an update still checks the original ETag.
    pub fn state_mut(&mut self) -> &mut T {
        &mut self.state
    }
}

struct Mapping<T> {
    container: Container,
    name: SubscriptionName,
    identity: fn(&T) -> &str,
    kind: &'static str,
}

impl<T> Mapping<T> {
    fn key(&self, tenant: &str, id: &str) -> Result<String, Error> {
        for selector in [tenant, id] {
            if selector.is_empty() || selector.len() > 128 || selector.chars().any(char::is_control)
            {
                return Err(Error::Invalid);
            }
        }
        Ok(format!(
            "{}/{}/{}/{}.json",
            self.kind,
            URL_SAFE_NO_PAD.encode(self.name.as_str()),
            URL_SAFE_NO_PAD.encode(tenant),
            URL_SAFE_NO_PAD.encode(id)
        ))
    }
}

impl<T: Serialize + DeserializeOwned> Documents<T> {
    /// Chooses the stable collection and application identity selector.
    pub fn new(container: Container, name: SubscriptionName, identity: fn(&T) -> &str) -> Self {
        Self(Mapping {
            container,
            name,
            identity,
            kind: "documents",
        })
    }

    /// Reads one independently authorized tenant's document.
    pub async fn load(&self, tenant: &str, id: &str) -> Result<Option<T>, Error> {
        let key = self.0.key(tenant, id)?;
        self.0
            .container
            .get(&key)
            .await?
            .map(|blob| serde_json::from_slice(&blob.bytes).map_err(|_| Error::Content))
            .transpose()
    }

    /// Stores an object immediately, replacing any prior document of this identity.
    pub async fn store(&self, tenant: &str, document: &T) -> Result<(), Error> {
        let key = self.0.key(tenant, (self.0.identity)(document))?;
        let bytes = serde_json::to_vec(document).map_err(|_| Error::Content)?;
        self.0
            .container
            .put(&key, &bytes, "application/json", Condition::Any)
            .await?;
        Ok(())
    }

    /// Deletes a document if it exists in the selected tenant.
    pub async fn delete(&self, tenant: &str, id: &str) -> Result<bool, Error> {
        self.0
            .container
            .delete(&self.0.key(tenant, id)?, None)
            .await
    }
}

impl<T: Serialize + DeserializeOwned> Sagas<T> {
    /// Chooses the stable saga collection and application identity selector.
    pub fn new(container: Container, name: SubscriptionName, identity: fn(&T) -> &str) -> Self {
        Self {
            mapping: Mapping {
                container,
                name,
                identity,
                kind: "sagas",
            },
            binding: Arc::new(()),
        }
    }

    /// Loads prior state and its exact ETag in the authorized scope.
    pub async fn load(&self, tenant: &str, id: &str) -> Result<Option<Saga<T>>, Error> {
        let key = self.mapping.key(tenant, id)?;
        let Some(blob) = self.mapping.container.get(&key).await? else {
            return Ok(None);
        };
        let state = serde_json::from_slice(&blob.bytes).map_err(|_| Error::Content)?;
        if (self.mapping.identity)(&state) != id {
            return Err(Error::Content);
        }
        Ok(Some(self.snapshot(key, id.into(), state, blob.revision)))
    }

    /// Creates a saga only if no state exists for that identity.
    pub async fn create(&self, tenant: &str, state: T) -> Result<Saga<T>, Error> {
        let identity = (self.mapping.identity)(&state).to_owned();
        let key = self.mapping.key(tenant, &identity)?;
        let bytes = serde_json::to_vec(&state).map_err(|_| Error::Content)?;
        let revision = self
            .mapping
            .container
            .put(&key, &bytes, "application/json", Condition::Absent)
            .await?;
        Ok(self.snapshot(key, identity, state, revision))
    }

    /// Saves the snapshot only if it still owns the current ETag.
    pub async fn update(&self, saga: &mut Saga<T>) -> Result<(), Error> {
        self.check(saga)?;
        let bytes = serde_json::to_vec(&saga.state).map_err(|_| Error::Content)?;
        saga.revision = self
            .mapping
            .container
            .put(
                &saga.key,
                &bytes,
                "application/json",
                Condition::Match(&saga.revision),
            )
            .await?;
        Ok(())
    }

    /// Completes only the identity and ETag observed by this saga snapshot.
    pub async fn complete(&self, saga: Saga<T>) -> Result<(), Error> {
        self.check(&saga)?;
        self.mapping
            .container
            .delete(&saga.key, Some(&saga.revision))
            .await?;
        Ok(())
    }

    fn snapshot(&self, key: String, identity: String, state: T, revision: Revision) -> Saga<T> {
        Saga {
            binding: Arc::clone(&self.binding),
            key,
            identity,
            revision,
            state,
        }
    }

    fn check(&self, saga: &Saga<T>) -> Result<(), Error> {
        if Arc::ptr_eq(&self.binding, &saga.binding)
            && (self.mapping.identity)(&saga.state) == saga.identity
        {
            Ok(())
        } else {
            Err(Error::Invalid)
        }
    }
}
