use std::time::Duration;

use redis::aio::MultiplexedConnection;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::config;

/// Redacted failures from mapped Redis document operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DocumentError {
    /// Invalid operation deadline, mapped key, or expiry.
    #[error("invalid Redis document configuration: {0}")]
    Invalid(&'static str),
    /// The document could not be encoded or decoded as the mapped type.
    #[error("could not encode or decode Redis document")]
    Codec,
    /// Redis did not confirm the operation. A write may already have applied.
    #[error("Redis document operation failed or its outcome is uncertain")]
    Uncertain,
}

type Identity<D, Id> = dyn Fn(&D) -> &Id + Send + Sync;
type KeyFor<Id> = dyn Fn(Option<&str>, &Id) -> String + Send + Sync;

/// An explicit mapping for one document type. Writes take effect immediately,
/// without a save step or revision check.
pub struct DocumentStore<D, Id: ?Sized = str> {
    connection: MultiplexedConnection,
    timeout: Duration,
    expiry_ms: Option<i64>,
    identity: Box<Identity<D, Id>>,
    key_for: Box<KeyFor<Id>>,
}

impl<D: Serialize + DeserializeOwned, Id: ?Sized> DocumentStore<D, Id> {
    /// Binds the mapping to an application-owned connection's selected database.
    ///
    /// Supply a connection for the desired database and don't change its
    /// selection while the mapping is in use. `identity` extracts a document's
    /// ID for store and delete. `key_for` maps that ID and the trusted optional
    /// tenant (`None` when unscoped) to the Redis key. Choose a stable layout
    /// that separates the document types and tenant scopes you intend to isolate.
    pub fn from_connection(
        connection: MultiplexedConnection,
        timeout: Duration,
        identity: impl Fn(&D) -> &Id + Send + Sync + 'static,
        key_for: impl Fn(Option<&str>, &Id) -> String + Send + Sync + 'static,
    ) -> Result<Self, DocumentError> {
        config::wait(timeout).map_err(|_| DocumentError::Invalid("deadline"))?;
        Ok(Self {
            connection,
            timeout,
            expiry_ms: None,
            identity: Box::new(identity),
            key_for: Box::new(key_for),
        })
    }

    /// Check the selected server before using this mapping. Does not write keys
    /// or change the application's connection. See [`crate::StorePolicy`].
    pub async fn check_durability(
        &self,
        required: crate::Durability,
    ) -> Result<crate::StorePolicy, crate::StorePolicyError> {
        crate::store_policy::check(&self.connection, self.timeout, required).await
    }

    /// Sets a positive Redis TTL in milliseconds. Every store resets the TTL;
    /// reads do not extend it. The default mapping writes without a TTL.
    pub fn with_expiry(mut self, expiry: Duration) -> Result<Self, DocumentError> {
        self.expiry_ms = Some(
            i64::try_from(expiry.as_millis())
                .ok()
                .filter(|millis| *millis > 0)
                .ok_or(DocumentError::Invalid("expiry"))?,
        );
        Ok(self)
    }

    /// Reads a document immediately, returning `None` for an absent key.
    pub async fn load(&self, tenant: Option<&str>, id: &Id) -> Result<Option<D>, DocumentError> {
        let key = self.key(tenant, id)?;
        let bytes: Option<Vec<u8>> = self.execute(redis::cmd("GET").arg(key)).await?;
        bytes
            .map(|bytes| serde_json::from_slice(&bytes).map_err(|_| DocumentError::Codec))
            .transpose()
    }

    /// Writes immediately at the document's mapped key, replacing any previous
    /// value. There is no revision or compare-and-swap precondition.
    pub async fn store(&self, tenant: Option<&str>, document: &D) -> Result<(), DocumentError> {
        let key = self.key(tenant, (self.identity)(document))?;
        let bytes = serde_json::to_vec(document).map_err(|_| DocumentError::Codec)?;
        let mut command = redis::cmd("SET");
        command.arg(key).arg(bytes);
        if let Some(millis) = self.expiry_ms {
            command.arg("PX").arg(millis);
        }
        self.execute(&command).await
    }

    /// Immediately removes the key mapped from this document's identity.
    /// An already absent key is success.
    pub async fn delete(&self, tenant: Option<&str>, document: &D) -> Result<(), DocumentError> {
        self.delete_by_id(tenant, (self.identity)(document)).await
    }

    /// Immediately removes the key mapped from this identity.
    /// An already absent key is success.
    pub async fn delete_by_id(&self, tenant: Option<&str>, id: &Id) -> Result<(), DocumentError> {
        let key = self.key(tenant, id)?;
        self.execute::<u64>(redis::cmd("DEL").arg(key)).await?;
        Ok(())
    }

    fn key(&self, tenant: Option<&str>, id: &Id) -> Result<String, DocumentError> {
        let key = (self.key_for)(tenant, id);
        config::key(&key).map_err(|_| DocumentError::Invalid("mapped key"))?;
        Ok(key)
    }

    async fn execute<T: redis::FromRedisValue>(
        &self,
        command: &redis::Cmd,
    ) -> Result<T, DocumentError> {
        let mut connection = self.connection.clone();
        tokio::time::timeout(self.timeout, command.query_async(&mut connection))
            .await
            .map_err(|_| DocumentError::Uncertain)?
            .map_err(|_| DocumentError::Uncertain)
    }
}
