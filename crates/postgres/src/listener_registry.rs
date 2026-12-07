//! Explicit PostgreSQL persistence for a namespace's configured listener addresses.

use raddle::SubscriptionName;
use url::Url;

use crate::{Error, Store};

/// A validated absolute listener address. The stored key preserves its bytes.
#[derive(Clone, Eq, PartialEq)]
pub struct ListenerUri(String);

impl ListenerUri {
    /// Accepts at most 500 printable ASCII bytes. An address with userinfo
    /// is not a registry identity; supply credentials separately.
    pub fn parse(value: &str) -> Result<Self, Error> {
        if value.len() > 500 || !value.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(Error::Invalid("invalid listener URI"));
        }
        let parsed = Url::parse(value).map_err(|_| Error::Invalid("invalid listener URI"))?;
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(Error::Invalid("listener URI carries userinfo"));
        }
        Ok(Self(value.to_owned()))
    }

    /// Returns the original validated address, without URL normalization.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A page of listener addresses in byte order within the registry namespace.
pub struct ListenerPage {
    /// Addresses after the supplied continuation, if any.
    pub listeners: Vec<ListenerUri>,
    /// Exclusive continuation for the same registry.
    pub next: Option<ListenerUri>,
}

/// Application-selected registrations in one PostgreSQL store and namespace.
///
/// Registering an address persists declared intent. The application owns
/// listener activation, assignment and shutdown.
pub struct ListenerRegistry<'a> {
    store: &'a Store,
    namespace: &'a SubscriptionName,
}

impl<'a> ListenerRegistry<'a> {
    /// Selects an already authorized, stable namespace. The store's ordinary
    /// explicit migrations provision its registry table.
    pub fn new(store: &'a Store, namespace: &'a SubscriptionName) -> Self {
        Self { store, namespace }
    }

    /// Registers the address, returning true only when a row was inserted.
    pub async fn register(&self, uri: &ListenerUri) -> Result<bool, Error> {
        let result = sqlx::query(
            "INSERT INTO raddle_listener_registry(namespace,uri) VALUES($1,$2)
             ON CONFLICT(namespace,uri) DO NOTHING",
        )
        .bind(self.namespace.as_str())
        .bind(uri.as_str())
        .execute(&self.store.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Removes the address, returning false if it was already absent.
    pub async fn remove(&self, uri: &ListenerUri) -> Result<bool, Error> {
        let result =
            sqlx::query("DELETE FROM raddle_listener_registry WHERE namespace=$1 AND uri=$2")
                .bind(self.namespace.as_str())
                .bind(uri.as_str())
                .execute(&self.store.pool)
                .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Lists up to 512 addresses using an exclusive position. Each page
    /// observes the committed registry at the time of that read.
    pub async fn list(
        &self,
        after: Option<&ListenerUri>,
        limit: u32,
    ) -> Result<ListenerPage, Error> {
        if !(1..=512).contains(&limit) {
            return Err(Error::Invalid("invalid listener page limit"));
        }
        let addresses: Vec<String> = sqlx::query_scalar(
            "SELECT uri FROM raddle_listener_registry WHERE namespace=$1 AND ($2::text IS NULL OR uri > $2)
             ORDER BY uri LIMIT $3",
        )
        .bind(self.namespace.as_str())
        .bind(after.map(ListenerUri::as_str))
        .bind(i64::from(limit) + 1)
        .fetch_all(&self.store.pool).await?;
        let more = addresses.len() > limit as usize;
        let listeners = addresses
            .iter()
            .take(limit as usize)
            .map(|address| ListenerUri::parse(address))
            .collect::<Result<Vec<_>, _>>()?;
        let next = more.then(|| listeners.last().cloned()).flatten();
        Ok(ListenerPage { listeners, next })
    }
}
