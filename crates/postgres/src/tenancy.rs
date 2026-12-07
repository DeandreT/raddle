//! Dynamic tenant-to-store bindings, with application-owned connection pools.

use std::{collections::HashMap, sync::RwLock};

use raddle::SubscriptionName;
use sqlx::PgPool;

use crate::{Error, Store};

/// Authoritative PostgreSQL tenant bindings and explicitly registered stores.
///
/// The master stores only logical names, never connection strings. Register
/// independently configured and migrated stores with [`Self::register_store`].
/// The caller supplies authenticated/normalized tenant identity.
pub struct Registry {
    master: PgPool,
    stores: RwLock<HashMap<String, Store>>,
}

impl Registry {
    /// Uses an application-owned, migrated PostgreSQL master pool.
    pub fn new(master: PgPool) -> Self {
        Self {
            master,
            stores: RwLock::new(HashMap::new()),
        }
    }

    /// Registers an application-approved store without replacing any existing
    /// store of that name. Registrations may be added while callers are active.
    pub fn register_store(&self, name: &SubscriptionName, store: Store) -> Result<(), Error> {
        use std::collections::hash_map::Entry;
        let mut stores = self
            .stores
            .write()
            .map_err(|_| Error::Invalid("tenant registry unavailable"))?;
        match stores.entry(name.as_str().to_owned()) {
            Entry::Vacant(entry) => {
                entry.insert(store);
                Ok(())
            }
            Entry::Occupied(_) => Err(Error::IdentityConflict),
        }
    }

    /// Adds a tenant's explicit default or module-specific store. Repeating
    /// an identical assignment is safe; changing an existing assignment
    /// requires a separate database/custody migration.
    pub async fn bind(
        &self,
        tenant: &str,
        module: Option<&SubscriptionName>,
        store: &SubscriptionName,
    ) -> Result<(), Error> {
        validate_tenant(tenant)?;
        self.store(store.as_str())?;
        let module = module.map_or("", SubscriptionName::as_str);
        let name: Option<String> = sqlx::query_scalar(
            "INSERT INTO raddle_tenant_store_bindings(tenant,module,store_name)
             VALUES ($1,$2,$3) ON CONFLICT(tenant,module) DO UPDATE
                SET store_name=EXCLUDED.store_name
                WHERE raddle_tenant_store_bindings.store_name=EXCLUDED.store_name
             RETURNING store_name",
        )
        .bind(tenant)
        .bind(module)
        .bind(store.as_str())
        .fetch_optional(&self.master)
        .await?;
        name.ok_or(Error::IdentityConflict)?;
        Ok(())
    }

    /// Loads the current store for an authorized tenant. An exact module
    /// binding wins over that tenant's default. An unknown tenant or
    /// unavailable registered store never falls back to another tenant.
    pub async fn resolve(
        &self,
        tenant: &str,
        module: Option<&SubscriptionName>,
    ) -> Result<Store, Error> {
        validate_tenant(tenant)?;
        let module = module.map_or("", SubscriptionName::as_str);
        let name: Option<String> = sqlx::query_scalar(
            "SELECT store_name FROM raddle_tenant_store_bindings
             WHERE tenant=$1 AND module IN ('',$2)
             ORDER BY (module <> '') DESC LIMIT 1",
        )
        .bind(tenant)
        .bind(module)
        .fetch_optional(&self.master)
        .await?;
        self.store(&name.ok_or(Error::Invalid("tenant store is not bound"))?)
    }

    fn store(&self, name: &str) -> Result<Store, Error> {
        self.stores
            .read()
            .map_err(|_| Error::Invalid("tenant registry unavailable"))?
            .get(name)
            .cloned()
            .ok_or(Error::Invalid("tenant store is not registered"))
    }
}

fn validate_tenant(tenant: &str) -> Result<(), Error> {
    if tenant.is_empty() || tenant.len() > 128 || tenant.chars().any(char::is_control) {
        return Err(Error::Invalid("invalid tenant identity"));
    }
    Ok(())
}
