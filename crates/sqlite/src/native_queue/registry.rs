use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;

use super::{Publisher, Queue};
use crate::{Error, Store};

/// A persisted mapping from authorized tenant keys to dedicated SQLite files.
/// The separately configured registry file holds paths, not tenant custody.
#[derive(Clone)]
pub struct Registry {
    master: Store,
    path: PathBuf,
}

/// A resolved store and its trusted tenant key.
#[derive(Clone)]
pub struct Tenant {
    name: String,
    store: Store,
}

impl Registry {
    /// Opens the registry file and provisions the mapping table. Application
    /// configuration must reserve it separately from all tenant databases.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = canonical_path(path.as_ref())?;
        reject_hardlinks(&path)?;
        let master = Store::open(&path).await?;
        let mut scope = master.begin().await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS raddle_native_tenants (tenant TEXT PRIMARY KEY NOT NULL, path TEXT NOT NULL UNIQUE)")
            .execute(scope.connection()).await?;
        scope.commit(Utc::now()).await?;
        Ok(Self { master, path })
    }

    /// Registers a trusted file at startup or while listeners are running.
    /// Migrates its inbox/outbox and provisions the configured queues before
    /// exposing the tenant. An existing key can only reopen the same file.
    pub async fn register(
        &self,
        name: &str,
        path: impl AsRef<Path>,
        queues: &[Queue],
    ) -> Result<Tenant, Error> {
        validate_tenant(name)?;
        let path = canonical_path(path.as_ref())?;
        if path == self.path {
            return Err(Error::Invalid("tenant file must differ from the registry"));
        }
        let path_text = path
            .to_str()
            .ok_or(Error::Invalid("tenant path must be UTF-8"))?;
        let mut scope = self.master.begin().await?;
        let existing: Option<String> =
            sqlx::query_scalar("SELECT path FROM raddle_native_tenants WHERE tenant=?")
                .bind(name)
                .fetch_optional(scope.connection())
                .await?;
        if let Some(existing) = &existing {
            if existing != path_text {
                return Err(Error::Invalid(
                    "tenant key is already bound to another file",
                ));
            }
        } else {
            let inserted = sqlx::query(
                "INSERT INTO raddle_native_tenants (tenant, path) VALUES (?, ?) ON CONFLICT(path) DO NOTHING"
            )
            .bind(name).bind(path_text).execute(scope.connection()).await?;
            if inserted.rows_affected() == 0 {
                return Err(Error::Invalid("tenant file is already registered"));
            }
        }

        reject_hardlinks(&path)?;
        let store = Store::open_file(&path, existing.is_none()).await?;
        store.migrate().await?;
        for queue in queues {
            queue.provision(&store).await?;
        }
        scope.commit(Utc::now()).await?;
        Ok(Tenant {
            name: name.into(),
            store,
        })
    }

    /// Resolves a trusted tenant key, never falling back to another file.
    pub async fn resolve(&self, name: &str) -> Result<Option<Tenant>, Error> {
        validate_tenant(name)?;
        let mut scope = self.master.begin().await?;
        let path: Option<String> =
            sqlx::query_scalar("SELECT path FROM raddle_native_tenants WHERE tenant=?")
                .bind(name)
                .fetch_optional(scope.connection())
                .await?;
        scope.commit(Utc::now()).await?;
        let Some(path) = path else { return Ok(None) };
        reject_hardlinks(Path::new(&path))?;
        let store = Store::open_file(Path::new(&path), false).await?;
        Ok(Some(Tenant {
            name: name.into(),
            store,
        }))
    }

    /// Lists a bounded page of keys in ascending order for per-tenant polling.
    /// Start a new scan after the last page to see registrations that sort
    /// before the current cursor.
    pub async fn tenants_after(
        &self,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<String>, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid("invalid tenant page size"));
        }
        let mut scope = self.master.begin().await?;
        let tenants = sqlx::query_scalar(
            "SELECT tenant FROM raddle_native_tenants WHERE tenant > ? ORDER BY tenant LIMIT ?",
        )
        .bind(after.unwrap_or(""))
        .bind(i64::from(limit))
        .fetch_all(scope.connection())
        .await?;
        scope.commit(Utc::now()).await?;
        Ok(tenants)
    }
}

impl Tenant {
    /// The trusted tenant key to use when staging inbox and outbox work.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The dedicated store to use for this tenant's application and workers.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Publishes immediately into this tenant's queue.
    pub async fn send(&self, queue: &Queue, envelope: &Envelope) -> Result<(), Error> {
        queue.send(&self.store, envelope).await
    }

    /// Builds a confirmed outbox transport scoped to this file and queue.
    pub fn publisher(&self, queue: &Queue) -> Publisher {
        queue.publisher(self.store.clone())
    }

    /// Polls the configured queue into this file's authorized tenant inbox.
    pub async fn poll_into(
        &self,
        queue: &Queue,
        source: &str,
        destination: &str,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<usize, Error> {
        queue
            .poll_into(&self.store, source, &self.name, destination, now, limit)
            .await
    }
}

fn validate_tenant(name: &str) -> Result<(), Error> {
    if name.is_empty() || name.len() > 128 || name.chars().any(char::is_control) {
        return Err(Error::Invalid("invalid tenant key"));
    }
    Ok(())
}

fn canonical_path(path: &Path) -> Result<PathBuf, Error> {
    match path.canonicalize() {
        Ok(absolute) => Ok(absolute),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            let name = path
                .file_name()
                .ok_or(Error::Invalid("invalid SQLite file path"))?;
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let parent = parent.canonicalize().map_err(sqlx::Error::Io)?;
            Ok(parent.join(name))
        }
        Err(error) => Err(sqlx::Error::Io(error).into()),
    }
}

fn reject_hardlinks(path: &Path) -> Result<(), Error> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        match path.metadata() {
            Ok(metadata) if metadata.nlink() > 1 => {
                return Err(Error::Invalid("tenant file must not have hard links"));
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(sqlx::Error::Io(error).into()),
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
