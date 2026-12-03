//! Caller-polled external-table admission on one transactional database server.

mod config;
mod poll;
mod recovery;
mod source;

pub(crate) use config::bounded;
pub use config::{Aliases, Config, Options};
pub use poll::PollReport;
pub use recovery::{Correction, QuarantinedInput, ReplayOutcome};

use crate::Store;

/// Errors from configuration, schema checks, and transactional custody.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Application configuration or a replay correction was invalid.
    #[error("invalid external table configuration or correction: {0}")]
    Invalid(&'static str),
    /// The configured table shape or its persisted binding changed.
    #[error("external table schema or binding differs")]
    Schema,
    /// A source row changed unexpectedly or its identity is already in use.
    #[error("external table identity conflicts with retained custody")]
    Conflict,
    /// The source is owned by another poll or replay.
    #[error("external table operation is busy")]
    Busy,
    /// A database operation failed. The source error is private diagnostic data.
    #[error("external table database operation failed")]
    Database(#[from] sqlx::Error),
    /// The canonical envelope could not be read or encoded.
    #[error("external table canonical envelope failed validation")]
    Wire(#[from] raddle::wire::WireError),
    /// The operation deadline elapsed. Reconcile an uncertain commit by identity.
    #[error("external table operation timed out")]
    Timeout,
}

/// A caller-driven listener with an application-supplied pool and trusted binding.
///
/// Construction starts no tasks, issues no DDL, and opens no database connection.
pub struct Listener {
    store: Store,
    config: Config,
    aliases: Aliases,
    options: Options,
}

impl Listener {
    /// Binds an external table to one source, tenant, and local destination.
    pub fn new(
        store: Store,
        config: Config,
        aliases: Aliases,
        options: Options,
    ) -> Result<Self, Error> {
        config.validate()?;
        options.validate()?;
        if aliases.is_empty()
            || config
                .default_alias
                .as_deref()
                .is_some_and(|name| !aliases.contains(name))
        {
            return Err(Error::Invalid("missing registered message type"));
        }
        Ok(Self {
            store,
            config,
            aliases,
            options,
        })
    }

    /// Returns the validated polling controls, including the suggested interval.
    pub fn options(&self) -> &Options {
        &self.options
    }
}
