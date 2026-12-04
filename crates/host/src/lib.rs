//! Caller-polled application supervision with bounded restart and joined shutdown.
//!
//! Nothing starts until [`Host::run`] is polled. Services explicitly report their
//! own readiness; task creation is never evidence of dependency readiness.

mod external_tables;
mod host;
#[cfg(feature = "mysql-response-cleanup")]
mod mysql;
mod postgres;
mod service;

pub use external_tables::postgres_external_table;
pub use host::{Host, HostError, HostHandle, Snapshot};
#[cfg(feature = "mysql-response-cleanup")]
pub use mysql::{MySqlResponseCleanup, mysql_response_cleanup};
pub use postgres::{PollSettings, postgres_outbox, postgres_worker};
pub use service::{
    PanicPolicy, RestartPolicy, ServiceContext, ServiceFailure, ServiceState, Status,
};
