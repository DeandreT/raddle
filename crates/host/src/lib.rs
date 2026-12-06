//! Caller-polled application supervision with bounded restart and joined shutdown.
//!
//! Nothing starts until [`Host::run`] is polled. Services explicitly report their
//! own readiness; task creation is never evidence of dependency readiness.

mod external_tables;
mod host;
mod postgres;
mod service;

pub use external_tables::postgres_external_table;
pub use host::{Host, HostError, HostHandle, Snapshot};
pub use postgres::{
    PollSettings, PostgresExclusiveStoreProvider, PostgresExclusiveStoreReport,
    postgres_discovered_exclusive_store_sweep, postgres_exclusive_inbox,
    postgres_exclusive_store_sweep, postgres_inbox_recovery, postgres_outbox, postgres_worker,
};
pub use service::{
    PanicPolicy, RestartPolicy, ServiceContext, ServiceFailure, ServiceState, Status,
};
