//! Caller-polled application supervision with bounded restart and joined shutdown.
//!
//! Nothing starts until [`Host::run`] is polled. Services explicitly report their
//! own readiness; task creation is never evidence of dependency readiness.

mod application;
mod external_tables;
mod host;
mod mode;
#[cfg(feature = "mysql-response-cleanup")]
mod mysql_response_cleanup;
mod postgres;
mod postgres_agent;
mod postgres_agent_family;
mod postgres_agent_listener;
mod postgres_agent_placement;
mod postgres_agent_start;
mod recurring_timer;
mod service;
#[cfg(feature = "signals")]
mod signals;
mod storage_flush;

pub use application::{
    Application, ApplicationBuilder, ApplicationConfig, ApplicationError, ApplicationModule,
    ExtensionDiscovery, ModuleFuture, ModuleResult,
};
#[cfg(feature = "mysql-external-tables")]
pub use external_tables::mysql_external_table;
pub use external_tables::postgres_external_table;
#[cfg(feature = "sqlserver-external-tables")]
pub use external_tables::sqlserver_external_table;
pub use host::{Host, HostError, HostHandle, Snapshot};
pub use mode::RuntimeMode;
#[cfg(feature = "mysql-response-cleanup")]
pub use mysql_response_cleanup::MySqlResponseCleanup;
pub use postgres::{
    HostDurabilityError, PollSettings, PostgresExclusiveStoreProvider,
    PostgresExclusiveStoreReport, postgres_discovered_exclusive_store_sweep,
    postgres_exclusive_inbox, postgres_exclusive_store_sweep, postgres_inbox_recovery,
    postgres_outbox, postgres_worker,
};
pub use postgres_agent::{PostgresAgentHandle, PostgresAgentStopError};
pub use postgres_agent_family::{PostgresAgentFamily, PostgresAgentFamilyError};
pub use postgres_agent_listener::PostgresAgentListener;
pub use postgres_agent_placement::{
    PostgresAgentPlacement, PostgresAgentPlacementPass, UnplacedAgent,
};
pub use postgres_agent_start::{PostgresAgentStart, PostgresTimerSkips};
pub use recurring_timer::{
    CronTimerOwner, CronTimerStatus, LocalCronControl, LocalCronOccurrence, LocalCronRetry,
    LocalCronTriggerError,
};
pub use service::{
    PanicPolicy, RestartPolicy, ServiceContext, ServiceFailure, ServiceState, Status,
};
pub use storage_flush::{FlushReport, StorageFlush, StorageFlushUsage};
