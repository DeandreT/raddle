//! Caller-polled application supervision with bounded restart and joined shutdown.
//!
//! Nothing starts until [`Host::run`] is polled. Services explicitly report their
//! own readiness; task creation is never evidence of dependency readiness.

mod external_tables;
mod host;
mod postgres;
mod postgres_agent;
#[cfg(feature = "postgres-agent-grpc")]
mod postgres_agent_placement;
mod postgres_agent_start;
#[cfg(feature = "postgres-agent-grpc")]
mod postgres_broadcast;
mod service;

pub use external_tables::postgres_external_table;
pub use host::{Host, HostError, HostHandle, Snapshot};
pub use postgres::{PollSettings, postgres_outbox, postgres_worker};
pub use postgres_agent::{PostgresAgentHandle, PostgresAgentStopError};
#[cfg(feature = "postgres-agent-grpc")]
pub use postgres_agent_placement::{
    PostgresAgentPlacement, PostgresAgentPlacementPass, PostgresStartEndpoint,
    RelinquishPostgresAgent, RelinquishRequestRefused, RemotePostgresAgentStart,
    StartPostgresAgent, StartRequestRefused,
};
pub use postgres_agent_start::PostgresAgentStart;
#[cfg(feature = "postgres-agent-grpc")]
pub use postgres_broadcast::{
    PostgresBroadcastError, PostgresBroadcastRefused, PostgresBroadcastReport,
    PostgresNodeBroadcast, PostgresNodeInbox,
};
pub use service::{
    PanicPolicy, RestartPolicy, ServiceContext, ServiceFailure, ServiceState, Status,
};
