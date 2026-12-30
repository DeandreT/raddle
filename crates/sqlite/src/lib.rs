//! Durable inbox/outbox for embedded single-node deployments.
//!
//! SQLite serializes writers. Execution transactions use `BEGIN IMMEDIATE`,
//! rather than pretending to have PostgreSQL's independent row-level locks.

#[cfg(feature = "model-callouts")]
pub mod callouts;
mod clock;
pub mod dead_letters;
mod document_handler;
pub mod events;
mod execution;
pub mod external_tables;
pub mod grouping;
mod logical_deduplication;
mod model;
pub mod native_queue;
mod outbox_pass;
mod outgoing_maintenance;
mod response_claims;
mod saga;
mod saga_handler;
mod scope;
mod sender;
mod store;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine_interop;
mod worker;

pub use document_handler::DocumentLoad;
pub use logical_deduplication::{LogicalDeduplication, LogicalDeduplicationMode};
pub use model::{Claim, Delivery, DeliveryKind, Error, FailureDisposition, Job};
pub use outbox_pass::OutboxRecoveryReport;
pub use outgoing_maintenance::OutgoingMaintenance;
pub use response_claims::{ResponseClaims, StoredClaim, StoredResponse};
pub use saga::{Saga, SagaState};
pub use saga_handler::{SagaHandlerFuture, SagaStartFuture};
pub use scope::{Documents, Scope};
pub use sender::LocalSender;
pub use store::{
    ClearedCustody, CustodyCounts, DeliveryStatus, Schedule, ScheduleChange, ScheduleChangeResult,
    ScheduleFilter, ScheduledCursor, ScheduledJob, ScheduledPage, ScheduledSelector, Store,
};
pub use worker::{HandlerFuture, OutboxWorker, Worker};
