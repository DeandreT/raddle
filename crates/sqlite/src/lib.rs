//! Durable inbox/outbox for embedded single-node deployments.
//!
//! SQLite serializes writers. Execution transactions use `BEGIN IMMEDIATE`,
//! rather than pretending to have PostgreSQL's independent row-level locks.

mod clock;
pub mod dead_letters;
pub mod events;
mod execution;
pub mod external_tables;
mod model;
pub mod native_queue;
mod outgoing_maintenance;
mod saga;
mod scope;
mod store;
mod worker;

pub use model::{Claim, Delivery, DeliveryKind, Error, FailureDisposition, Job};
pub use outgoing_maintenance::OutgoingMaintenance;
pub use saga::{Saga, SagaState};
pub use scope::{Documents, Scope};
pub use store::{
    ClearedCustody, CustodyCounts, DeliveryStatus, Schedule, ScheduledCursor, ScheduledJob,
    ScheduledPage, ScheduledSelector, Store,
};
pub use worker::{HandlerFuture, OutboxWorker, Worker};
