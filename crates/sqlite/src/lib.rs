//! Durable inbox/outbox for embedded single-node deployments.
//!
//! SQLite serializes writers. Execution transactions use `BEGIN IMMEDIATE`,
//! rather than pretending to have PostgreSQL's independent row-level locks.

mod clock;
mod execution;
mod model;
pub mod native_queue;
mod scope;
mod store;
mod worker;

pub use model::{Claim, Delivery, DeliveryKind, Error, FailureDisposition, Job};
pub use scope::Scope;
pub use store::{
    ClearedCustody, CustodyCounts, DeliveryStatus, Schedule, ScheduledCursor, ScheduledJob,
    ScheduledPage, ScheduledSelector, Store,
};
pub use worker::{HandlerFuture, OutboxWorker, Worker};
