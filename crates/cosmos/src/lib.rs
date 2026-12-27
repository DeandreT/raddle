//! Cosmos DB point custody and one-partition transactional batches.

mod client;
mod custody;
#[cfg(feature = "host")]
mod hosted;
mod leases;

pub use client::{Batch, Credentials, Item, Key, Partition, Store};
pub use custody::{Delivery, DuePage, Identity, Lane, SagaPlacement, Settlement, State, Tenant};
#[cfg(feature = "host")]
pub use hosted::{HandlerFuture, ScheduleHandle, ScheduledQueue};
pub use leases::Lease;

/// Redacted storage outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid configuration, key or request.
    #[error("invalid Cosmos DB configuration or operation")]
    Invalid,
    /// Conflict with an existing identity or a stale ETag.
    #[error("Cosmos DB concurrency conflict")]
    Conflict,
    /// A transaction attempted to span more than one logical partition.
    #[error("Cosmos DB batch spans logical partitions")]
    CrossPartition,
    /// This delivery is not eligible for the requested transition.
    #[error("Cosmos DB custody transition not eligible")]
    Ineligible,
    /// Invalid or oversized persisted content.
    #[error("invalid Cosmos DB content")]
    Content,
    /// The service rejected this request due to capacity.
    #[error("Cosmos DB capacity temporarily exhausted")]
    Throttled,
    /// The service rejected this operation.
    #[error("Cosmos DB operation rejected")]
    Rejected,
    /// The operation or its outcome could not be confirmed.
    #[error("Cosmos DB operation outcome uncertain")]
    Uncertain,
}
