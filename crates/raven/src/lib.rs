//! RavenDB single-database session writes, saga revisions and message custody.

#[cfg(feature = "host")]
mod control;
#[cfg(feature = "host")]
mod hosted;
mod messages;
mod session;

#[cfg(feature = "host")]
pub use control::{ControlNode, Leadership};
#[cfg(feature = "host")]
pub use hosted::{HandlerFuture, ScheduleHandle, ScheduledQueue};
pub use messages::{Delivery, Identity, Lane, Settlement, State};
pub use session::{Revision, Session, Store};

/// Redacted database and custody errors.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid binding, transaction operation, document or identity.
    #[error("invalid RavenDB configuration or operation")]
    Invalid,
    /// A create or observed change-vector condition was refused.
    #[error("RavenDB concurrency conflict")]
    Conflict,
    /// The record has no eligible transition.
    #[error("RavenDB custody transition not eligible")]
    Ineligible,
    /// Stored content was invalid or exceeded the content budget.
    #[error("invalid RavenDB document content")]
    Content,
    /// The server rejected the request.
    #[error("RavenDB request rejected")]
    Rejected,
    /// Delivery, availability, or the result of a write was not confirmed.
    #[error("RavenDB operation outcome uncertain")]
    Uncertain,
}
