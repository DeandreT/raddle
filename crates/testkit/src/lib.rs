//! Deterministic clocks, custody checks, fault injection, and application test helpers.

mod attempts;
#[cfg(feature = "scenarios")]
mod case_events;
#[cfg(feature = "fault-checkpoints")]
mod checkpoint;
mod clock;
#[cfg(feature = "postgres-observations")]
pub mod cluster;
pub mod conformance;
#[cfg(feature = "event-model")]
pub mod event_model;
pub mod fixture;
#[cfg(feature = "host-fixtures")]
pub mod host_fixture;
#[cfg(feature = "tracked-http")]
pub mod http;
#[cfg(feature = "fault-checkpoints")]
pub mod inbox;
#[cfg(feature = "scenarios")]
pub mod projection;
#[cfg(feature = "fault-checkpoints")]
mod reply;
#[cfg(feature = "scripted-requests")]
mod requests;
#[cfg(feature = "scenarios")]
pub mod scenario;
pub mod transaction;
mod transport;

pub use attempts::{AttemptScript, AttemptScriptError, AttemptSummary};
#[cfg(feature = "fault-checkpoints")]
pub use checkpoint::{Checkpoint, CheckpointClosed, CheckpointObservation, checkpoint};
pub use clock::{ClockError, ManualClock};
#[cfg(feature = "fault-checkpoints")]
pub use reply::{HeldReply, ReplyWithholding, withhold_replies};
#[cfg(feature = "scripted-requests")]
pub use requests::{ExpectedReply, ScriptedRequests};
pub use transport::{Observation, Receipt, ScriptError, ScriptedTransport, SendOutcome};
