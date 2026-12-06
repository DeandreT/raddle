//! Deterministic fault injection without background tasks, sleeps, or real brokers.

mod checkpoint;
mod clock;
pub mod conformance;
pub mod inbox;
mod reply;
mod transport;

pub use checkpoint::{Checkpoint, CheckpointClosed, Observation, checkpoint};
pub use clock::{ClockError, ManualClock};
pub use reply::{HeldReply, ReplyWithholding, withhold_replies};
pub use transport::{Receipt, ScriptError, ScriptedTransport, SendOutcome};
