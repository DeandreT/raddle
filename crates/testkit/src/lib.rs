//! Deterministic fault injection without background tasks, sleeps, or real brokers.

mod clock;
pub mod conformance;
pub mod transaction;
mod transport;

pub use clock::{ClockError, ManualClock};
pub use transport::{Receipt, ScriptError, ScriptedTransport, SendOutcome};
