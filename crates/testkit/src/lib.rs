//! Deterministic fault injection without background tasks, sleeps, or real brokers.

mod attempts;
mod clock;
pub mod conformance;
pub mod fixture;
mod transport;

pub use attempts::{AttemptScript, AttemptScriptError, AttemptSummary};
pub use clock::{ClockError, ManualClock};
pub use transport::{Receipt, ScriptError, ScriptedTransport, SendOutcome};
