//! Deterministic fault injection without background tasks, sleeps, or real brokers.

mod clock;
pub mod conformance;
#[cfg(feature = "event-model")]
pub mod event_model;
#[cfg(feature = "scenarios")]
pub mod projection;
#[cfg(feature = "scenarios")]
pub mod scenario;
mod transport;

pub use clock::{ClockError, ManualClock};
pub use transport::{Receipt, ScriptError, ScriptedTransport, SendOutcome};
