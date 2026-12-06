//! Deterministic clocks, custody checks, fault injection, and application test helpers.

mod clock;
pub mod conformance;
#[cfg(feature = "event-model")]
pub mod event_model;
#[cfg(feature = "tracked-http")]
pub mod http;
#[cfg(feature = "scenarios")]
pub mod projection;
#[cfg(feature = "scenarios")]
pub mod scenario;
mod transport;

pub use clock::{ClockError, ManualClock};
pub use transport::{Receipt, ScriptError, ScriptedTransport, SendOutcome};
