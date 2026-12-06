//! Deterministic fault injection without background tasks, sleeps, or real brokers.

mod clock;
pub mod conformance;
#[cfg(feature = "scripted-requests")]
mod requests;
mod transport;

pub use clock::{ClockError, ManualClock};
#[cfg(feature = "scripted-requests")]
pub use requests::{ExpectedReply, ScriptedRequests};
pub use transport::{Receipt, ScriptError, ScriptedTransport, SendOutcome};
