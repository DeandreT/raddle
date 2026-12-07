//! Deterministic fault injection without background tasks, sleeps, or real brokers.

#[cfg(feature = "scenarios")]
mod case_events;
mod clock;
pub mod conformance;
#[cfg(feature = "event-model")]
pub mod event_model;
#[cfg(feature = "scripted-requests")]
mod requests;
#[cfg(feature = "scenarios")]
pub mod scenario;
mod transport;

pub use clock::{ClockError, ManualClock};
#[cfg(feature = "scripted-requests")]
pub use requests::{ExpectedReply, ScriptedRequests};
pub use transport::{Observation, Receipt, ScriptError, ScriptedTransport, SendOutcome};
