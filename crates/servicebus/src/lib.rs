//! Confirmed AMQP 1.0 publishing, peek-lock custody, and explicit session control.
//!
//! Production connections use TLS. Plaintext is available only with the explicit
//! `emulator` feature and is restricted to a numeric loopback address.

mod connection;
mod dead_letter_recovery;
mod error;
#[cfg(feature = "host")]
mod host;
mod native_ack;
mod publisher;
mod receiver;
pub mod rules;

pub use connection::{Connection, NetworkTransport};
pub use dead_letter_recovery::{DeadLetterRecovery, RecoveryOutcome};
pub use error::Error;
#[cfg(feature = "host")]
pub use host::{NextSessionSubscription, PinnedSubscription};
pub use native_ack::{
    AckBatch, AckDisposition, AckOutcome, AckReceipt, AckShutdown, NativeAckOptions,
    NativeAckReceiver,
};
pub use publisher::{Publisher, ScheduledMessage};
pub use receiver::{
    DeadLetterDiagnostics, DeadLetterMetadata, HeldMessage, Receiver, SessionRenewal, Source,
};
