//! Confirmed AMQP 1.0 publishing, peek-lock custody, and explicit session control.
//!
//! Production connections use TLS. Plaintext is available only with the explicit
//! `emulator` feature and is restricted to a numeric loopback address.

mod connection;
mod dead_letter_recovery;
mod error;
#[cfg(feature = "postgres-recovery")]
mod failed_delivery;
#[cfg(feature = "host")]
mod host;
mod native_ack;
#[cfg(feature = "postgres-recovery")]
mod postgres_recovery;
mod publisher;
mod receiver;
pub mod rules;
#[cfg(feature = "atom-topology")]
pub mod topology;
#[cfg(feature = "wolverine-interop")]
mod wolverine;

pub use connection::{Connection, NetworkTransport};
pub use dead_letter_recovery::{DeadLetterRecovery, RecoveryOutcome};
pub use error::Error;
#[cfg(feature = "postgres-recovery")]
pub use failed_delivery::{
    DeadLetterDefaults, FailedDelivery, FailedDeliveryMode, FailedDeliveryReceiver,
};
#[cfg(feature = "host")]
pub use host::{NextSessionSubscription, PinnedSubscription};
pub use native_ack::{
    AckBatch, AckDisposition, AckOutcome, AckReceipt, AckShutdown, NativeAckObserver,
    NativeAckOptions, NativeAckPhase, NativeAckReceiver, NativeAckSnapshot,
};
#[cfg(feature = "postgres-recovery")]
pub use postgres_recovery::PostgresRecoveryBinding;
#[cfg(feature = "wolverine-interop")]
pub use publisher::WolverinePublisher;
pub use publisher::{Publisher, ScheduledMessage};
pub use receiver::{
    DeadLetterDiagnostics, DeadLetterMetadata, HeldMessage, Receiver, SessionRenewal, Source,
};
