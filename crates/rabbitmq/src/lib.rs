//! AMQP 0-9-1 with mandatory publication, publisher confirms and explicit settlement.
//!
//! This is a separate adapter from Service Bus's AMQP 1.0 protocol. The library
//! uses existing configured exchanges/queues and never provisions them implicitly.
//! Applications can explicitly declare a validated [`Topology`] or open an
//! opt-in system consumer. This does not provision cloud resources.

mod connection;
mod delivery;
mod error;
mod native;
mod recovery;
mod topology;

pub use connection::{Connection, Publisher, Receiver, Route, SystemQueue, SystemReceiver};
pub use delivery::{DeadLetterFailure, DeadLetterReport, HeldMessage, Requeue};
pub use error::Error;
pub use lapin::BasicProperties as NativeProperties;
pub use recovery::{DeadLetterRecovery, RecoveryOutcome};
pub use topology::{
    Binding, DeadLetter, Exchange, ExchangeBinding, ExchangeKind, ManagedResource, Queue,
    QueueKind, QueueOptions, Topology, TopologyOptions,
};
