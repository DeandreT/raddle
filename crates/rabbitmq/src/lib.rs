//! AMQP 0-9-1 with mandatory publication, publisher confirms and explicit settlement.
//!
//! This is a separate adapter from Service Bus's AMQP 1.0 protocol. The library
//! uses existing configured exchanges/queues and never provisions them implicitly.
//! Applications can explicitly declare a validated [`Topology`] or open an
//! opt-in system consumer. This does not provision cloud resources.

mod brokers;
mod connection;
mod delivery;
mod error;
mod health;
mod named_health;
mod native;
#[cfg(feature = "postgres-recovery")]
mod postgres_recovery;
mod recovery;
mod shards;
mod topology;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine;

pub use brokers::{BrokerPublisher, BrokerRegistry, BrokerScope};
pub use connection::{
    Connection, PublishOutcome, Publisher, Receiver, Route, StoppedReceiver, SystemQueue,
    SystemReceiver,
};
pub use delivery::{DeadLetterFailure, DeadLetterReport, HeldMessage, Requeue};
pub use error::Error;
pub use health::{
    EndpointDirection, EndpointHealth, EndpointStatus, ReceiverHealth, ReceiverState,
    TransportHealth,
};
pub use lapin::BasicProperties as NativeProperties;
pub use named_health::{NamedTransportHealth, TransportChecks};
#[cfg(feature = "postgres-recovery")]
pub use postgres_recovery::{
    PostgresDeadLetterRecovery, PostgresRecoveryBinding, PostgresRecoveryError,
};
pub use recovery::{DeadLetterRecovery, RecoveryOutcome};
pub use shards::{NativeAckShards, ShardedPublisher};
pub use topology::{
    Binding, DeadLetter, Exchange, ExchangeBinding, ExchangeKind, ManagedResource, Queue,
    QueueKind, QueueOptions, Topology, TopologyOptions,
};
