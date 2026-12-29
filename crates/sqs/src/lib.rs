//! Native Amazon SQS publishing, explicit queue topology and receipt custody.

mod config;
mod error;
mod fragments;
#[cfg(feature = "postgres-recovery")]
mod postgres_recovery;
mod publisher;
mod receiver;
#[cfg(feature = "assigned-shards")]
pub mod shards;
mod standard;
#[cfg(feature = "system-queues")]
pub mod system;
mod topology;
mod wire;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine;

pub use config::{DeliveryOptions, Queue, QueueName, Schedule, Timing, project_broker_group};
pub use error::Error;
#[cfg(all(feature = "postgres-recovery", feature = "wolverine-interop"))]
pub use postgres_recovery::attach_postgres_wolverine_dead_letter_recovery;
#[cfg(feature = "postgres-recovery")]
pub use postgres_recovery::{
    PostgresRecoveryBinding, attach_postgres_dead_letter_recovery,
    attach_postgres_dead_letter_recovery_with_mapper,
};
pub use publisher::{Publication, Publisher, Route};
#[cfg(feature = "managed-polling")]
pub use receiver::managed::{ListenerControl, ListenerSnapshot, ListenerStatus};
#[cfg(feature = "assigned-native-ack")]
pub use receiver::native::{NativeQueue, NativeRetirement};
pub use receiver::{Delivery, Disposition, ListenMode, ReceiveSettings, Receiver};
pub use standard::{StandardBinding, StandardPublisher, TenantSelection, UnmatchedTenant};
pub use topology::{QueueDefinition, Redrive, Topology};
pub use wire::{Attribute, Canonical, CloudEvents, EnvelopeMapper, Inbound, Message, RawJson};
