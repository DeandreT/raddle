//! Native Amazon SQS publishing, explicit queue topology and receipt custody.

mod config;
mod error;
mod fragments;
#[cfg(feature = "postgres-recovery")]
mod postgres_recovery;
mod publisher;
mod receiver;
mod topology;
mod wire;

pub use config::{DeliveryOptions, Queue, QueueName, Schedule, Timing, project_broker_group};
pub use error::Error;
#[cfg(feature = "postgres-recovery")]
pub use postgres_recovery::{PostgresRecoveryBinding, attach_postgres_dead_letter_recovery};
pub use publisher::{Publication, Publisher, Route};
pub use receiver::{Delivery, Disposition, ListenMode, ReceiveSettings, Receiver};
pub use topology::{QueueDefinition, Redrive, Topology};
pub use wire::{Attribute, Canonical, CloudEvents, EnvelopeMapper, Inbound, Message, RawJson};
