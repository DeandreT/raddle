//! Native Amazon SQS publishing, explicit queue topology and receipt custody.

mod config;
mod error;
mod fragments;
mod publisher;
mod receiver;
mod topology;
mod wire;

pub use config::{DeliveryOptions, Queue, QueueName, Schedule, Timing, project_broker_group};
pub use error::Error;
pub use publisher::{Publication, Publisher, Route};
pub use receiver::{Delivery, Disposition, ListenMode, ReceiveSettings, Receiver};
pub use topology::{QueueDefinition, Redrive, Topology};
pub use wire::{Attribute, Canonical, CloudEvents, EnvelopeMapper, Inbound, Message, RawJson};
