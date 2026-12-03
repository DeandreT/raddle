//! Native Amazon SQS publishing, explicit queue topology and receipt custody.

mod config;
mod error;
mod fragments;
mod listener;
mod publisher;
mod receiver;
mod topology;
mod wire;

pub use config::{DeliveryOptions, Queue, QueueName, Schedule, Timing};
pub use error::Error;
pub use listener::{ListenerControl, ListenerStatus};
pub use publisher::{Publication, Publisher, Route};
pub use receiver::{Delivery, Disposition, ListenMode, ReceiveSettings, Receiver};
pub use topology::{QueueDefinition, QueueHealth, Redrive, Topology};
pub use wire::{Attribute, Canonical, CloudEvents, EnvelopeMapper, Inbound, Message, RawJson};
