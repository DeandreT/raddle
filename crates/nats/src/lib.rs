//! Protocol-specific NATS APIs; Core NATS is deliberately not a confirmed Transport.

mod clients;
mod config;
mod core;
mod delivery;
mod jetstream;
#[cfg(feature = "host-native-ack")]
mod native_ack;
#[cfg(feature = "postgres")]
mod postgres;
mod push;
mod routed_subject;
#[cfg(feature = "postgres")]
pub mod shards;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine;

pub use async_nats::jetstream::consumer::pull::Config as ConsumerConfig;
pub use async_nats::jetstream::consumer::push::Config as PushConfig;
pub use async_nats::jetstream::consumer::{DeliverPolicy, ReplayPolicy};
pub use async_nats::jetstream::stream::{Config as StreamConfig, RetentionPolicy, StorageType};
pub use async_nats::{ConnectOptions, HeaderMap};
pub use clients::Clients;
pub use config::{Bounds, Error, Route, Source, validate_subject};
pub use core::{Core, CoreMessage, CoreReceiver};
pub use delivery::{HeldMessage, Position};
pub use jetstream::{
    JetStream, Provision, PublishOptions, Receipt, Receiver, ScheduleOptions, ScheduleResult,
};
#[cfg(feature = "host-native-ack")]
pub use native_ack::{NativeAck, NativeAckSettings, NativeDisposition, NativeMessage};
#[cfg(feature = "postgres")]
pub use postgres::{PostgresRoute, PostgresScheduleError, PostgresScheduler, ScheduledSend};
pub use push::{PushDelivery, PushReceiver};
pub use routed_subject::SubjectPublisher;
