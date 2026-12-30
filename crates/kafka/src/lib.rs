//! Native Kafka delivery with explicit broker acceptance and custody boundaries.
//!
//! Positive production receipts are Kafka delivery reports, not merely native
//! queue admission. Kafka idempotent production does not deduplicate separate
//! application resubmissions. Durable consumers must retain original identities.

#[cfg(feature = "cloudevents")]
mod cloud_event;
mod config;
mod consumer_config;
mod context;
mod error;
mod failure;
#[cfg(any(feature = "listener", feature = "raw-json"))]
mod json_headers;
#[cfg(feature = "listener")]
mod listener;
mod observer;
mod offsets;
mod publisher;
#[cfg(feature = "raw-json")]
mod raw_json;
mod receiver;
mod record;
#[cfg(feature = "replay")]
mod replay;
#[cfg(feature = "replay")]
mod replay_command;
mod retry;
mod schema;
mod topology;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine;

#[cfg(feature = "cloudevents")]
pub use cloud_event::{CloudEventFormat, CloudEventRecord};
pub use config::{ClientSettings, Limits, Topic};
pub use consumer_config::{
    CommitStrategy, ConfigurationWarning, ConsumerSettings, Membership, ResolvedConsumerConfig,
};
pub use error::Error;
pub use failure::{Failure, FailureHandoff};
#[cfg(feature = "listener")]
pub use listener::{Listener, ListenerError};
pub use observer::{Observer, ObserverSettings};
pub use publisher::{Publication, Publisher};
#[cfg(feature = "raw-json")]
pub use raw_json::{ForeignScope, RawJson};
#[cfg(all(feature = "listener", feature = "raw-json"))]
pub use receiver::durable_json::DurableJsonListener;
pub use receiver::{Received, Receiver, Settlement};
pub use record::{Header, Record};
#[cfg(feature = "replay")]
pub use replay::{
    ReplayError, ReplayReport, ReplayRequest, TopicReplayReport, TopicReplayRequest, replay,
    replay_topic,
};
#[cfg(feature = "replay")]
pub use replay_command::{REPLAY_USAGE, ReplayCommand, ReplayCommandError, ReplayTarget};
pub use retry::{RetryListener, RetryPlacement, RetryPlan};
pub use schema::SchemaFrame;
pub use topology::{Admin, TopicSpec, TopologyOutcome, TopologyResult};
