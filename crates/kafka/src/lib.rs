//! Native Kafka delivery with explicit broker acceptance and custody boundaries.
//!
//! Positive production receipts are Kafka delivery reports, not merely native
//! queue admission. Kafka idempotent production does not deduplicate separate
//! application resubmissions. Durable consumers must retain original identities.

mod config;
mod consumer_config;
mod context;
mod error;
#[cfg(feature = "listener")]
mod listener;
mod offsets;
mod publisher;
mod receiver;
mod record;
#[cfg(feature = "listener")]
mod record_identity;
#[cfg(feature = "replay")]
mod replay;
#[cfg(feature = "replay")]
mod replay_command;
mod topology;

pub use config::{ClientSettings, Limits, Topic};
pub use consumer_config::{
    CommitStrategy, ConfigurationWarning, ConsumerSettings, Membership, ResolvedConsumerConfig,
};
pub use error::Error;
#[cfg(feature = "listener")]
pub use listener::{Listener, ListenerError};
pub use publisher::{Publication, Publisher};
pub use receiver::{Received, Receiver, Settlement};
pub use record::{Header, Record};
#[cfg(feature = "replay")]
pub use replay::{
    ReplayError, ReplayReport, ReplayRequest, TopicReplayReport, TopicReplayRequest, replay,
    replay_topic,
};
#[cfg(feature = "replay")]
pub use replay_command::{REPLAY_USAGE, ReplayCommand, ReplayCommandError, ReplayTarget};
pub use topology::{Admin, TopicSpec, TopologyOutcome, TopologyResult};
