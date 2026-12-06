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
mod offsets;
mod publisher;
#[cfg(feature = "raw-json")]
mod raw_json;
mod receiver;
mod record;
mod retry;
mod schema;
mod topology;

#[cfg(feature = "cloudevents")]
pub use cloud_event::{CloudEventFormat, CloudEventRecord};
pub use config::{ClientSettings, Limits, Topic};
pub use consumer_config::{
    CommitStrategy, ConfigurationWarning, ConsumerSettings, Membership, ResolvedConsumerConfig,
};
pub use error::Error;
pub use failure::{Failure, FailureHandoff};
pub use publisher::{Publication, Publisher};
#[cfg(feature = "raw-json")]
pub use raw_json::{ForeignScope, RawJson};
pub use receiver::{Received, Receiver, Settlement};
pub use record::{Header, Record};
pub use retry::{RetryListener, RetryPlacement, RetryPlan};
pub use schema::SchemaFrame;
pub use topology::{Admin, TopicSpec, TopologyOutcome, TopologyResult};
