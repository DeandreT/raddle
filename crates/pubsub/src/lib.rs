//! Bounded Google Pub/Sub publishing and pull intake into the PostgreSQL inbox.

mod config;
mod failure;
mod publisher;
mod subscriber;
mod topology;
mod transport;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine;

#[allow(dead_code, missing_docs, clippy::all)]
mod protocol {
    tonic::include_proto!("google.pubsub.v1");
}

pub use failure::{Failure, InlineDisposition, InlineOutcome, InlineReport, NativeDeadLetter};
pub use publisher::{PublishError, PublishReceipt, Publisher};
pub use subscriber::shards::{AssignedTopic, ShardAssignment, ShardError};
pub use subscriber::{Custody, DeliveryReport, Error, StreamingPull, Subscriber};
pub use tonic::Code;
pub use tonic::metadata::AsciiMetadataValue;
pub use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
pub use topology::shards::{TopicShard, TopicShards};
pub use topology::{DeadLetters, Provision, PullDefinition, Topology, TopologyError};
pub use transport::PubsubTransport;
