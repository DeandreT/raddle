//! Bounded Google Pub/Sub pull intake into the native PostgreSQL inbox.

mod subscriber;

#[allow(dead_code, missing_docs, clippy::all)]
mod protocol {
    tonic::include_proto!("google.pubsub.v1");
}

pub use subscriber::{Custody, DeliveryReport, Error, StreamingPull, Subscriber};
pub use tonic::Code;
pub use tonic::metadata::AsciiMetadataValue;
pub use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
