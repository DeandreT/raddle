//! gRPC transport for native Raddle envelopes, separate from application RPCs.

mod client;
#[cfg(feature = "messaging")]
mod messaging;
mod server;

/// Standard protobuf methods for a native Raddle gRPC peer.
#[allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]
pub mod protocol {
    tonic::include_proto!("raddle.peer.v1");
}

pub use client::{PeerClient, PeerEndpoint, PeerError};
#[cfg(feature = "messaging")]
pub use messaging::BusPeerConsumer;
pub use server::{PeerBuilder, PeerConsumer, PeerReceiver, PeerService};

use raddle::wire::EnvelopeLimits;

/// Maximum number of independently acknowledged envelopes in a single call.
pub const MAX_BATCH_MEMBERS: usize = 64;

/// The receiver's declared custody result for an individual message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Delivery {
    /// Custody completed; durability depends on where the consumer committed it.
    Accepted,
    /// No confirmation: the sender retains the original message for retry.
    Retry,
    /// The message was permanently refused.
    Rejected,
}

fn limits() -> EnvelopeLimits {
    EnvelopeLimits {
        max_bytes: crate::MAX_MESSAGE_BYTES - 256,
        ..EnvelopeLimits::default()
    }
}
