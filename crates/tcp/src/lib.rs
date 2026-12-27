//! Native TCP framing with explicit receiver custody and caller-owned lifetimes.
//!
//! Raw TCP provides neither encryption nor peer authentication. Only use this
//! adapter on an independently secured network. The default wire format is
//! raddle-native. Acknowledgements attest only to declared custody, not durable
//! storage unless the consumer commits it.

mod codec;
mod config;
mod framing;
mod publisher;
mod receiver;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine;

pub use config::{Endpoint, Error, Limits};
pub use publisher::{Publisher, Receipt};
pub use receiver::{Consumer, Delivery, Peer, Receiver};
