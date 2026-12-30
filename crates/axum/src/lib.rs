//! Authenticated HTTP ingress over the existing executor and SQLx durable store.

pub mod admin_diagnostics;
mod api;
mod authentication;
mod binding;
mod caching;
pub mod dead_letters;
#[cfg(feature = "durability-control")]
pub mod durability;
mod error;
mod health;
mod limits;
pub mod native;
#[cfg(feature = "pubsub-push")]
pub mod pubsub;
pub mod push;
mod runtime_health;
#[cfg(feature = "signalr")]
pub mod signalr;
mod specification;
mod streaming;
pub mod transport;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine_interop;

pub use api::{Accepted, Api, ApiBuilder};
pub use authentication::{Authenticated, Authenticator, Permission, Principal};
pub use binding::{HeaderParameter, HttpRequest};
pub use error::{ApiError, ErrorBody, ErrorCode};
pub use limits::RequestLimits;
pub use runtime_health::{ListenerHealth, ListenerPartitionDepth, ListenerState};
pub use streaming::{EventStream, StreamOptions, sse_response, stream_response};
