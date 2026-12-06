//! Application messaging with explicit trust, task ownership and transaction boundaries.
//!
//! The low-level `raddle::Runtime` remains caller-polled and does not interpret
//! returned effects. This crate opts into managed application behavior explicitly.

mod attempt_telemetry;
mod bus;
#[cfg(feature = "serialization-rpc")]
mod codec_rpc;
pub mod composition;
mod context;
mod durable;
mod durable_policy;
pub mod effects;
#[cfg(feature = "endpoint-metrics")]
mod endpoint_metrics;
pub mod handler_routing;
mod ingress;
mod policy;
mod policy_queue;
mod queue;
mod request_reply;
pub mod routing;
pub mod scoped;

pub use bus::ScopedRegistration;
pub use bus::{BusBuilder, BusError, InvokeError, InvokeOptions, MessageBus, RemoteInvoker};
mod wiretap;
pub use bus::{InputStream, LocalStream, StreamError, StreamOptions};
#[cfg(feature = "serialization-rpc")]
pub use codec_rpc::SelectedRpc;
pub use context::{Cancellation, HeaderError, MessageContext, TrustedOrigin};
pub use durable::{DurableControl, DurableEndpoint};
#[cfg(feature = "endpoint-metrics")]
pub use endpoint_metrics::EndpointMetrics;
pub use ingress::{IngressDecoder, IngressError, JsonIngress};
pub use policy::EndpointPolicies;
pub use policy_queue::{PolicyQueue, PolicyQueueBuilder, PolicyQueueRunner, PolicyTimeout};
pub use queue::{LocalQueue, QueueError, QueueMode, QueueRunner, QueueSettings, QueueSnapshot};
pub use request_reply::{RemoteResponder, ReplyHubInvoker};
pub use wiretap::{EndpointObservation, ObservedOperation};

/// Boxed only at a reusable asynchronous extension boundary, never through `Any`.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
