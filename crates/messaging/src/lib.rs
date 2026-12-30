//! Application messaging with explicit trust, task ownership and transaction boundaries.
//!
//! The low-level `raddle::Runtime` remains caller-polled and does not interpret
//! returned effects. This crate opts into managed application behavior explicitly.

mod attempt_telemetry;
mod bus;
pub use bus::actors;
pub use bus::diagnostics;
#[cfg(feature = "serialization-rpc")]
mod codec_rpc;
pub mod composition;
mod context;
mod durable;
mod durable_policy;
mod early_response;
pub mod effects;
#[cfg(feature = "endpoint-metrics")]
mod endpoint_metrics;
pub mod endpoint_policy;
pub mod event_relay;
mod exception_hooks;
mod fault_labels;
pub mod handler_routing;
mod heartbeat;
mod ingress;
mod policy;
mod policy_queue;
mod queue;
#[cfg(feature = "rabbitmq-durable-shards")]
mod rabbit_companion;
#[cfg(feature = "rabbitmq-agent-control")]
mod rabbit_control;
#[cfg(feature = "rabbitmq-postgres-recovery")]
mod rabbit_recovery;
#[cfg(feature = "rabbitmq-receive")]
mod receive_telemetry;
mod request_reply;
pub mod routing;
pub mod scoped;
mod shared_rate_limits;
mod start_audit;
pub mod tracking;
mod wiretap;

pub use attempt_telemetry::AttemptFailureTrace;
#[cfg(feature = "rabbitmq-receive")]
pub use bus::RabbitNativeAck;
#[cfg(feature = "rabbitmq-native-ack")]
pub use bus::RabbitShardListener;
pub use bus::ScopedRegistration;
pub use bus::{AssignedNativeAck, NativeAckIngress, NativeAckProvider};
pub use bus::{
    BusBuilder, BusError, DeliveryExpiration, DeliveryOptions, EndpointUriError, HeaderChanges,
    InlineIngress, InvokeError, InvokeOptions, LocalBroadcast, MessageBus, MissingResponse,
    OutboxTransport, ReceiveAdmission, ReceivingEndpoint, RemoteInvoker, ReturnedMessages,
    TopicDeliveryOptions,
};
pub use bus::{InputStream, LocalStream, StreamError, StreamOptions};
#[cfg(feature = "rabbitmq-hosted-system")]
pub use bus::{RabbitHostError, RabbitReplyAddress, RabbitReplyRoute, RabbitReplySettings};
#[cfg(feature = "serialization-rpc")]
pub use codec_rpc::SelectedRpc;
pub use context::{
    Cancellation, HeaderError, MessageContext, TenantCase, TenantPolicy, TrustedOrigin,
};
pub use durable::{DurableControl, DurableEndpoint};
pub use early_response::{EarlyReply, EarlyResponse, with_early_response};
#[cfg(feature = "endpoint-metrics")]
pub use endpoint_metrics::EndpointMetrics;
pub use exception_hooks::ExceptionHooks;
pub use fault_labels::FaultLabels;
pub use heartbeat::{ApplicationHeartbeat, HeartbeatPolicy};
pub use ingress::{IngressDecoder, IngressError, JsonIngress};
pub use policy::EndpointPolicies;
pub use policy_queue::{PolicyQueue, PolicyQueueBuilder, PolicyQueueRunner, PolicyTimeout};
pub use queue::{
    LocalQueue, PartitionWaitingDepth, QueueError, QueueMode, QueueRunner, QueueSettings,
    QueueSnapshot,
};
#[cfg(feature = "rabbitmq-durable-shards")]
pub use rabbit_companion::{RabbitCompanion, RabbitCompanionError};
#[cfg(feature = "rabbitmq-agent-control")]
pub use rabbit_control::{RabbitAgentStart, RabbitAgentStartRefused, RabbitAgentStarted};
#[cfg(feature = "rabbitmq-postgres-recovery")]
pub use rabbit_recovery::attach_rabbit_dead_letter_recovery;
pub use raddle::transport::ReceiveIdempotency;
pub use request_reply::{CommandCompleted, RemoteResponder, ReplyHubInvoker};
pub use shared_rate_limits::SharedRateLimits;
pub use start_audit::MessageStartAudit;
pub use wiretap::{EndpointObservation, ObservedOperation};

/// Boxed only at a reusable asynchronous extension boundary, never through `Any`.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
