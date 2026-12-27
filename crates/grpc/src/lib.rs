//! Authenticated, typed local requests over the standard protobuf gRPC protocol.
//!
//! Applications own listeners, TLS, credential verification and task lifetimes.
//! Only explicitly registered wire contracts reach the normal bounded runtime.

mod authenticated;
mod client;
mod completion;
mod diagnostics;
mod error;
mod json;
#[cfg(feature = "messaging")]
mod logical;
mod middleware;
pub mod peer;
#[cfg(feature = "postgres-agent")]
pub mod postgres_agent;
mod principal;
mod registry;
mod rich_status;
mod rpc_context;
#[cfg(feature = "messaging")]
mod scoped;
mod server;
mod telemetry;
mod tenant;
mod typed;
mod typed_client;

/// Generated protobuf messages and interoperable Tonic clients/servers.
#[allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]
pub mod protocol;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine_interop;

pub use authenticated::Authenticated;
pub use client::GrpcClient;
pub use diagnostics::{RegisteredContract, RpcEndpoint, RpcShape};
pub use error::{ClientError, ConfigurationError};
#[cfg(feature = "messaging")]
pub use logical::LogicalRpcStore;
pub use middleware::{UnaryMethod, UnaryMiddleware};
pub use principal::{AuthenticationError, AuthenticationFuture, Authenticator, Principal};
pub use registry::GrpcBuilder;
pub use rich_status::{ErrorPolicy, Rejection, RichDetail, google_rpc};
pub use rpc_context::RpcContext;
pub use server::{
    GrpcService, INVOKE_PATH, MAX_HEADER_BYTES, MAX_HEADERS, MAX_JSON_BYTES, MAX_MESSAGE_BYTES,
};
pub use tenant::{MissingTenant, TenantSelection};
pub use typed::{GrpcInput, GrpcStream, TypedGrpc, TypedService};
pub use typed_client::{ClientStream, GrpcCall, RpcFailure, RpcFailureKind};
