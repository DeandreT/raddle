//! Explicit native HTTP contracts over the application's existing bounded runtime.
//!
//! Prepare registrations before building the runtime, then mount them in a
//! [`NativeApiBuilder`]. This is not ASP.NET, CLR discovery or Asp.Versioning.
//! Legacy [`crate::ApiBuilder`] contracts and defaults remain unchanged.

mod aggregate;
mod authentication;
mod binding;
mod cache;
mod contract;
mod deduplication;
mod diagnostics;
mod endpoint;
#[cfg(feature = "sqlite-replay")]
mod sqlite_replay;
#[cfg(feature = "sqlite-replay")]
pub use sqlite_replay::SqliteReplayPolicy;
mod input;
mod json_patch;
#[cfg(feature = "mysql-replay")]
mod mysql_replay;
mod offline_openapi;
mod problem;
mod rate;
#[cfg(all(test, feature = "sqlite-replay"))]
mod registration_tests;
mod response;
mod router;
mod session;
mod tenant;
mod version;

pub use aggregate::AggregateRoute;
pub use authentication::AuthenticationFailure;
pub use binding::{BindingPolicy, Parameter, ParameterSource, Parameters, RouteParseFailure};
pub use cache::{CacheEligibility, OutputCache, OutputCachePolicy, ResponseCache};
pub use contract::{BodyMode, EndpointContract, HttpMethod, MultipartLimits, RoutePrefixes};
pub use deduplication::{DeduplicationKey, DeduplicationPolicy};
pub use diagnostics::{
    HttpEndpointDescriptor, HttpForwarding, HttpForwardingMode, HttpForwardingPhase,
    HttpReplayCapability,
};
pub use endpoint::{
    Endpoint, EndpointContext, EndpointEffect, EndpointOutput, EndpointRegistration, ReplayMode,
    ReplayPolicy, ReplayScope,
};
pub use input::{FormData, MultipartReader, RequestInput, UploadedFile};
pub use json_patch::{JsonPatch, PatchOperation};
#[cfg(feature = "mysql-replay")]
pub use mysql_replay::MySqlReplayPolicy;
pub use problem::{Problem, Validation};
pub use rate::{RateAlgorithm, RateLimiter, RatePartition, RatePolicy, RateRejection};
pub use response::{
    EndpointResponse, MissingEntity, MissingResponse, Negotiation, ResourceWriter, ResponseKind,
};
pub use router::NativeApiBuilder;
pub use session::{CookieSession, CookieSessions, CsrfPolicy};
pub use tenant::{Tenancy, TenantAccess, TenantRequest, TenantResolution, TenantSource};
pub use version::{ApiVersion, VersionReader, Versioning};
