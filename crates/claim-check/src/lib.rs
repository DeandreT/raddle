//! Bounded, tenant-scoped claim checks for opaque binary payloads.

mod filesystem;
pub mod routing;
mod token;

#[cfg(feature = "azure-blob")]
mod azure_blob;
#[cfg(feature = "hosted-expiry")]
pub mod expiry;
#[cfg(feature = "gcs")]
mod gcs;
#[cfg(feature = "nats")]
mod nats;
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "s3")]
mod s3;
#[cfg(feature = "sqlserver")]
mod sqlserver;
#[cfg(feature = "tcp")]
pub mod tcp;

use std::future::Future;

use chrono::{DateTime, Utc};
use uuid::Uuid;

#[cfg(feature = "azure-blob")]
pub use azure_blob::AzureBlob;
pub use filesystem::{Filesystem, Sweep, SweepProgress};
#[cfg(feature = "gcs")]
pub use gcs::Gcs;
#[cfg(feature = "nats")]
pub use nats::{Nats, NatsScan, NatsSweep};
#[cfg(feature = "postgres")]
pub use postgres::Postgres;
#[cfg(feature = "s3")]
pub use s3::{S3, S3Sweep};
#[cfg(feature = "sqlserver")]
pub use sqlserver::SqlServer;
pub use token::{Authority, Tenant, Token};

/// Classifies failures without exposing the payload, storage key, or credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid store configuration, tenant, MIME type or size.
    #[error("invalid claim-check configuration or payload")]
    Invalid,
    /// Token framing, authentication or scope did not match.
    #[error("claim-check token refused")]
    Token,
    /// The referenced payload was not found.
    #[error("claim-check payload unavailable")]
    Missing,
    /// The retention window ended and the referenced payload is no longer available.
    #[error("claim-check payload expired")]
    Expired,
    /// Stored bytes or metadata do not match the issued token.
    #[error("claim-check payload integrity check failed")]
    Corrupt,
    /// Storage explicitly rejected the operation.
    #[error("claim-check storage rejected the operation")]
    Rejected,
    /// The storage outcome or read availability cannot be confirmed.
    #[error("claim-check storage outcome is uncertain")]
    Uncertain,
}

/// One immutable object write. Reuse every field when retrying.
#[derive(Clone, Copy)]
pub struct Put<'a> {
    /// Stable operation identity, such as the original envelope ID.
    pub id: Uuid,
    /// Original body bytes.
    pub bytes: &'a [u8],
    /// MIME type; the store preserves its spelling.
    pub content_type: &'a str,
    /// Do not sweep before this instant. Allow for delivery retries and DLQ replay.
    pub retain_until: DateTime<Utc>,
}

/// Authenticated claim payload, including original MIME type.
#[derive(Clone, Eq, PartialEq)]
pub struct Payload {
    /// Exact original bytes.
    pub bytes: Vec<u8>,
    /// Exact validated MIME type.
    pub content_type: String,
}

/// Persistent immutable binary objects. Tenant is independently authenticated by the application.
pub trait Store: Send + Sync {
    /// Stores the object atomically and returns its signed, scope-bound capability.
    fn put(
        &self,
        tenant: &Tenant,
        put: Put<'_>,
    ) -> impl Future<Output = Result<Token, Error>> + Send;

    /// Loads and checks the bounded object without deleting it or extending retention.
    fn load(
        &self,
        tenant: &Tenant,
        token: &Token,
    ) -> impl Future<Output = Result<Payload, Error>> + Send;

    /// Removes a verified object if present. Invoke only when custody and replay policy permit it.
    fn delete(
        &self,
        tenant: &Tenant,
        token: &Token,
    ) -> impl Future<Output = Result<(), Error>> + Send;
}
#[cfg(feature = "message-data")]
pub mod message_data;
