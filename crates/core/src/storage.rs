//! Typed storage decisions shared by provider integrations.

mod providers;

pub use providers::{ProviderMap, ProviderSelectionError};

/// The result of a successful store-neutral saga handler.
///
/// The configured store owns the write and its concurrency checks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SagaOutcome {
    /// Save the updated state and keep the saga active.
    Continue,
    /// Finish the saga using the store's completion policy.
    Complete,
}

/// An application refused a saga start or transition. Its state is not saved.
#[derive(Clone, Copy, Debug, thiserror::Error, Eq, PartialEq)]
#[error("saga handler rejected the message")]
pub struct SagaRejected;

/// Pure typed storage decisions. `Store` means update-existing, not implicit upsert.
/// A repository must implement `Upsert` separately or reject it explicitly.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum StorageAction<T> {
    /// Require absence.
    Insert(T),
    /// Require an existing record.
    Update(T),
    /// Store/update an existing record (never silently reinterpret as upsert).
    Store(T),
    /// Explicit insert-or-update, if supported by this repository.
    Upsert(T),
    /// Delete the supplied record identity.
    Delete(T),
    /// Do not perform storage I/O.
    Nothing,
}
