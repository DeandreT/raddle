//! Typed storage decisions shared by provider integrations.

mod providers;

pub use providers::{ProviderMap, ProviderSelectionError};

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
