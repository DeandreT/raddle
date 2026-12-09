//! Fixtures built from the application's own native message and handler types.

use std::any::TypeId;
use std::collections::HashMap;

use raddle::wire::{Envelope, WireError, WireMessage};

/// Includes and excludes exact Rust message types before test registration.
/// Multiple versions of one wire contract remain independent types.
pub struct HandlerSelection {
    default: bool,
    overrides: HashMap<TypeId, bool>,
}

impl HandlerSelection {
    /// Includes types unless explicitly excluded.
    pub fn all() -> Self {
        Self {
            default: true,
            overrides: HashMap::new(),
        }
    }

    /// Includes only explicitly selected types.
    pub fn none() -> Self {
        Self {
            default: false,
            overrides: HashMap::new(),
        }
    }

    /// Selects this exact type. The last decision for a type wins.
    pub fn include<M: 'static>(mut self) -> Self {
        self.overrides.insert(TypeId::of::<M>(), true);
        self
    }

    /// Disables this exact type. The last decision for a type wins.
    pub fn exclude<M: 'static>(mut self) -> Self {
        self.overrides.insert(TypeId::of::<M>(), false);
        self
    }

    /// Whether the fixture should register a handler for this type.
    pub fn includes<M: 'static>(&self) -> bool {
        self.overrides
            .get(&TypeId::of::<M>())
            .copied()
            .unwrap_or(self.default)
    }
}

/// Builds a typed fixture envelope in the parent's conversation with a fresh ID.
///
/// The parent's ID is the cause and is the correlation root when the parent
/// has no explicit correlation. This only constructs data; callers submit it
/// through the real entry point with their chosen trusted origin.
pub fn child_message<M: WireMessage>(
    parent: &Envelope,
    message: &M,
) -> Result<Envelope, WireError> {
    let cause = parent.id();
    Envelope::encode(message)?.correlated(parent.correlation_id().unwrap_or(cause), cause)
}
