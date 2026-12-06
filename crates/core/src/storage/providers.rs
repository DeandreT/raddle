use std::{
    any::TypeId,
    collections::{HashMap, hash_map::Entry},
};

use crate::SubscriptionName;

/// A configured storage provider could not be selected.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ProviderSelectionError {
    /// The supplied tenant is not a valid storage key.
    #[error("invalid storage tenant")]
    InvalidTenant,
    /// This provider name is already registered for this type and tenant scope.
    #[error("duplicate storage provider mapping")]
    Duplicate,
    /// The type, tenant or named provider has no eligible mapping.
    #[error("no eligible storage provider")]
    Unmapped,
    /// More than one mapping is eligible and the caller must name a provider.
    #[error("ambiguous storage provider; select one explicitly")]
    Ambiguous,
}

struct TypeMappings<P> {
    shared: HashMap<SubscriptionName, P>,
    tenants: HashMap<String, HashMap<SubscriptionName, P>>,
}

/// Application-owned provider selection by Rust type and trusted tenant.
///
/// An exact tenant mapping set takes precedence over shared mappings for that
/// type. A provider name only selects within that set; failure never falls back
/// to another provider or tenant. The map does not authorize tenants, open
/// stores, or coordinate transactions across providers.
pub struct ProviderMap<P> {
    mappings: HashMap<TypeId, TypeMappings<P>>,
}

impl<P> Default for ProviderMap<P> {
    fn default() -> Self {
        Self {
            mappings: HashMap::new(),
        }
    }
}

impl<P> ProviderMap<P> {
    /// Registers a provider for one type, either shared or specific to a tenant.
    /// A duplicate registration preserves the original provider.
    pub fn register<T: 'static>(
        &mut self,
        name: SubscriptionName,
        tenant: Option<&str>,
        provider: P,
    ) -> Result<(), ProviderSelectionError> {
        if let Some(tenant) = tenant {
            validate_tenant(tenant)?;
        }
        let mappings = self
            .mappings
            .entry(TypeId::of::<T>())
            .or_insert_with(|| TypeMappings {
                shared: HashMap::new(),
                tenants: HashMap::new(),
            });
        let candidates = match tenant {
            Some(tenant) => mappings.tenants.entry(tenant.to_owned()).or_default(),
            None => &mut mappings.shared,
        };
        match candidates.entry(name) {
            Entry::Vacant(entry) => {
                entry.insert(provider);
                Ok(())
            }
            Entry::Occupied(_) => Err(ProviderSelectionError::Duplicate),
        }
    }

    /// Resolves one provider for an independently authorized tenant and type.
    /// With no name, exactly one provider must be eligible.
    pub fn resolve<T: 'static>(
        &self,
        tenant: &str,
        name: Option<&SubscriptionName>,
    ) -> Result<&P, ProviderSelectionError> {
        validate_tenant(tenant)?;
        let mappings = self
            .mappings
            .get(&TypeId::of::<T>())
            .ok_or(ProviderSelectionError::Unmapped)?;
        let candidates = mappings.tenants.get(tenant).unwrap_or(&mappings.shared);
        if let Some(name) = name {
            return candidates.get(name).ok_or(ProviderSelectionError::Unmapped);
        }
        if candidates.len() > 1 {
            return Err(ProviderSelectionError::Ambiguous);
        }
        candidates
            .values()
            .next()
            .ok_or(ProviderSelectionError::Unmapped)
    }
}

fn validate_tenant(tenant: &str) -> Result<(), ProviderSelectionError> {
    if tenant.is_empty() || tenant.len() > 128 || tenant.chars().any(char::is_control) {
        return Err(ProviderSelectionError::InvalidTenant);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_and_tenant_selection_are_independent_for_each_type() {
        let first = SubscriptionName::try_new("first").unwrap_or_else(|error| panic!("{error}"));
        let second = SubscriptionName::try_new("second").unwrap_or_else(|error| panic!("{error}"));
        let mut map = ProviderMap::default();
        assert_eq!(map.register::<u32>(first.clone(), None, 1), Ok(()));
        assert_eq!(map.register::<u32>(second.clone(), None, 2), Ok(()));
        assert_eq!(map.register::<u32>(first.clone(), Some("north"), 3), Ok(()));
        assert_eq!(map.register::<u32>(first.clone(), Some("south"), 4), Ok(()));
        assert_eq!(map.register::<u64>(second.clone(), None, 5), Ok(()));
        assert_eq!(
            map.register::<u32>(first.clone(), Some("north"), 6),
            Err(ProviderSelectionError::Duplicate)
        );
        assert_eq!(
            map.register::<u32>(first.clone(), Some("\n"), 7),
            Err(ProviderSelectionError::InvalidTenant)
        );
        assert_eq!(map.resolve::<u32>("north", None), Ok(&3));
        assert_eq!(map.resolve::<u32>("south", Some(&first)), Ok(&4));
        assert_eq!(map.resolve::<u64>("north", None), Ok(&5));
        assert_eq!(
            map.resolve::<u32>("north", Some(&second)),
            Err(ProviderSelectionError::Unmapped)
        );
        assert_eq!(
            map.resolve::<u32>("east", None),
            Err(ProviderSelectionError::Ambiguous)
        );
        assert_eq!(map.resolve::<u32>("east", Some(&second)), Ok(&2));
        assert_eq!(
            map.resolve::<i32>("north", None),
            Err(ProviderSelectionError::Unmapped)
        );
    }
}
