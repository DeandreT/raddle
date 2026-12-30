use std::{collections::BTreeMap, time::Duration};

use crate::{Durability, MultiplexedConnection};

/// Server settings observed through a typed store's multiplexer at check time.
/// These do not guarantee replication, successful disk writes or future settings.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorePolicy {
    /// Effective `maxmemory-policy`. Volatile policies can still evict TTL documents.
    pub eviction_policy: String,
    /// Whether the append-only log is enabled.
    pub append_only: bool,
    /// Effective `appendfsync`, relevant when the append-only log is enabled.
    pub append_fsync: String,
    /// Effective `save` schedule. Empty means no automatic RDB save points.
    pub save: String,
}

impl StorePolicy {
    /// Whether memory pressure can evict even a key without a TTL.
    pub fn can_evict_unexpiring_keys(&self) -> bool {
        self.eviction_policy.starts_with("allkeys-")
    }

    /// Whether either AOF or scheduled RDB snapshots are configured.
    pub fn persistence_configured(&self) -> bool {
        self.append_only || !self.save.trim().is_empty()
    }

    fn from_settings(
        mut settings: BTreeMap<String, String>,
        required: Durability,
    ) -> Result<Self, StorePolicyError> {
        let mut take = |name| settings.remove(name).ok_or(StorePolicyError::Unavailable);
        let observed = Self {
            eviction_policy: take("maxmemory-policy")?,
            append_only: match take("appendonly")?.as_str() {
                "yes" => true,
                "no" => false,
                _ => return Err(StorePolicyError::Unavailable),
            },
            append_fsync: take("appendfsync")?,
            save: take("save")?,
        };
        if required.accepts(
            &observed.eviction_policy,
            observed.append_only,
            &observed.append_fsync,
        ) {
            Ok(observed)
        } else {
            Err(StorePolicyError::Mismatch { required, observed })
        }
    }
}

/// Redacted startup diagnostics. An unavailable setting is not evidence of loss.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StorePolicyError {
    /// The server denied the probe, timed out or returned incomplete settings.
    #[error("could not read Redis store policy")]
    Unavailable,
    /// The observed server does not meet the requested native durability level.
    #[error("Redis store policy does not meet {required:?}: {observed:?}")]
    Mismatch {
        /// Requested durability level.
        required: Durability,
        /// Settings returned by the selected server.
        observed: StorePolicy,
    },
}

pub(crate) async fn check(
    connection: &MultiplexedConnection,
    timeout: Duration,
    required: Durability,
) -> Result<StorePolicy, StorePolicyError> {
    let mut command = redis::cmd("CONFIG");
    command
        .arg("GET")
        .arg(&["maxmemory-policy", "appendonly", "appendfsync", "save"]);
    let settings = tokio::time::timeout(timeout, command.query_async(&mut connection.clone()))
        .await
        .map_err(|_| StorePolicyError::Unavailable)?
        .map_err(|_| StorePolicyError::Unavailable)?;
    StorePolicy::from_settings(settings, required)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_store_policy_distinguishes_snapshot_only_unavailable_and_strict_aof() {
        let mut settings = BTreeMap::from([
            ("maxmemory-policy".into(), "volatile-lru".into()),
            ("appendonly".into(), "no".into()),
            ("appendfsync".into(), "everysec".into()),
            ("save".into(), "900 1".into()),
        ]);
        let check = |settings: &BTreeMap<String, String>, required| {
            StorePolicy::from_settings(settings.clone(), required)
        };
        let Ok(snapshot) = check(&settings, Durability::Volatile) else {
            panic!("valid snapshot settings");
        };
        assert!(!snapshot.can_evict_unexpiring_keys());
        assert!(snapshot.persistence_configured());
        settings.insert("maxmemory-policy".into(), "noeviction".into());
        assert!(matches!(
            check(&settings, Durability::AppendOnly),
            Err(StorePolicyError::Mismatch { .. })
        ));
        settings.insert("save".into(), String::new());
        assert!(check(&settings, Durability::Volatile).is_ok_and(|p| !p.persistence_configured()));
        settings.insert("appendonly".into(), "yes".into());
        assert!(check(&settings, Durability::AppendOnly).is_ok());
        assert!(matches!(
            check(&settings, Durability::FsyncAlways),
            Err(StorePolicyError::Mismatch { .. })
        ));
        settings.insert("appendfsync".into(), "always".into());
        assert!(check(&settings, Durability::FsyncAlways).is_ok());
        settings.insert("maxmemory-policy".into(), "allkeys-lfu".into());
        assert!(
            matches!(check(&settings, Durability::AppendOnly), Err(StorePolicyError::Mismatch { observed, .. }) if observed.can_evict_unexpiring_keys() && observed.persistence_configured())
        );
        for key in settings.keys() {
            let mut partial = settings.clone();
            partial.remove(key);
            assert!(matches!(
                check(&partial, Durability::Volatile),
                Err(StorePolicyError::Unavailable)
            ));
        }
    }
}
