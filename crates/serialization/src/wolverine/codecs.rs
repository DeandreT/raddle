//! Opt-in bounded Newtonsoft.Json reference-graph codec (`H2`/`C2`) and gated
//! MemoryPack media marker (`C4`).
//!
//! Native `raddle_serialization::Json` intentionally forbids `$type`, `$id`,
//! and `$ref` graph semantics. Endpoints explicitly opting into Wolverine's
//! `NewtonsoftSerializer` / `WolverineFx.Http.Newtonsoft` profile may configure
//! [`NewtonsoftGraphPolicy`] with an explicit `$type` allowlist and strict DAG,
//! depth, and node expansion limits. Cyclic graphs and unallowlisted `$type`
//! strings are always rejected before model construction.
//!
//! `binary/memorypack` (`C4`) remains gated until pinned `MemoryPack 1.21.3`
//! golden wire vectors are captured in Stage P2-B.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::{BodyCodec, Error, Json, Limits};

use super::WolverineError;

/// Media type declared by `WolverineFx.MemoryPack` (`C4`, gated pending
/// `MemoryPack 1.21.3` golden wire vector capture).
pub const MEMORYPACK_CONTENT_TYPE: &str = "binary/memorypack";

/// Default maximum nesting depth for bounded Newtonsoft graph normalization.
pub const NEWTONSOFT_DEFAULT_MAX_DEPTH: usize = 32;

/// Default maximum emitted JSON value nodes after `$ref` DAG expansion.
pub const NEWTONSOFT_DEFAULT_MAX_NODES: usize = 4_096;

/// Default maximum `$id` reference definitions per payload.
pub const NEWTONSOFT_DEFAULT_MAX_REFERENCES: usize = 1_024;

/// Explicit opt-in policy for decoding bounded `Newtonsoft.Json` reference
/// graphs (`$id`, `$ref`, `$values`, and allowlisted `$type` strings).
///
/// By default `allowed_types` is empty: any `$type` property on the wire fails
/// closed with [`WolverineError::Unsupported`] unless explicitly allowlisted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewtonsoftGraphPolicy {
    allowed_types: BTreeSet<String>,
    max_depth: usize,
    max_nodes: usize,
    max_references: usize,
    allow_dollar_values: bool,
}

impl Default for NewtonsoftGraphPolicy {
    fn default() -> Self {
        Self {
            allowed_types: BTreeSet::new(),
            max_depth: NEWTONSOFT_DEFAULT_MAX_DEPTH,
            max_nodes: NEWTONSOFT_DEFAULT_MAX_NODES,
            max_references: NEWTONSOFT_DEFAULT_MAX_REFERENCES,
            allow_dollar_values: true,
        }
    }
}

impl NewtonsoftGraphPolicy {
    /// Creates a policy with conservative defaults and an empty `$type` allowlist.
    pub fn new() -> Self {
        Self::default()
    }

    /// Explicitly allows one exact CLR `$type` discriminator string.
    pub fn allow_type(&mut self, clr_type: &str) -> Result<(), WolverineError> {
        if clr_type.is_empty() || clr_type.len() > 512 || clr_type.chars().any(char::is_control) {
            return Err(WolverineError::Configuration);
        }
        self.allowed_types.insert(clr_type.to_owned());
        Ok(())
    }

    /// Overrides the depth, expanded node, and `$id` table limits.
    pub fn with_limits(
        mut self,
        max_depth: usize,
        max_nodes: usize,
        max_references: usize,
    ) -> Result<Self, WolverineError> {
        self.max_depth = max_depth;
        self.max_nodes = max_nodes;
        self.max_references = max_references;
        self.validate()?;
        Ok(self)
    }

    /// Controls whether `Newtonsoft.Json` `$values` array wrappers are unwrapped.
    pub fn with_dollar_values(mut self, allow: bool) -> Self {
        self.allow_dollar_values = allow;
        self
    }

    /// Validates that configured limits are non-zero and bounded.
    pub fn validate(&self) -> Result<(), WolverineError> {
        if self.max_depth == 0
            || self.max_depth > 128
            || self.max_nodes == 0
            || self.max_references == 0
        {
            return Err(WolverineError::Configuration);
        }
        Ok(())
    }
}

/// Normalizes a bounded `Newtonsoft.Json` graph document (`$id`/`$ref`/
/// `$values`/allowlisted `$type`) into a plain canonical JSON [`Value`].
///
/// Rejects duplicate JSON keys, unlisted `$type` strings, unknown `$` metadata
/// keys, duplicate or dangling `$id`/`$ref`, cyclic graphs, protected Raddle
/// payload markers, and expansion exceeding configured depth or node bounds.
pub fn normalize_newtonsoft_graph_to_value(
    bytes: &[u8],
    policy: &NewtonsoftGraphPolicy,
    limits: Limits,
) -> Result<Value, WolverineError> {
    policy.validate()?;
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let raw = crate::codecs::json_value(bytes, limits)?;
    let mut ids: BTreeMap<&str, &Value> = BTreeMap::new();
    collect_ids(&raw, 1, policy, &mut ids)?;
    let mut active_refs: BTreeSet<&str> = BTreeSet::new();
    let mut emitted_nodes = 0usize;
    let expanded = expand_value(&raw, &ids, &mut active_refs, &mut emitted_nodes, 1, policy)?;
    crate::protection::plaintext(&expanded)?;
    limits.value(&expanded)?;
    Ok(expanded)
}

/// Normalizes a bounded `Newtonsoft.Json` graph document into plain UTF-8 JSON
/// bytes suitable for typed `serde_json` deserialization.
pub fn normalize_newtonsoft_graph_to_json(
    bytes: &[u8],
    policy: &NewtonsoftGraphPolicy,
    limits: Limits,
) -> Result<Vec<u8>, WolverineError> {
    let value = normalize_newtonsoft_graph_to_value(bytes, policy, limits)?;
    let encoded = serde_json::to_vec(&value).map_err(|_| WolverineError::Projection)?;
    limits.encoded(&encoded)?;
    Ok(encoded)
}

/// Opt-in [`BodyCodec`] for `application/json` endpoints that receive bounded
/// `Newtonsoft.Json` reference graphs (`H2`/`C2`).
#[derive(Clone, Debug)]
pub struct NewtonsoftGraphCodec {
    policy: NewtonsoftGraphPolicy,
}

impl NewtonsoftGraphCodec {
    /// Builds a codec governed by an explicit [`NewtonsoftGraphPolicy`].
    pub fn new(policy: NewtonsoftGraphPolicy) -> Result<Self, WolverineError> {
        policy.validate()?;
        Ok(Self { policy })
    }

    /// Borrows the active graph policy.
    pub fn policy(&self) -> &NewtonsoftGraphPolicy {
        &self.policy
    }
}

impl<M: Serialize + DeserializeOwned> BodyCodec<M> for NewtonsoftGraphCodec {
    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn encode(&self, message: &M, limits: Limits) -> Result<Vec<u8>, Error> {
        Json.encode(message, limits)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<M, Error> {
        let value = normalize_newtonsoft_graph_to_value(bytes, &self.policy, limits)
            .map_err(to_serialization_error)?;
        serde_json::from_value(value).map_err(|_| Error::Malformed)
    }
}

fn collect_ids<'a>(
    value: &'a Value,
    depth: usize,
    policy: &NewtonsoftGraphPolicy,
    ids: &mut BTreeMap<&'a str, &'a Value>,
) -> Result<(), WolverineError> {
    if depth > policy.max_depth {
        return Err(WolverineError::Limits);
    }
    match value {
        Value::Array(items) => {
            for item in items {
                collect_ids(item, depth + 1, policy, ids)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            if let Some(ref_val) = map.get("$ref") {
                if map.len() != 1 || ref_val.as_str().is_none_or(str::is_empty) {
                    return Err(WolverineError::Malformed);
                }
                return Ok(());
            }

            let mut has_dollar_values = false;
            for (key, val) in map {
                if key.starts_with('$') {
                    match key.as_str() {
                        "$id" => {
                            let id = val
                                .as_str()
                                .filter(|s| !s.is_empty())
                                .ok_or(WolverineError::Malformed)?;
                            if ids.contains_key(id) {
                                return Err(WolverineError::Malformed);
                            }
                            if ids.len() >= policy.max_references {
                                return Err(WolverineError::Limits);
                            }
                            ids.insert(id, value);
                        }
                        "$type" => {
                            let ty = val
                                .as_str()
                                .filter(|s| !s.is_empty())
                                .ok_or(WolverineError::Malformed)?;
                            if !policy.allowed_types.contains(ty) {
                                return Err(WolverineError::Unsupported);
                            }
                        }
                        "$values" if policy.allow_dollar_values => {
                            if !val.is_array() {
                                return Err(WolverineError::Malformed);
                            }
                            has_dollar_values = true;
                        }
                        _ => return Err(WolverineError::Malformed),
                    }
                }
            }

            if has_dollar_values {
                for key in map.keys() {
                    if !matches!(key.as_str(), "$values" | "$id" | "$type") {
                        return Err(WolverineError::Malformed);
                    }
                }
                if let Some(Value::Array(items)) = map.get("$values") {
                    for item in items {
                        collect_ids(item, depth + 1, policy, ids)?;
                    }
                }
                return Ok(());
            }

            for (key, val) in map {
                if !key.starts_with('$') {
                    collect_ids(val, depth + 1, policy, ids)?;
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn expand_value<'a>(
    value: &'a Value,
    ids: &BTreeMap<&'a str, &'a Value>,
    active_refs: &mut BTreeSet<&'a str>,
    emitted_nodes: &mut usize,
    depth: usize,
    policy: &NewtonsoftGraphPolicy,
) -> Result<Value, WolverineError> {
    if depth > policy.max_depth {
        return Err(WolverineError::Limits);
    }
    *emitted_nodes = emitted_nodes.checked_add(1).ok_or(WolverineError::Limits)?;
    if *emitted_nodes > policy.max_nodes {
        return Err(WolverineError::Limits);
    }

    match value {
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(expand_value(
                    item,
                    ids,
                    active_refs,
                    emitted_nodes,
                    depth + 1,
                    policy,
                )?);
            }
            Ok(Value::Array(out))
        }
        Value::Object(map) => {
            if let Some(ref_id) = map.get("$ref").and_then(Value::as_str) {
                let target = ids.get(ref_id).ok_or(WolverineError::Malformed)?;
                if active_refs.contains(ref_id) {
                    return Err(WolverineError::Projection);
                }
                return expand_value(target, ids, active_refs, emitted_nodes, depth + 1, policy);
            }

            let self_id = map.get("$id").and_then(Value::as_str);
            if let Some(id) = self_id
                && !active_refs.insert(id)
            {
                return Err(WolverineError::Projection);
            }

            let result = if let Some(Value::Array(items)) = map.get("$values") {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(expand_value(
                        item,
                        ids,
                        active_refs,
                        emitted_nodes,
                        depth + 1,
                        policy,
                    )?);
                }
                Ok(Value::Array(out))
            } else {
                let mut out = Map::new();
                for (key, val) in map {
                    if key.starts_with('$') {
                        continue;
                    }
                    let expanded =
                        expand_value(val, ids, active_refs, emitted_nodes, depth + 1, policy)?;
                    out.insert(key.clone(), expanded);
                }
                Ok(Value::Object(out))
            };

            if let Some(id) = self_id {
                active_refs.remove(id);
            }
            result
        }
        other => Ok(other.clone()),
    }
}

fn to_serialization_error(error: WolverineError) -> Error {
    match error {
        WolverineError::Limits => Error::Limits,
        WolverineError::Malformed => Error::Malformed,
        WolverineError::Unsupported => Error::Unsupported,
        WolverineError::Configuration => Error::Configuration,
        WolverineError::Projection => Error::Projection,
        WolverineError::UnsupportedProtection => Error::UnsupportedProtection,
        WolverineError::Reserved | WolverineError::UnallowlistedReplyUri => Error::Reserved,
    }
}
