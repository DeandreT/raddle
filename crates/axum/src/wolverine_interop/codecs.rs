//! Opt-in body-codec profiles (`C1`–`C5`) and endpoint binding builders for Wolverine V6.62.0.
//!
//! - **C1 (`application/json`):** Strict `System.Text.Json`-compatible UTF-8 JSON (`Json`).
//! - **C2 / H2 (`application/json`):** Restricted `Newtonsoft.Json` shared-reference graph
//!   translator allowlisting only `Interop.Note, Phase2.Contracts` (`$type`/`$id`/`$ref`).
//! - **C3 (`binary/messagepack`):** Strict container-checked MessagePack for the three declared
//!   aliases (`[Key(0)]` positional array, pinned record positional array, and property-name map).
//! - **C4 (`binary/memorypack`):** Golden-wire-gated `BodyCodec` that fails closed until verified
//!   `MemoryPack 1.21.3` byte vectors are explicitly supplied (zero guessed headers, zero JSON
//!   fallback).
//! - **C5 (`binary/protobuf`):** Bounded raw proto3 wire codec for `TestProtobufMessage`
//!   (`string name = 1`, tag `0x0a`) and `TestProtobufReply`, refusing zero-byte reads while
//!   preserving all-default write asymmetry and safely ignoring unknown fields.

use std::collections::BTreeMap;
use std::sync::Arc;

use raddle_serialization::wolverine::codecs::normalize_newtonsoft_graph_to_value;
use raddle_serialization::wolverine::{
    MEMORYPACK_CONTENT_TYPE, MemoryPackCodec, NewtonsoftGraphPolicy, ReplyUriAllowlist,
    WolverineAliasRegistry, WolverineEndpointBinding, WolverineError, WolverineJsonProfile,
    WolverineLimits,
};
use raddle_serialization::{
    BodyCodec, EndpointCodecs, Error, Limits, MessagePack, MessagePackLayout, Registry,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::contracts::{
    ALLOWED_NEWTONSOFT_DETAIL_BASE_TYPE, ALLOWED_NEWTONSOFT_GRAPH_TYPE,
    ALLOWED_NEWTONSOFT_NOTE_TYPE, ALLOWED_NEWTONSOFT_RECEIPT_TYPE, MemoryPackNameMessage,
    MemoryPackNameReply, MessagePackIndexedName, MessagePackIndexedReply, MessagePackMappedName,
    MessagePackMappedReply, MessagePackRecordName, MessagePackRecordReply, NewtonsoftReadingGraph,
    NewtonsoftReadingReceipt, PutReading, PutReadingAckOnly, PutReadingFail, ReadingReceipt,
    ReadingV0Control, SignalREventA, SignalREventB, SignalRNamedNotice, TestProtobufMessage,
    TestProtobufReply, register_interop_aliases,
};

/// Maximum Newtonsoft graph nesting depth matching `InteropNewtonsoftSettings.MaxNestingDepth`.
pub const INTEROP_NEWTONSOFT_MAX_DEPTH: usize = 16;

/// Builds the strict allowlisting [`NewtonsoftGraphPolicy`] for H2 and C2.
///
/// Permits only `Interop.Note, Phase2.Contracts` and its declared `Phase2.Contracts` container
/// types, with depth bounded to `16`.
pub fn default_newtonsoft_policy() -> Result<NewtonsoftGraphPolicy, WolverineError> {
    let mut policy =
        NewtonsoftGraphPolicy::new().with_limits(INTEROP_NEWTONSOFT_MAX_DEPTH, 1_024, 64)?;
    policy.allow_type(ALLOWED_NEWTONSOFT_NOTE_TYPE)?;
    policy.allow_type(ALLOWED_NEWTONSOFT_DETAIL_BASE_TYPE)?;
    policy.allow_type(ALLOWED_NEWTONSOFT_GRAPH_TYPE)?;
    policy.allow_type(ALLOWED_NEWTONSOFT_RECEIPT_TYPE)?;
    Ok(policy)
}

/// Validates and decodes a restricted `Newtonsoft.Json` shared-reference reading graph (`H2`/`C2`).
///
/// Enforces allowlisted `$type`, duplicate/dangling `$id`/`$ref`, depth/node limits, and verifies
/// that `Primary` and `Mirror` share object identity via `$id` + matching `$ref` on
/// `Interop.Note, Phase2.Contracts`.
pub fn decode_strict_newtonsoft_graph(
    bytes: &[u8],
    policy: &NewtonsoftGraphPolicy,
    limits: Limits,
) -> Result<NewtonsoftReadingGraph, WolverineError> {
    let normalized = normalize_newtonsoft_graph_to_value(bytes, policy, limits)?;
    verify_shared_note_wire_identity(bytes, limits)?;
    let graph: NewtonsoftReadingGraph =
        serde_json::from_value(normalized).map_err(|_| WolverineError::Malformed)?;
    if graph.sensor.trim().is_empty() {
        return Err(WolverineError::Malformed);
    }
    if graph.primary != graph.mirror {
        return Err(WolverineError::Malformed);
    }
    Ok(graph)
}

/// Validates and decodes a restricted `Newtonsoft.Json` shared-reference receipt (`H2`/`C2`).
pub fn decode_strict_newtonsoft_receipt(
    bytes: &[u8],
    policy: &NewtonsoftGraphPolicy,
    limits: Limits,
) -> Result<NewtonsoftReadingReceipt, WolverineError> {
    let normalized = normalize_newtonsoft_graph_to_value(bytes, policy, limits)?;
    verify_shared_note_wire_identity(bytes, limits)?;
    let receipt: NewtonsoftReadingReceipt =
        serde_json::from_value(normalized).map_err(|_| WolverineError::Malformed)?;
    if receipt.sensor.trim().is_empty() || receipt.primary != receipt.mirror {
        return Err(WolverineError::Malformed);
    }
    Ok(receipt)
}

#[derive(Serialize)]
struct WireNewtonsoftNote<'a> {
    #[serde(rename = "$id")]
    id: &'static str,
    #[serde(rename = "$type")]
    type_name: &'static str,
    #[serde(rename = "Label")]
    label: &'a str,
    #[serde(rename = "Text")]
    text: &'a str,
}

#[derive(Serialize)]
struct WireNewtonsoftRef {
    #[serde(rename = "$ref")]
    reference: &'static str,
}

#[derive(Serialize)]
struct WireNewtonsoftGraph<'a> {
    #[serde(rename = "$id")]
    id: &'static str,
    #[serde(rename = "Sensor")]
    sensor: &'a str,
    #[serde(rename = "Sequence")]
    sequence: u32,
    #[serde(rename = "Primary")]
    primary: WireNewtonsoftNote<'a>,
    #[serde(rename = "Mirror")]
    mirror: WireNewtonsoftRef,
}

#[derive(Serialize)]
struct WireNewtonsoftReceipt<'a> {
    #[serde(rename = "$id")]
    id: &'static str,
    #[serde(rename = "Sensor")]
    sensor: &'a str,
    #[serde(rename = "Sequence")]
    sequence: u32,
    #[serde(rename = "Accepted")]
    accepted: bool,
    #[serde(rename = "SharedReferenceObserved")]
    shared_reference_observed: bool,
    #[serde(rename = "Primary")]
    primary: WireNewtonsoftNote<'a>,
    #[serde(rename = "Mirror")]
    mirror: WireNewtonsoftRef,
}

/// Encodes [`NewtonsoftReadingGraph`] with explicit `$id`, `$type: "Interop.Note, Phase2.Contracts"`,
/// and matching `$ref` on `Mirror` after `Primary` so single-pass `Newtonsoft.Json` readers resolve
/// CLR `ReferenceEquals(Primary, Mirror)` cleanly.
pub fn encode_newtonsoft_graph(
    graph: &NewtonsoftReadingGraph,
    limits: Limits,
) -> Result<Vec<u8>, WolverineError> {
    check_limits_valid(limits)?;
    if graph.sensor.trim().is_empty() || graph.primary != graph.mirror {
        return Err(WolverineError::Projection);
    }
    let wire = WireNewtonsoftGraph {
        id: "1",
        sensor: &graph.sensor,
        sequence: graph.sequence,
        primary: WireNewtonsoftNote {
            id: "2",
            type_name: ALLOWED_NEWTONSOFT_NOTE_TYPE,
            label: &graph.primary.label,
            text: &graph.primary.text,
        },
        mirror: WireNewtonsoftRef { reference: "2" },
    };
    let bytes = serde_json::to_vec(&wire).map_err(|_| WolverineError::Projection)?;
    check_encoded_bounds(limits, &bytes)?;
    Ok(bytes)
}

/// Encodes [`NewtonsoftReadingReceipt`] preserving `$id`, `$type: "Interop.Note, Phase2.Contracts"`,
/// and matching `$ref` on `Mirror` emitted strictly after `Primary`.
pub fn encode_newtonsoft_receipt(
    receipt: &NewtonsoftReadingReceipt,
    limits: Limits,
) -> Result<Vec<u8>, WolverineError> {
    check_limits_valid(limits)?;
    if receipt.sensor.trim().is_empty() || receipt.primary != receipt.mirror {
        return Err(WolverineError::Projection);
    }
    let wire = WireNewtonsoftReceipt {
        id: "1",
        sensor: &receipt.sensor,
        sequence: receipt.sequence,
        accepted: receipt.accepted,
        shared_reference_observed: receipt.shared_reference_observed,
        primary: WireNewtonsoftNote {
            id: "2",
            type_name: ALLOWED_NEWTONSOFT_NOTE_TYPE,
            label: &receipt.primary.label,
            text: &receipt.primary.text,
        },
        mirror: WireNewtonsoftRef { reference: "2" },
    };
    let bytes = serde_json::to_vec(&wire).map_err(|_| WolverineError::Projection)?;
    check_encoded_bounds(limits, &bytes)?;
    Ok(bytes)
}

fn verify_shared_note_wire_identity(bytes: &[u8], limits: Limits) -> Result<(), WolverineError> {
    check_encoded_bounds(limits, bytes)?;
    let trimmed = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let raw: Value = serde_json::from_slice(trimmed).map_err(|_| WolverineError::Malformed)?;
    let root = raw.as_object().ok_or(WolverineError::Malformed)?;
    let primary = root
        .get("Primary")
        .and_then(Value::as_object)
        .ok_or(WolverineError::Malformed)?;
    let mirror = root
        .get("Mirror")
        .and_then(Value::as_object)
        .ok_or(WolverineError::Malformed)?;

    let primary_defines = is_allowlisted_note_definition(primary);
    let mirror_defines = is_allowlisted_note_definition(mirror);

    match (primary_defines, mirror_defines) {
        (Some(id), None) if mirror.get("$ref").and_then(Value::as_str) == Some(id) => Ok(()),
        (None, Some(id)) if primary.get("$ref").and_then(Value::as_str) == Some(id) => Ok(()),
        _ => Err(WolverineError::Malformed),
    }
}

fn is_allowlisted_note_definition(obj: &Map<String, Value>) -> Option<&str> {
    let ty = obj.get("$type").and_then(Value::as_str)?;
    if ty != ALLOWED_NEWTONSOFT_NOTE_TYPE {
        return None;
    }
    obj.get("$id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
}

/// Opt-in C2 [`BodyCodec`] for [`NewtonsoftReadingGraph`] preserving shared `$id`/`$ref` identity.
#[derive(Clone, Debug)]
pub struct InteropNewtonsoftGraphCodec {
    policy: NewtonsoftGraphPolicy,
}

impl InteropNewtonsoftGraphCodec {
    /// Creates a bounded C2 graph codec with `policy`.
    pub fn new(policy: NewtonsoftGraphPolicy) -> Result<Self, WolverineError> {
        policy.validate()?;
        Ok(Self { policy })
    }
}

impl BodyCodec<NewtonsoftReadingGraph> for InteropNewtonsoftGraphCodec {
    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn encode(&self, message: &NewtonsoftReadingGraph, limits: Limits) -> Result<Vec<u8>, Error> {
        encode_newtonsoft_graph(message, limits).map_err(wolverine_to_serialization_error)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<NewtonsoftReadingGraph, Error> {
        decode_strict_newtonsoft_graph(bytes, &self.policy, limits)
            .map_err(wolverine_to_serialization_error)
    }
}

/// Opt-in C2 [`BodyCodec`] for [`NewtonsoftReadingReceipt`] preserving shared `$id`/`$ref` identity.
#[derive(Clone, Debug)]
pub struct InteropNewtonsoftReceiptCodec {
    policy: NewtonsoftGraphPolicy,
}

impl InteropNewtonsoftReceiptCodec {
    /// Creates a bounded C2 receipt codec with `policy`.
    pub fn new(policy: NewtonsoftGraphPolicy) -> Result<Self, WolverineError> {
        policy.validate()?;
        Ok(Self { policy })
    }
}

impl BodyCodec<NewtonsoftReadingReceipt> for InteropNewtonsoftReceiptCodec {
    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn encode(&self, message: &NewtonsoftReadingReceipt, limits: Limits) -> Result<Vec<u8>, Error> {
        encode_newtonsoft_receipt(message, limits).map_err(wolverine_to_serialization_error)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<NewtonsoftReadingReceipt, Error> {
        decode_strict_newtonsoft_receipt(bytes, &self.policy, limits)
            .map_err(wolverine_to_serialization_error)
    }
}

/// C3 strict-container MessagePack [`BodyCodec`] refusing array-vs-map container coercion.
#[derive(Clone, Copy, Debug)]
pub struct StrictContainerMessagePack(pub MessagePackLayout);

impl<M: Serialize + DeserializeOwned> BodyCodec<M> for StrictContainerMessagePack {
    fn content_type(&self) -> &'static str {
        "binary/messagepack"
    }

    fn encode(&self, message: &M, limits: Limits) -> Result<Vec<u8>, Error> {
        MessagePack(self.0).encode(message, limits)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<M, Error> {
        let first = *bytes.first().ok_or(Error::Malformed)?;
        let container_ok = match self.0 {
            MessagePackLayout::Positional => matches!(first, 0x90..=0x9f | 0xdc | 0xdd),
            MessagePackLayout::Map => matches!(first, 0x80..=0x8f | 0xde | 0xdf),
            _ => false,
        };
        if !container_ok {
            return Err(Error::Malformed);
        }
        MessagePack(self.0).decode(bytes, limits)
    }
}

/// One golden request vector entry matching `Phase2.Contracts.MemoryPackVectorDump.VectorEntry`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryPackVectorEntry {
    /// Human-readable vector case label (e.g. `"non_ascii_emoji"`).
    pub case_name: String,
    /// Declared nullable `Name` value represented by this exact golden vector.
    pub value: Option<String>,
    /// Expected byte length of the decoded wire bytes.
    pub byte_length: usize,
    /// Lowercase or uppercase hexadecimal representation of exact `MemoryPack 1.21.3` bytes.
    pub hex: String,
}

/// One golden reply vector entry matching `Phase2.Contracts.MemoryPackVectorDump.ReplyVectorEntry`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryPackReplyVectorEntry {
    /// Human-readable reply vector case label (e.g. `"non_ascii_emoji_accepted"`).
    pub case_name: String,
    /// Declared nullable `Name` value represented by this exact golden reply vector.
    pub name: Option<String>,
    /// Declared `Accepted` boolean flag represented by this exact golden reply vector.
    pub accepted: bool,
    /// Expected byte length of the decoded wire bytes.
    pub byte_length: usize,
    /// Lowercase or uppercase hexadecimal representation of exact `MemoryPack 1.21.3` bytes.
    pub hex: String,
}

/// Golden vector bundle matching `Phase2.Contracts.MemoryPackVectorDump.VectorBundle`
/// (`--mode dump-memorypack-vectors`: camelCase `{ vectors, replies }`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryPackVectorBundle {
    /// Request vectors for [`MemoryPackNameMessage`].
    pub vectors: Vec<MemoryPackVectorEntry>,
    /// Reply vectors for [`MemoryPackNameReply`].
    #[serde(default)]
    pub replies: Vec<MemoryPackReplyVectorEntry>,
}

/// Explicitly approved `MemoryPack 1.21.3` verification table and opt-in gate (`C4`).
///
/// Defaults to [`Self::unapproved`], which refuses every encode/decode with [`Error::Unsupported`]
/// so no unverified wire profile or JSON fallback ever occurs implicitly. Once approved via
/// [`Self::from_vector_json`], [`Self::from_request_vector_json`], [`Self::approved_typed`], or
/// vector registration, every loaded golden vector is verified byte-for-byte against
/// [`MemoryPackCodec`] (`raddle_serialization::wolverine::memorypack`), and the C4 codecs perform
/// genuine typed `MemoryPack 1.21.3` encode/decode for any valid UTF-8, empty, or `null` value.
#[derive(Clone, Debug, Default)]
pub struct MemoryPackGoldenTable {
    approved: bool,
    request_to_bytes: BTreeMap<Option<String>, Vec<u8>>,
    bytes_to_request: BTreeMap<Vec<u8>, Option<String>>,
    reply_to_bytes: BTreeMap<(Option<String>, bool), Vec<u8>>,
    bytes_to_reply: BTreeMap<Vec<u8>, (Option<String>, bool)>,
}

impl MemoryPackGoldenTable {
    /// Constructs an empty fail-closed table (default prior to pinned `1.21.3` approval).
    #[must_use]
    pub fn unapproved() -> Self {
        Self::default()
    }

    /// Constructs an explicitly approved typed `MemoryPack 1.21.3` gate backed by
    /// `raddle_serialization::wolverine::memorypack`.
    #[must_use]
    pub fn approved_typed() -> Self {
        Self {
            approved: true,
            ..Self::default()
        }
    }

    /// Returns `true` when C4 `MemoryPack 1.21.3` framing has been explicitly approved.
    #[must_use]
    pub fn is_approved(&self) -> bool {
        self.approved
    }

    /// Returns `true` when no verified golden vectors have been registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.request_to_bytes.is_empty() && self.reply_to_bytes.is_empty()
    }

    /// Returns the number of verified request golden vectors loaded.
    #[must_use]
    pub fn request_vector_count(&self) -> usize {
        self.request_to_bytes.len()
    }

    /// Returns the number of verified reply golden vectors loaded.
    #[must_use]
    pub fn reply_vector_count(&self) -> usize {
        self.reply_to_bytes.len()
    }

    /// Loads and byte-for-byte verifies `MemoryPack 1.21.3` golden vectors from either:
    /// - the camelCase bundle `{ "vectors": [...], "replies": [...] }` emitted by
    ///   `--mode dump-memorypack-vectors`, or
    /// - a legacy JSON array `[...]` of request [`MemoryPackVectorEntry`] items emitted by
    ///   `GET /_interop/memorypack-vectors`.
    pub fn from_vector_json(json: &[u8]) -> Result<Self, WolverineError> {
        let trimmed = json.strip_prefix(b"\xef\xbb\xbf").unwrap_or(json);
        let raw: Value = serde_json::from_slice(trimmed).map_err(|_| WolverineError::Malformed)?;
        let mut table = Self::default();
        match raw {
            Value::Object(_) => {
                let bundle: MemoryPackVectorBundle =
                    serde_json::from_value(raw).map_err(|_| WolverineError::Malformed)?;
                if bundle.vectors.is_empty() {
                    return Err(WolverineError::Configuration);
                }
                for entry in bundle.vectors {
                    let bytes = decode_hex(&entry.hex)?;
                    if bytes.len() != entry.byte_length || bytes.is_empty() {
                        return Err(WolverineError::Malformed);
                    }
                    table.insert_request_vector(entry.value, bytes)?;
                }
                for entry in bundle.replies {
                    let bytes = decode_hex(&entry.hex)?;
                    if bytes.len() != entry.byte_length || bytes.is_empty() {
                        return Err(WolverineError::Malformed);
                    }
                    table.insert_reply_vector(entry.name, entry.accepted, bytes)?;
                }
            }
            Value::Array(_) => {
                let entries: Vec<MemoryPackVectorEntry> =
                    serde_json::from_value(raw).map_err(|_| WolverineError::Malformed)?;
                if entries.is_empty() {
                    return Err(WolverineError::Configuration);
                }
                for entry in entries {
                    let bytes = decode_hex(&entry.hex)?;
                    if bytes.len() != entry.byte_length || bytes.is_empty() {
                        return Err(WolverineError::Malformed);
                    }
                    table.insert_request_vector(entry.value, bytes)?;
                }
            }
            _ => return Err(WolverineError::Malformed),
        }
        Ok(table)
    }

    /// Alias for [`Self::from_vector_json`], accepting both `{ "vectors", "replies" }` bundles and
    /// bare request-vector arrays.
    pub fn from_request_vector_json(json: &[u8]) -> Result<Self, WolverineError> {
        Self::from_vector_json(json)
    }

    /// Verifies one `MemoryPackNameMessage` golden vector byte-for-byte against
    /// [`MemoryPackCodec`] and registers it in this approved table.
    pub fn insert_request_vector(
        &mut self,
        name: Option<String>,
        wire_bytes: Vec<u8>,
    ) -> Result<(), WolverineError> {
        if wire_bytes.is_empty() {
            return Err(WolverineError::Configuration);
        }
        let codec = MemoryPackCodec::<MemoryPackNameMessage>::new();
        let expected = MemoryPackNameMessage { name: name.clone() };
        let encoded = codec
            .encode(&expected, Limits::default())
            .map_err(|_| WolverineError::Malformed)?;
        if encoded != wire_bytes {
            return Err(WolverineError::Malformed);
        }
        let decoded = codec
            .decode(&wire_bytes, Limits::default())
            .map_err(|_| WolverineError::Malformed)?;
        if decoded != expected {
            return Err(WolverineError::Malformed);
        }
        if self.request_to_bytes.contains_key(&name)
            || self.bytes_to_request.contains_key(&wire_bytes)
        {
            return Err(WolverineError::Configuration);
        }
        self.request_to_bytes
            .insert(name.clone(), wire_bytes.clone());
        self.bytes_to_request.insert(wire_bytes, name);
        self.approved = true;
        Ok(())
    }

    /// Verifies one `MemoryPackNameReply` golden vector byte-for-byte against
    /// [`MemoryPackCodec`] and registers it in this approved table.
    pub fn insert_reply_vector(
        &mut self,
        name: Option<String>,
        accepted: bool,
        wire_bytes: Vec<u8>,
    ) -> Result<(), WolverineError> {
        if wire_bytes.is_empty() {
            return Err(WolverineError::Configuration);
        }
        let codec = MemoryPackCodec::<MemoryPackNameReply>::new();
        let expected = MemoryPackNameReply {
            name: name.clone(),
            accepted,
        };
        let encoded = codec
            .encode(&expected, Limits::default())
            .map_err(|_| WolverineError::Malformed)?;
        if encoded != wire_bytes {
            return Err(WolverineError::Malformed);
        }
        let decoded = codec
            .decode(&wire_bytes, Limits::default())
            .map_err(|_| WolverineError::Malformed)?;
        if decoded != expected {
            return Err(WolverineError::Malformed);
        }
        let key = (name, accepted);
        if self.reply_to_bytes.contains_key(&key) || self.bytes_to_reply.contains_key(&wire_bytes) {
            return Err(WolverineError::Configuration);
        }
        self.reply_to_bytes.insert(key.clone(), wire_bytes.clone());
        self.bytes_to_reply.insert(wire_bytes, key);
        self.approved = true;
        Ok(())
    }
}

/// Gated C4 [`BodyCodec`] for [`MemoryPackNameMessage`] (`binary/memorypack`).
#[derive(Clone, Debug)]
pub struct MemoryPackNameCodec {
    table: Arc<MemoryPackGoldenTable>,
}

impl MemoryPackNameCodec {
    /// Creates a C4 request codec backed by [`MemoryPackCodec`] and gated on `table`.
    #[must_use]
    pub fn new(table: Arc<MemoryPackGoldenTable>) -> Self {
        Self { table }
    }
}

impl BodyCodec<MemoryPackNameMessage> for MemoryPackNameCodec {
    fn content_type(&self) -> &'static str {
        MEMORYPACK_CONTENT_TYPE
    }

    fn encode(&self, message: &MemoryPackNameMessage, limits: Limits) -> Result<Vec<u8>, Error> {
        check_limits_valid(limits)?;
        if !self.table.is_approved() {
            return Err(Error::Unsupported);
        }
        MemoryPackCodec::<MemoryPackNameMessage>::new().encode(message, limits)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<MemoryPackNameMessage, Error> {
        check_encoded_bounds(limits, bytes)?;
        if bytes.is_empty() {
            return Err(Error::Malformed);
        }
        if !self.table.is_approved() {
            return Err(Error::Unsupported);
        }
        MemoryPackCodec::<MemoryPackNameMessage>::new().decode(bytes, limits)
    }
}

/// Gated C4 [`BodyCodec`] for [`MemoryPackNameReply`] (`binary/memorypack`).
#[derive(Clone, Debug)]
pub struct MemoryPackReplyCodec {
    table: Arc<MemoryPackGoldenTable>,
}

impl MemoryPackReplyCodec {
    /// Creates a C4 reply codec backed by [`MemoryPackCodec`] and gated on `table`.
    #[must_use]
    pub fn new(table: Arc<MemoryPackGoldenTable>) -> Self {
        Self { table }
    }
}

impl BodyCodec<MemoryPackNameReply> for MemoryPackReplyCodec {
    fn content_type(&self) -> &'static str {
        MEMORYPACK_CONTENT_TYPE
    }

    fn encode(&self, message: &MemoryPackNameReply, limits: Limits) -> Result<Vec<u8>, Error> {
        check_limits_valid(limits)?;
        if !self.table.is_approved() {
            return Err(Error::Unsupported);
        }
        MemoryPackCodec::<MemoryPackNameReply>::new().encode(message, limits)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<MemoryPackNameReply, Error> {
        check_encoded_bounds(limits, bytes)?;
        if bytes.is_empty() {
            return Err(Error::Malformed);
        }
        if !self.table.is_approved() {
            return Err(Error::Unsupported);
        }
        MemoryPackCodec::<MemoryPackNameReply>::new().decode(bytes, limits)
    }
}

/// C5 bounded proto3 [`BodyCodec`] for [`TestProtobufMessage`] (`string name = 1`, wire tag `0x0a`).
///
/// Matches `raddle_serialization::Protobuf` semantics: refuses empty reads (`Err(Error::Malformed)`),
/// emits proto3 canonical field bytes (all-default `""` writes 0 bytes, preserving read/write
/// asymmetry), and safely skips valid unknown fields while enforcing byte, length, and node bounds.
#[derive(Clone, Copy, Debug, Default)]
pub struct TestProtobufMessageCodec;

impl BodyCodec<TestProtobufMessage> for TestProtobufMessageCodec {
    fn content_type(&self) -> &'static str {
        "binary/protobuf"
    }

    fn encode(&self, message: &TestProtobufMessage, limits: Limits) -> Result<Vec<u8>, Error> {
        check_limits_valid(limits)?;
        let mut out = Vec::new();
        if !message.name.is_empty() {
            check_declared_length(limits, message.name.len())?;
            out.push(0x0a);
            write_varint(&mut out, message.name.len() as u64);
            out.extend_from_slice(message.name.as_bytes());
        }
        check_encoded_bounds(limits, &out)?;
        Ok(out)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<TestProtobufMessage, Error> {
        let (decoded, _) = decode_protobuf_message_with_unknowns(bytes, limits)?;
        Ok(decoded)
    }
}

/// Decodes [`TestProtobufMessage`] while also retaining any unknown wire-field bytes for explicit
/// unknown-field pass-through assertions.
pub fn decode_protobuf_message_with_unknowns(
    bytes: &[u8],
    limits: Limits,
) -> Result<(TestProtobufMessage, Vec<u8>), Error> {
    check_encoded_bounds(limits, bytes)?;
    if bytes.is_empty() {
        return Err(Error::Malformed);
    }
    let mut cursor = 0usize;
    let mut nodes = 0usize;
    let mut name = String::new();
    let mut unknowns = Vec::new();
    while cursor < bytes.len() {
        nodes += 1;
        if nodes > limits.max_nodes {
            return Err(Error::Limits);
        }
        let field_start = cursor;
        let key = read_varint(bytes, &mut cursor)?;
        let field_number = key >> 3;
        let wire_type = key & 7;
        if field_number == 0 || field_number > 0x1fff_ffff {
            return Err(Error::Malformed);
        }
        match (field_number, wire_type) {
            (1, 2) => {
                let len =
                    usize::try_from(read_varint(bytes, &mut cursor)?).map_err(|_| Error::Limits)?;
                check_declared_length(limits, len)?;
                let slice = take_slice(bytes, &mut cursor, len)?;
                name = std::str::from_utf8(slice)
                    .map_err(|_| Error::Malformed)?
                    .to_owned();
            }
            (1, _) => return Err(Error::Malformed),
            (_, 0) => {
                let _ = read_varint(bytes, &mut cursor)?;
                unknowns.extend_from_slice(&bytes[field_start..cursor]);
            }
            (_, 1) => {
                let _ = take_slice(bytes, &mut cursor, 8)?;
                unknowns.extend_from_slice(&bytes[field_start..cursor]);
            }
            (_, 2) => {
                let len =
                    usize::try_from(read_varint(bytes, &mut cursor)?).map_err(|_| Error::Limits)?;
                check_declared_length(limits, len)?;
                let _ = take_slice(bytes, &mut cursor, len)?;
                unknowns.extend_from_slice(&bytes[field_start..cursor]);
            }
            (_, 5) => {
                let _ = take_slice(bytes, &mut cursor, 4)?;
                unknowns.extend_from_slice(&bytes[field_start..cursor]);
            }
            _ => return Err(Error::Malformed),
        }
    }
    Ok((TestProtobufMessage { name }, unknowns))
}

/// C5 bounded proto3 [`BodyCodec`] for [`TestProtobufReply`] (`string name = 1; bool accepted = 2`).
#[derive(Clone, Copy, Debug, Default)]
pub struct TestProtobufReplyCodec;

impl BodyCodec<TestProtobufReply> for TestProtobufReplyCodec {
    fn content_type(&self) -> &'static str {
        "binary/protobuf"
    }

    fn encode(&self, message: &TestProtobufReply, limits: Limits) -> Result<Vec<u8>, Error> {
        check_limits_valid(limits)?;
        let mut out = Vec::new();
        if !message.name.is_empty() {
            check_declared_length(limits, message.name.len())?;
            out.push(0x0a);
            write_varint(&mut out, message.name.len() as u64);
            out.extend_from_slice(message.name.as_bytes());
        }
        if message.accepted {
            out.push(0x10);
            out.push(0x01);
        }
        check_encoded_bounds(limits, &out)?;
        Ok(out)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<TestProtobufReply, Error> {
        check_encoded_bounds(limits, bytes)?;
        if bytes.is_empty() {
            return Err(Error::Malformed);
        }
        let mut cursor = 0usize;
        let mut nodes = 0usize;
        let mut name = String::new();
        let mut accepted = false;
        while cursor < bytes.len() {
            nodes += 1;
            if nodes > limits.max_nodes {
                return Err(Error::Limits);
            }
            let key = read_varint(bytes, &mut cursor)?;
            let field_number = key >> 3;
            let wire_type = key & 7;
            if field_number == 0 || field_number > 0x1fff_ffff {
                return Err(Error::Malformed);
            }
            match (field_number, wire_type) {
                (1, 2) => {
                    let len = usize::try_from(read_varint(bytes, &mut cursor)?)
                        .map_err(|_| Error::Limits)?;
                    check_declared_length(limits, len)?;
                    let slice = take_slice(bytes, &mut cursor, len)?;
                    name = std::str::from_utf8(slice)
                        .map_err(|_| Error::Malformed)?
                        .to_owned();
                }
                (2, 0) => {
                    let raw = read_varint(bytes, &mut cursor)?;
                    accepted = raw != 0;
                }
                (1 | 2, _) => return Err(Error::Malformed),
                (_, 0) => {
                    let _ = read_varint(bytes, &mut cursor)?;
                }
                (_, 1) => {
                    let _ = take_slice(bytes, &mut cursor, 8)?;
                }
                (_, 2) => {
                    let len = usize::try_from(read_varint(bytes, &mut cursor)?)
                        .map_err(|_| Error::Limits)?;
                    check_declared_length(limits, len)?;
                    let _ = take_slice(bytes, &mut cursor, len)?;
                }
                (_, 5) => {
                    let _ = take_slice(bytes, &mut cursor, 4)?;
                }
                _ => return Err(Error::Malformed),
            }
        }
        Ok(TestProtobufReply { name, accepted })
    }
}

/// Explicit per-endpoint body-codec profile selector (`C1`–`C5`).
///
/// Selecting one codec profile never silently activates other binary body codecs or Newtonsoft
/// graph decoding on an STJ sibling endpoint.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum InteropCodecProfile {
    /// Standard `System.Text.Json`-compatible JSON (`H3`, `S1`, `S2`, `C1`).
    StandardJson,
    /// Restricted `Newtonsoft.Json` shared-reference graph messaging profile (`C2`).
    NewtonsoftGraph(NewtonsoftGraphPolicy),
    /// Strict-container MessagePack profile for the three C3 aliases (`C3`).
    MessagePack,
    /// Gated MemoryPack golden-vector profile (`C4`).
    MemoryPack(Arc<MemoryPackGoldenTable>),
    /// Bounded Google.Protobuf body profile (`C5`).
    Protobuf,
    /// Combined host fixture enabling standard JSON plus C2–C5 per explicit alias/media type.
    All {
        /// Restricted Newtonsoft policy for C2 aliases.
        newtonsoft: NewtonsoftGraphPolicy,
        /// Explicit MemoryPack golden table for C4 aliases (fail-closed when empty).
        memorypack: Arc<MemoryPackGoldenTable>,
    },
}

/// Constructs an explicit [`WolverineEndpointBinding`] for the selected [`InteropCodecProfile`].
pub fn build_endpoint_binding(
    profile: InteropCodecProfile,
    reply_allowlist: Arc<ReplyUriAllowlist>,
    wolverine_limits: WolverineLimits,
    codec_limits: Limits,
) -> Result<Arc<WolverineEndpointBinding>, WolverineError> {
    let mut aliases = WolverineAliasRegistry::default();
    register_interop_aliases(&mut aliases)?;

    let mut registry = Registry::default();
    let json_profile = match profile {
        InteropCodecProfile::StandardJson => {
            register_standard_json_contracts(&mut registry)?;
            WolverineJsonProfile::SystemTextJson
        }
        InteropCodecProfile::NewtonsoftGraph(policy) => {
            policy.validate()?;
            register_standard_json_contracts(&mut registry)?;
            register_newtonsoft_contracts(&mut registry, policy)?;
            // Keep binding-level JSON profile as SystemTextJson so STJ contracts never
            // activate Newtonsoft graph decoding; `InteropNewtonsoft*Codec` validates
            // raw `$id`/`$type`/`$ref` identity directly on Newtonsoft aliases only.
            WolverineJsonProfile::SystemTextJson
        }
        InteropCodecProfile::MessagePack => {
            register_standard_json_contracts(&mut registry)?;
            register_messagepack_contracts(&mut registry)?;
            WolverineJsonProfile::SystemTextJson
        }
        InteropCodecProfile::MemoryPack(table) => {
            register_standard_json_contracts(&mut registry)?;
            register_memorypack_contracts(&mut registry, table)?;
            WolverineJsonProfile::SystemTextJson
        }
        InteropCodecProfile::Protobuf => {
            register_standard_json_contracts(&mut registry)?;
            register_protobuf_contracts(&mut registry)?;
            WolverineJsonProfile::SystemTextJson
        }
        InteropCodecProfile::All {
            newtonsoft,
            memorypack,
        } => {
            newtonsoft.validate()?;
            register_standard_json_contracts(&mut registry)?;
            register_newtonsoft_contracts(&mut registry, newtonsoft)?;
            register_messagepack_contracts(&mut registry)?;
            register_memorypack_contracts(&mut registry, memorypack)?;
            register_protobuf_contracts(&mut registry)?;
            WolverineJsonProfile::SystemTextJson
        }
    };

    let endpoint_codecs = EndpointCodecs::new(Arc::new(registry), codec_limits)?;
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(endpoint_codecs),
        wolverine_limits,
        reply_allowlist,
    )?
    .with_json_profile(json_profile)?;
    Ok(Arc::new(binding))
}

fn register_standard_json_contracts(registry: &mut Registry) -> Result<(), WolverineError> {
    registry.json::<PutReading>()?;
    registry.json::<ReadingReceipt>()?;
    registry.json::<PutReadingAckOnly>()?;
    registry.json::<PutReadingFail>()?;
    registry.json::<ReadingV0Control>()?;
    registry.json::<SignalREventA>()?;
    registry.json::<SignalREventB>()?;
    registry.json::<SignalRNamedNotice>()?;
    Ok(())
}

fn register_newtonsoft_contracts(
    registry: &mut Registry,
    policy: NewtonsoftGraphPolicy,
) -> Result<(), WolverineError> {
    registry.register::<NewtonsoftReadingGraph, NewtonsoftReadingGraph, _, _, _>(
        InteropNewtonsoftGraphCodec::new(policy.clone())?,
        Ok,
        Ok,
    )?;
    registry.register::<NewtonsoftReadingReceipt, NewtonsoftReadingReceipt, _, _, _>(
        InteropNewtonsoftReceiptCodec::new(policy)?,
        Ok,
        Ok,
    )?;
    Ok(())
}

fn register_messagepack_contracts(registry: &mut Registry) -> Result<(), WolverineError> {
    registry.register::<MessagePackIndexedName, MessagePackIndexedName, _, _, _>(
        StrictContainerMessagePack(MessagePackLayout::Positional),
        Ok,
        Ok,
    )?;
    registry.register::<MessagePackIndexedReply, MessagePackIndexedReply, _, _, _>(
        StrictContainerMessagePack(MessagePackLayout::Positional),
        Ok,
        Ok,
    )?;
    registry.register::<MessagePackRecordName, MessagePackRecordName, _, _, _>(
        StrictContainerMessagePack(MessagePackLayout::Positional),
        Ok,
        Ok,
    )?;
    registry.register::<MessagePackRecordReply, MessagePackRecordReply, _, _, _>(
        StrictContainerMessagePack(MessagePackLayout::Positional),
        Ok,
        Ok,
    )?;
    registry.register::<MessagePackMappedName, MessagePackMappedName, _, _, _>(
        StrictContainerMessagePack(MessagePackLayout::Map),
        Ok,
        Ok,
    )?;
    registry.register::<MessagePackMappedReply, MessagePackMappedReply, _, _, _>(
        StrictContainerMessagePack(MessagePackLayout::Map),
        Ok,
        Ok,
    )?;
    Ok(())
}

fn register_memorypack_contracts(
    registry: &mut Registry,
    table: Arc<MemoryPackGoldenTable>,
) -> Result<(), WolverineError> {
    registry.register::<MemoryPackNameMessage, MemoryPackNameMessage, _, _, _>(
        MemoryPackNameCodec::new(Arc::clone(&table)),
        Ok,
        Ok,
    )?;
    registry.register::<MemoryPackNameReply, MemoryPackNameReply, _, _, _>(
        MemoryPackReplyCodec::new(table),
        Ok,
        Ok,
    )?;
    Ok(())
}

fn register_protobuf_contracts(registry: &mut Registry) -> Result<(), WolverineError> {
    registry.register::<TestProtobufMessage, TestProtobufMessage, _, _, _>(
        TestProtobufMessageCodec,
        Ok,
        Ok,
    )?;
    registry.register::<TestProtobufReply, TestProtobufReply, _, _, _>(
        TestProtobufReplyCodec,
        Ok,
        Ok,
    )?;
    Ok(())
}

fn wolverine_to_serialization_error(error: WolverineError) -> Error {
    match error {
        WolverineError::Limits => Error::Limits,
        WolverineError::Malformed => Error::Malformed,
        WolverineError::Unsupported | WolverineError::UnallowlistedReplyUri => Error::Unsupported,
        WolverineError::Configuration => Error::Configuration,
        WolverineError::Projection => Error::Projection,
        WolverineError::UnsupportedProtection => Error::UnsupportedProtection,
        WolverineError::Reserved => Error::Reserved,
        _ => Error::Malformed,
    }
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn read_varint(bytes: &[u8], cursor: &mut usize) -> Result<u64, Error> {
    let mut result = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = take_slice(bytes, cursor, 1)?[0];
        if shift == 63 && byte > 1 {
            return Err(Error::Malformed);
        }
        result |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
    }
    Err(Error::Malformed)
}

fn take_slice<'a>(bytes: &'a [u8], cursor: &mut usize, len: usize) -> Result<&'a [u8], Error> {
    let end = cursor.checked_add(len).ok_or(Error::Limits)?;
    let slice = bytes.get(*cursor..end).ok_or(Error::Malformed)?;
    *cursor = end;
    Ok(slice)
}

fn decode_hex(hex: &str) -> Result<Vec<u8>, WolverineError> {
    let raw = hex.as_bytes();
    if !raw.len().is_multiple_of(2) {
        return Err(WolverineError::Malformed);
    }
    let mut out = Vec::with_capacity(raw.len() / 2);
    for pair in raw.chunks_exact(2) {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(byte: u8) -> Result<u8, WolverineError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(WolverineError::Malformed),
    }
}

fn check_limits_valid(limits: Limits) -> Result<(), Error> {
    if limits.max_encoded_bytes == 0
        || limits.canonical.max_bytes == 0
        || limits.max_depth == 0
        || limits.max_depth > 128
        || limits.max_nodes == 0
        || limits.max_declared_length == 0
    {
        return Err(Error::Configuration);
    }
    Ok(())
}

fn check_encoded_bounds(limits: Limits, bytes: &[u8]) -> Result<(), Error> {
    check_limits_valid(limits)?;
    if bytes.len() > limits.max_encoded_bytes {
        return Err(Error::Limits);
    }
    Ok(())
}

fn check_declared_length(limits: Limits, len: usize) -> Result<(), Error> {
    if len > limits.max_declared_length {
        return Err(Error::Limits);
    }
    Ok(())
}
