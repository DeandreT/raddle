//! Phase 2 gRPC interop message contracts, fixed test vectors, and C1–C5 body-codec bindings.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::WireMessage;
use raddle_serialization::wolverine::codecs::normalize_newtonsoft_graph_to_value;
use raddle_serialization::wolverine::{
    MEMORYPACK_CONTENT_TYPE, MemoryPackCodec, MemoryPackDecode, MemoryPackEncode, MemoryPackReader,
    MemoryPackWriter, NewtonsoftGraphPolicy, ReplyUriAllowlist, WolverineAliasRegistry,
    WolverineEndpointBinding, WolverineError, WolverineJsonProfile, WolverineLimits,
};
use raddle_serialization::{
    BodyCodec, EndpointCodecs, Error, Limits, MessagePack, MessagePackLayout, Protobuf, Registry,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

/// Primary configured interop tenant (`tenant-a`).
pub const TENANT_A: &str = "tenant-a";
/// Opposite tenant used for cross-tenant refusal checks (`tenant-b`).
pub const TENANT_B: &str = "tenant-b";
/// gRPC metadata key carrying authenticated tenant identity (`x-interop-tenant`).
pub const GRPC_TENANT_METADATA_KEY: &str = "x-interop-tenant";
/// gRPC metadata key carrying deterministic request ID (`x-interop-request-id`).
pub const GRPC_REQUEST_ID_METADATA_KEY: &str = "x-interop-request-id";
/// gRPC trailer key returned on typed `NotFound` (`x-interop-error`).
pub const GRPC_ERROR_TRAILER_KEY: &str = "x-interop-error";

/// Deterministic sample sensor name (`sensor-7`).
pub const SAMPLE_SENSOR: &str = "sensor-7";
/// Deterministic sample sequence (`42`).
pub const SAMPLE_SEQUENCE: u32 = 42;
/// Deterministic non-ASCII UTF-8 note (`München 🌐`).
pub const SAMPLE_NOTE: &str = "München 🌐";
/// Fixed opaque bytes (`00 80 ff`) used by G2 `examples.v1.Telemetry`.
pub const SAMPLE_BYTES: [u8; 3] = [0x00, 0x80, 0xff];
/// Sensor name triggering explicit `NotFound` with trailer.
pub const MISSING_SENSOR: &str = "missing";
/// Stable fixture error token asserted in `FailureAcknowledgement`.
pub const FAILURE_ERROR_TOKEN: &str = "INTEROP_CONTROLLED_FAILURE";

/// Exact CLR `$type` allowlisted for C2 (`Interop.Note, Phase2.Contracts`).
pub const ALLOWED_NEWTONSOFT_NOTE_TYPE: &str = "Interop.Note, Phase2.Contracts";
/// Enclosing base type in `Phase2.Contracts`.
pub const ALLOWED_NEWTONSOFT_DETAIL_BASE_TYPE: &str = "Interop.DetailBase, Phase2.Contracts";
/// Enclosing graph request type in `Phase2.Contracts`.
pub const ALLOWED_NEWTONSOFT_GRAPH_TYPE: &str = "Interop.NewtonsoftReadingGraph, Phase2.Contracts";
/// Enclosing graph receipt type in `Phase2.Contracts`.
pub const ALLOWED_NEWTONSOFT_RECEIPT_TYPE: &str =
    "Interop.NewtonsoftReadingReceipt, Phase2.Contracts";

/// Fixed primary request UUID (`00112233-4455-6677-8899-aabbccddeeff`).
pub const SAMPLE_REQUEST_ID: Uuid = Uuid::from_u128(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff);
/// Fixed secondary request UUID (`11223344-5566-7788-99aa-bbccddeeff00`).
pub const SAMPLE_SECONDARY_REQUEST_ID: Uuid =
    Uuid::from_u128(0x1122_3344_5566_7788_99aa_bbcc_ddee_ff00);
/// Expected mixed-endian `.NET Guid.ToByteArray()` bytes for [`SAMPLE_REQUEST_ID`].
pub const SAMPLE_REQUEST_DOTNET_GUID_BYTES: [u8; 16] = [
    0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
];

/// Unix epoch seconds for `2026-12-09T12:00:00Z`.
pub const FIXED_UTC_UNIX_SECS: i64 = 1_796_817_600;

/// Returns the deterministic UTC timestamp (`2026-12-09T12:00:00Z`).
#[must_use]
pub fn fixed_utc_timestamp() -> DateTime<Utc> {
    DateTime::from_timestamp(FIXED_UTC_UNIX_SECS, 0).unwrap_or(DateTime::UNIX_EPOCH)
}

/// Common request contract (`interop.put-reading.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutReading {
    /// Sensor identifier.
    pub sensor: String,
    /// Sequence number.
    pub sequence: u32,
    /// Optional non-ASCII note.
    #[serde(default)]
    pub note: Option<String>,
}

impl PutReading {
    /// Builds the fixed sample payload (`sensor-7`, `42`, `"München 🌐"`).
    #[must_use]
    pub fn sample() -> Self {
        Self {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: SAMPLE_SEQUENCE,
            note: Some(SAMPLE_NOTE.to_owned()),
        }
    }
}

impl WireMessage for PutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

/// Common reply contract (`interop.reading-receipt.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadingReceipt {
    /// Echoed sensor identifier.
    pub sensor: String,
    /// Echoed sequence number.
    pub sequence: u32,
    /// Acceptance flag.
    pub accepted: bool,
}

impl WireMessage for ReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

/// Declared ack-style / no-reply command (`interop.put-reading-ack.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutReadingAckOnly {
    /// Sensor identifier.
    pub sensor: String,
    /// Sequence number.
    pub sequence: u32,
    /// Optional UTF-8 note.
    #[serde(default)]
    pub note: Option<String>,
}

impl WireMessage for PutReadingAckOnly {
    const NAME: &'static str = "interop.put-reading-ack";
    const VERSION: u32 = 1;
}

/// Controlled failure command emitting an in-band `FailureAcknowledgement` (`interop.put-reading-fail.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutReadingFail {
    /// Sensor identifier.
    pub sensor: String,
    /// Sequence number.
    pub sequence: u32,
    /// Stable error token expected inside `FailureAcknowledgement.message`.
    pub token: String,
}

impl WireMessage for PutReadingFail {
    const NAME: &'static str = "interop.put-reading-fail";
    const VERSION: u32 = 1;
}

/// Version-zero alias control omitting `.V0` (`interop.reading-v0`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadingV0Control {
    /// Sensor identifier.
    pub sensor: String,
    /// Sequence number.
    pub sequence: u32,
}

impl WireMessage for ReadingV0Control {
    const NAME: &'static str = "interop.reading-v0";
    const VERSION: u32 = 1;
}

/// Allowlisted `Interop.Note, Phase2.Contracts` detail payload (`C2`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InteropNote {
    /// Label field (`DetailBase.Label`).
    #[serde(rename = "Label")]
    pub label: String,
    /// Text field (`Note.Text`).
    #[serde(rename = "Text")]
    pub text: String,
}

/// Shared-reference Newtonsoft graph request (`interop.newtonsoft-reading.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewtonsoftReadingGraph {
    /// Sensor identifier.
    #[serde(rename = "Sensor")]
    pub sensor: String,
    /// Sequence number.
    #[serde(rename = "Sequence")]
    pub sequence: u32,
    /// Primary `Interop.Note`.
    #[serde(rename = "Primary")]
    pub primary: InteropNote,
    /// Shared mirror `Interop.Note`.
    #[serde(rename = "Mirror")]
    pub mirror: InteropNote,
}

impl NewtonsoftReadingGraph {
    /// Builds the fixed shared-reference sample graph.
    #[must_use]
    pub fn sample() -> Self {
        let note = InteropNote {
            label: "primary-note".to_owned(),
            text: SAMPLE_NOTE.to_owned(),
        };
        Self {
            sensor: SAMPLE_SENSOR.to_owned(),
            sequence: SAMPLE_SEQUENCE,
            primary: note.clone(),
            mirror: note,
        }
    }
}

impl WireMessage for NewtonsoftReadingGraph {
    const NAME: &'static str = "interop.newtonsoft-reading";
    const VERSION: u32 = 1;
}

/// Shared-reference Newtonsoft graph reply (`interop.newtonsoft-receipt.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewtonsoftReadingReceipt {
    /// Sensor identifier.
    #[serde(rename = "Sensor")]
    pub sensor: String,
    /// Sequence number.
    #[serde(rename = "Sequence")]
    pub sequence: u32,
    /// Acceptance indicator.
    #[serde(rename = "Accepted")]
    pub accepted: bool,
    /// Shared reference verification witness.
    #[serde(rename = "SharedReferenceObserved")]
    pub shared_reference_observed: bool,
    /// Echoed primary note.
    #[serde(rename = "Primary")]
    pub primary: InteropNote,
    /// Echoed mirror note.
    #[serde(rename = "Mirror")]
    pub mirror: InteropNote,
}

impl NewtonsoftReadingReceipt {
    /// Constructs a validated shared-reference receipt from `graph`.
    #[must_use]
    pub fn from_validated_graph(graph: &NewtonsoftReadingGraph) -> Self {
        Self {
            sensor: graph.sensor.clone(),
            sequence: graph.sequence,
            accepted: true,
            shared_reference_observed: true,
            primary: graph.primary.clone(),
            mirror: graph.primary.clone(),
        }
    }
}

impl WireMessage for NewtonsoftReadingReceipt {
    const NAME: &'static str = "interop.newtonsoft-receipt";
    const VERSION: u32 = 1;
}

/// C3 MessagePack indexed positional contract (`interop.msgpack-indexed.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackIndexedName {
    /// Positional `[Key(0)] Name`.
    #[serde(rename = "Name")]
    pub name: String,
}

impl WireMessage for MessagePackIndexedName {
    const NAME: &'static str = "interop.msgpack-indexed";
    const VERSION: u32 = 1;
}

/// C3 MessagePack indexed reply (`interop.msgpack-indexed-reply.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackIndexedReply {
    /// Positional `[Key(0)] Name`.
    #[serde(rename = "Name")]
    pub name: String,
    /// Positional `[Key(1)] Accepted`.
    #[serde(rename = "Accepted")]
    pub accepted: bool,
}

impl WireMessage for MessagePackIndexedReply {
    const NAME: &'static str = "interop.msgpack-indexed-reply";
    const VERSION: u32 = 1;
}

/// C3 MessagePack record positional contract (`interop.msgpack-record.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackRecordName {
    /// Positional record field `Name`.
    #[serde(rename = "Name")]
    pub name: String,
}

impl WireMessage for MessagePackRecordName {
    const NAME: &'static str = "interop.msgpack-record";
    const VERSION: u32 = 1;
}

/// C3 MessagePack record reply (`interop.msgpack-record-reply.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackRecordReply {
    /// Echoed record field `Name`.
    #[serde(rename = "Name")]
    pub name: String,
    /// Acceptance indicator.
    #[serde(rename = "Accepted")]
    pub accepted: bool,
}

impl WireMessage for MessagePackRecordReply {
    const NAME: &'static str = "interop.msgpack-record-reply";
    const VERSION: u32 = 1;
}

/// C3 MessagePack property-name map contract (`interop.msgpack-map.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackMappedName {
    /// Map entry `"Name"`.
    #[serde(rename = "Name")]
    pub name: String,
}

impl WireMessage for MessagePackMappedName {
    const NAME: &'static str = "interop.msgpack-map";
    const VERSION: u32 = 1;
}

/// C3 MessagePack property-name map reply (`interop.msgpack-map-reply.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackMappedReply {
    /// Echoed map entry `"Name"`.
    #[serde(rename = "Name")]
    pub name: String,
    /// Acceptance indicator `"Accepted"`.
    #[serde(rename = "Accepted")]
    pub accepted: bool,
}

impl WireMessage for MessagePackMappedReply {
    const NAME: &'static str = "interop.msgpack-map-reply";
    const VERSION: u32 = 1;
}

/// C4 MemoryPack contract (`interop.memorypack-name.V1`, fail-closed until golden vector approval).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryPackNameMessage {
    /// Nullable declared `Name` field.
    #[serde(rename = "Name")]
    pub name: Option<String>,
}

impl WireMessage for MemoryPackNameMessage {
    const NAME: &'static str = "interop.memorypack-name";
    const VERSION: u32 = 1;
}

impl MemoryPackEncode for MemoryPackNameMessage {
    fn encode_memorypack(&self, writer: &mut MemoryPackWriter) -> Result<(), WolverineError> {
        writer.write_object_header(1)?;
        writer.write_string(self.name.as_deref())
    }
}

impl MemoryPackDecode for MemoryPackNameMessage {
    fn decode_memorypack(reader: &mut MemoryPackReader<'_>) -> Result<Self, WolverineError> {
        reader.expect_object_header(1)?;
        let name = reader.read_string()?;
        Ok(Self { name })
    }
}

/// C4 MemoryPack reply (`interop.memorypack-reply.V1`, typed `MemoryPack 1.21.3` framing).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryPackNameReply {
    /// Echoed nullable `Name` field.
    #[serde(rename = "Name")]
    pub name: Option<String>,
    /// Acceptance indicator.
    #[serde(rename = "Accepted")]
    pub accepted: bool,
}

impl WireMessage for MemoryPackNameReply {
    const NAME: &'static str = "interop.memorypack-reply";
    const VERSION: u32 = 1;
}

impl MemoryPackEncode for MemoryPackNameReply {
    fn encode_memorypack(&self, writer: &mut MemoryPackWriter) -> Result<(), WolverineError> {
        writer.write_object_header(2)?;
        writer.write_string(self.name.as_deref())?;
        writer.write_bool(self.accepted)
    }
}

impl MemoryPackDecode for MemoryPackNameReply {
    fn decode_memorypack(reader: &mut MemoryPackReader<'_>) -> Result<Self, WolverineError> {
        reader.expect_object_header(2)?;
        let name = reader.read_string()?;
        let accepted = reader.read_bool()?;
        Ok(Self { name, accepted })
    }
}

/// C5 Google.Protobuf body contract (`interop.protobuf-name.V1`: `string name = 1`).
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize, prost::Message)]
#[serde(deny_unknown_fields)]
pub struct TestProtobufMessage {
    /// Protobuf field 1 (`string name = 1`, wire tag `0x0a`).
    #[prost(string, tag = "1")]
    pub name: String,
}

impl WireMessage for TestProtobufMessage {
    const NAME: &'static str = "interop.protobuf-name";
    const VERSION: u32 = 1;
}

/// C5 Google.Protobuf body reply (`interop.protobuf-reply.V1`: `string name = 1; bool accepted = 2`).
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize, prost::Message)]
#[serde(deny_unknown_fields)]
pub struct TestProtobufReply {
    /// Protobuf field 1 (`string name = 1`).
    #[prost(string, tag = "1")]
    pub name: String,
    /// Protobuf field 2 (`bool accepted = 2`).
    #[prost(bool, tag = "2")]
    pub accepted: bool,
}

impl WireMessage for TestProtobufReply {
    const NAME: &'static str = "interop.protobuf-reply";
    const VERSION: u32 = 1;
}

/// Builds the strict allowlisting [`NewtonsoftGraphPolicy`] for C2.
pub fn default_newtonsoft_policy() -> Result<NewtonsoftGraphPolicy, WolverineError> {
    let mut policy = NewtonsoftGraphPolicy::new().with_limits(16, 1_024, 64)?;
    policy.allow_type(ALLOWED_NEWTONSOFT_NOTE_TYPE)?;
    policy.allow_type(ALLOWED_NEWTONSOFT_DETAIL_BASE_TYPE)?;
    policy.allow_type(ALLOWED_NEWTONSOFT_GRAPH_TYPE)?;
    policy.allow_type(ALLOWED_NEWTONSOFT_RECEIPT_TYPE)?;
    Ok(policy)
}

/// One golden vector entry matching `Phase2.Contracts.MemoryPackVectorDump.VectorEntry`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryPackVectorEntry {
    /// Human-readable vector case label.
    pub case_name: String,
    /// Declared nullable `Name` value represented by these exact bytes.
    pub value: Option<String>,
    /// Exact expected byte length.
    pub byte_length: usize,
    /// Hex-encoded `MemoryPack 1.21.3` golden bytes.
    pub hex: String,
}

/// One golden reply vector entry matching `Phase2.Contracts.MemoryPackVectorDump.ReplyVectorEntry`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryPackReplyVectorEntry {
    /// Human-readable reply vector case label.
    pub case_name: String,
    /// Declared nullable `Name` value represented by these exact bytes.
    pub name: Option<String>,
    /// Declared `Accepted` flag represented by these exact bytes.
    pub accepted: bool,
    /// Exact expected byte length.
    pub byte_length: usize,
    /// Hex-encoded `MemoryPack 1.21.3` golden reply bytes.
    pub hex: String,
}

/// Golden vector bundle matching `Phase2.Contracts.MemoryPackVectorDump.VectorBundle`
/// (`--mode dump-memorypack-vectors`: camelCase `{ vectors, replies }`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryPackVectorBundle {
    /// Request golden vectors for [`MemoryPackNameMessage`].
    pub vectors: Vec<MemoryPackVectorEntry>,
    /// Reply golden vectors for [`MemoryPackNameReply`].
    #[serde(default)]
    pub replies: Vec<MemoryPackReplyVectorEntry>,
}

/// Gated C4 `MemoryPack 1.21.3` verification table (fail-closed until explicitly approved).
///
/// Every golden vector loaded via [`Self::from_vector_json`], [`Self::from_request_vector_json`],
/// [`Self::insert_request_vector`], or [`Self::insert_reply_vector`] is verified byte-for-byte
/// against [`MemoryPackCodec`] (`raddle_serialization::wolverine::memorypack`). Once approved, C4
/// codecs perform genuine typed `MemoryPack 1.21.3` encode/decode for any valid UTF-8, empty, or
/// `null` value.
#[derive(Clone, Debug, Default)]
pub struct MemoryPackGoldenTable {
    approved: bool,
    request_to_bytes: BTreeMap<Option<String>, Vec<u8>>,
    bytes_to_request: BTreeMap<Vec<u8>, Option<String>>,
    reply_to_bytes: BTreeMap<(Option<String>, bool), Vec<u8>>,
    bytes_to_reply: BTreeMap<Vec<u8>, (Option<String>, bool)>,
}

impl MemoryPackGoldenTable {
    /// Builds an empty fail-closed table (zero unverified wire guesses, zero JSON fallback).
    #[must_use]
    pub fn unapproved() -> Self {
        Self::default()
    }

    /// Builds an explicitly approved typed `MemoryPack 1.21.3` gate backed by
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

    /// Loads and byte-for-byte verifies `MemoryPack 1.21.3` golden vectors from either the
    /// camelCase bundle `{ "vectors": [...], "replies": [...] }` or a bare request-vector array.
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
    /// [`MemoryPackCodec`] and registers it.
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
    /// [`MemoryPackCodec`] and registers it.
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

/// Explicit per-endpoint body-codec selection for G1 (`C1`–`C5`).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum GrpcCodecProfile {
    /// Standard STJ JSON (`G1`, `C1`).
    StandardJson,
    /// Restricted `Newtonsoft.Json` shared-reference graph (`C2`).
    NewtonsoftGraph(NewtonsoftGraphPolicy),
    /// Strict-container MessagePack (`C3`).
    MessagePack,
    /// Gated golden-vector MemoryPack (`C4`).
    MemoryPack(Arc<MemoryPackGoldenTable>),
    /// Bounded `raddle_serialization::Protobuf` (`C5`).
    Protobuf,
    /// All explicit alias/codec profiles together.
    All {
        /// Restricted Newtonsoft policy for C2.
        newtonsoft: NewtonsoftGraphPolicy,
        /// Explicit MemoryPack golden table for C4.
        memorypack: Arc<MemoryPackGoldenTable>,
    },
}

/// Builds a [`WolverineEndpointBinding`] with every Phase 2 gRPC alias and chosen codec profile.
pub fn build_grpc_endpoint_binding(
    profile: GrpcCodecProfile,
    reply_allowlist: Arc<ReplyUriAllowlist>,
    wolverine_limits: WolverineLimits,
    codec_limits: Limits,
) -> Result<Arc<WolverineEndpointBinding>, WolverineError> {
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    aliases.register_identity::<ReadingReceipt>("interop.reading-receipt", 1)?;
    aliases.register_identity::<PutReadingAckOnly>("interop.put-reading-ack", 1)?;
    aliases.register_identity::<PutReadingFail>("interop.put-reading-fail", 1)?;
    aliases.register_identity::<ReadingV0Control>("interop.reading-v0", 0)?;
    aliases.register_identity::<NewtonsoftReadingGraph>("interop.newtonsoft-reading", 1)?;
    aliases.register_identity::<NewtonsoftReadingReceipt>("interop.newtonsoft-receipt", 1)?;
    aliases.register_identity::<MessagePackIndexedName>("interop.msgpack-indexed", 1)?;
    aliases.register_identity::<MessagePackIndexedReply>("interop.msgpack-indexed-reply", 1)?;
    aliases.register_identity::<MessagePackRecordName>("interop.msgpack-record", 1)?;
    aliases.register_identity::<MessagePackRecordReply>("interop.msgpack-record-reply", 1)?;
    aliases.register_identity::<MessagePackMappedName>("interop.msgpack-map", 1)?;
    aliases.register_identity::<MessagePackMappedReply>("interop.msgpack-map-reply", 1)?;
    aliases.register_identity::<MemoryPackNameMessage>("interop.memorypack-name", 1)?;
    aliases.register_identity::<MemoryPackNameReply>("interop.memorypack-reply", 1)?;
    aliases.register_identity::<TestProtobufMessage>("interop.protobuf-name", 1)?;
    aliases.register_identity::<TestProtobufReply>("interop.protobuf-reply", 1)?;

    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    registry.json::<ReadingReceipt>()?;
    registry.json::<PutReadingAckOnly>()?;
    registry.json::<PutReadingFail>()?;
    registry.json::<ReadingV0Control>()?;

    match profile {
        GrpcCodecProfile::StandardJson => {}
        GrpcCodecProfile::NewtonsoftGraph(policy) => {
            register_newtonsoft(&mut registry, policy)?;
        }
        GrpcCodecProfile::MessagePack => {
            register_messagepack(&mut registry)?;
        }
        GrpcCodecProfile::MemoryPack(table) => {
            register_memorypack(&mut registry, table)?;
        }
        GrpcCodecProfile::Protobuf => {
            register_protobuf(&mut registry)?;
        }
        GrpcCodecProfile::All {
            newtonsoft,
            memorypack,
        } => {
            register_newtonsoft(&mut registry, newtonsoft)?;
            register_messagepack(&mut registry)?;
            register_memorypack(&mut registry, memorypack)?;
            register_protobuf(&mut registry)?;
        }
    }

    let endpoint_codecs = EndpointCodecs::new(Arc::new(registry), codec_limits)?;
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(endpoint_codecs),
        wolverine_limits,
        reply_allowlist,
    )?
    .with_json_profile(WolverineJsonProfile::SystemTextJson)?;
    Ok(Arc::new(binding))
}

fn register_newtonsoft(
    registry: &mut Registry,
    policy: NewtonsoftGraphPolicy,
) -> Result<(), WolverineError> {
    policy.validate()?;
    registry.register::<NewtonsoftReadingGraph, NewtonsoftReadingGraph, _, _, _>(
        GrpcNewtonsoftGraphCodec(policy.clone()),
        Ok,
        Ok,
    )?;
    registry.register::<NewtonsoftReadingReceipt, NewtonsoftReadingReceipt, _, _, _>(
        GrpcNewtonsoftReceiptCodec(policy),
        Ok,
        Ok,
    )?;
    Ok(())
}

fn register_messagepack(registry: &mut Registry) -> Result<(), WolverineError> {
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

fn register_memorypack(
    registry: &mut Registry,
    table: Arc<MemoryPackGoldenTable>,
) -> Result<(), WolverineError> {
    registry.register::<MemoryPackNameMessage, MemoryPackNameMessage, _, _, _>(
        GrpcMemoryPackNameCodec(Arc::clone(&table)),
        Ok,
        Ok,
    )?;
    registry.register::<MemoryPackNameReply, MemoryPackNameReply, _, _, _>(
        GrpcMemoryPackReplyCodec(table),
        Ok,
        Ok,
    )?;
    Ok(())
}

fn register_protobuf(registry: &mut Registry) -> Result<(), WolverineError> {
    registry.register::<TestProtobufMessage, TestProtobufMessage, _, _, _>(Protobuf, Ok, Ok)?;
    registry.register::<TestProtobufReply, TestProtobufReply, _, _, _>(Protobuf, Ok, Ok)?;
    Ok(())
}

struct StrictContainerMessagePack(MessagePackLayout);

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

#[derive(Serialize)]
struct WireGrpcNewtonsoftNote<'a> {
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
struct WireGrpcNewtonsoftRef {
    #[serde(rename = "$ref")]
    reference: &'static str,
}

#[derive(Serialize)]
struct WireGrpcNewtonsoftGraph<'a> {
    #[serde(rename = "$id")]
    id: &'static str,
    #[serde(rename = "Sensor")]
    sensor: &'a str,
    #[serde(rename = "Sequence")]
    sequence: u32,
    #[serde(rename = "Primary")]
    primary: WireGrpcNewtonsoftNote<'a>,
    #[serde(rename = "Mirror")]
    mirror: WireGrpcNewtonsoftRef,
}

#[derive(Serialize)]
struct WireGrpcNewtonsoftReceipt<'a> {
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
    primary: WireGrpcNewtonsoftNote<'a>,
    #[serde(rename = "Mirror")]
    mirror: WireGrpcNewtonsoftRef,
}

struct GrpcNewtonsoftGraphCodec(NewtonsoftGraphPolicy);

impl BodyCodec<NewtonsoftReadingGraph> for GrpcNewtonsoftGraphCodec {
    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn encode(&self, message: &NewtonsoftReadingGraph, limits: Limits) -> Result<Vec<u8>, Error> {
        check_limits_valid(limits)?;
        if message.sensor.trim().is_empty() || message.primary != message.mirror {
            return Err(Error::Projection);
        }
        let wire = WireGrpcNewtonsoftGraph {
            id: "1",
            sensor: &message.sensor,
            sequence: message.sequence,
            primary: WireGrpcNewtonsoftNote {
                id: "2",
                type_name: ALLOWED_NEWTONSOFT_NOTE_TYPE,
                label: &message.primary.label,
                text: &message.primary.text,
            },
            mirror: WireGrpcNewtonsoftRef { reference: "2" },
        };
        let bytes = serde_json::to_vec(&wire).map_err(|_| Error::Projection)?;
        check_encoded_bounds(limits, &bytes)?;
        Ok(bytes)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<NewtonsoftReadingGraph, Error> {
        let normalized = normalize_newtonsoft_graph_to_value(bytes, &self.0, limits)
            .map_err(map_wolverine_err)?;
        verify_shared_note_wire_identity(bytes, limits)?;
        let graph: NewtonsoftReadingGraph =
            serde_json::from_value(normalized).map_err(|_| Error::Malformed)?;
        if graph.sensor.trim().is_empty() || graph.primary != graph.mirror {
            return Err(Error::Malformed);
        }
        Ok(graph)
    }
}

struct GrpcNewtonsoftReceiptCodec(NewtonsoftGraphPolicy);

impl BodyCodec<NewtonsoftReadingReceipt> for GrpcNewtonsoftReceiptCodec {
    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn encode(&self, message: &NewtonsoftReadingReceipt, limits: Limits) -> Result<Vec<u8>, Error> {
        check_limits_valid(limits)?;
        if message.sensor.trim().is_empty() || message.primary != message.mirror {
            return Err(Error::Projection);
        }
        let wire = WireGrpcNewtonsoftReceipt {
            id: "1",
            sensor: &message.sensor,
            sequence: message.sequence,
            accepted: message.accepted,
            shared_reference_observed: message.shared_reference_observed,
            primary: WireGrpcNewtonsoftNote {
                id: "2",
                type_name: ALLOWED_NEWTONSOFT_NOTE_TYPE,
                label: &message.primary.label,
                text: &message.primary.text,
            },
            mirror: WireGrpcNewtonsoftRef { reference: "2" },
        };
        let bytes = serde_json::to_vec(&wire).map_err(|_| Error::Projection)?;
        check_encoded_bounds(limits, &bytes)?;
        Ok(bytes)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<NewtonsoftReadingReceipt, Error> {
        let normalized = normalize_newtonsoft_graph_to_value(bytes, &self.0, limits)
            .map_err(map_wolverine_err)?;
        verify_shared_note_wire_identity(bytes, limits)?;
        let receipt: NewtonsoftReadingReceipt =
            serde_json::from_value(normalized).map_err(|_| Error::Malformed)?;
        if receipt.sensor.trim().is_empty() || receipt.primary != receipt.mirror {
            return Err(Error::Malformed);
        }
        Ok(receipt)
    }
}

struct GrpcMemoryPackNameCodec(Arc<MemoryPackGoldenTable>);

impl BodyCodec<MemoryPackNameMessage> for GrpcMemoryPackNameCodec {
    fn content_type(&self) -> &'static str {
        MEMORYPACK_CONTENT_TYPE
    }

    fn encode(&self, message: &MemoryPackNameMessage, limits: Limits) -> Result<Vec<u8>, Error> {
        check_limits_valid(limits)?;
        if !self.0.is_approved() {
            return Err(Error::Unsupported);
        }
        MemoryPackCodec::<MemoryPackNameMessage>::new().encode(message, limits)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<MemoryPackNameMessage, Error> {
        check_encoded_bounds(limits, bytes)?;
        if bytes.is_empty() {
            return Err(Error::Malformed);
        }
        if !self.0.is_approved() {
            return Err(Error::Unsupported);
        }
        MemoryPackCodec::<MemoryPackNameMessage>::new().decode(bytes, limits)
    }
}

struct GrpcMemoryPackReplyCodec(Arc<MemoryPackGoldenTable>);

impl BodyCodec<MemoryPackNameReply> for GrpcMemoryPackReplyCodec {
    fn content_type(&self) -> &'static str {
        MEMORYPACK_CONTENT_TYPE
    }

    fn encode(&self, message: &MemoryPackNameReply, limits: Limits) -> Result<Vec<u8>, Error> {
        check_limits_valid(limits)?;
        if !self.0.is_approved() {
            return Err(Error::Unsupported);
        }
        MemoryPackCodec::<MemoryPackNameReply>::new().encode(message, limits)
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<MemoryPackNameReply, Error> {
        check_encoded_bounds(limits, bytes)?;
        if bytes.is_empty() {
            return Err(Error::Malformed);
        }
        if !self.0.is_approved() {
            return Err(Error::Unsupported);
        }
        MemoryPackCodec::<MemoryPackNameReply>::new().decode(bytes, limits)
    }
}

fn verify_shared_note_wire_identity(bytes: &[u8], limits: Limits) -> Result<(), Error> {
    check_encoded_bounds(limits, bytes)?;
    let trimmed = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let raw: Value = serde_json::from_slice(trimmed).map_err(|_| Error::Malformed)?;
    let root = raw.as_object().ok_or(Error::Malformed)?;
    let primary = root
        .get("Primary")
        .and_then(Value::as_object)
        .ok_or(Error::Malformed)?;
    let mirror = root
        .get("Mirror")
        .and_then(Value::as_object)
        .ok_or(Error::Malformed)?;

    let primary_def = allowlisted_note_id(primary);
    let mirror_def = allowlisted_note_id(mirror);
    match (primary_def, mirror_def) {
        (Some(id), None) if mirror.get("$ref").and_then(Value::as_str) == Some(id) => Ok(()),
        (None, Some(id)) if primary.get("$ref").and_then(Value::as_str) == Some(id) => Ok(()),
        _ => Err(Error::Malformed),
    }
}

fn allowlisted_note_id(obj: &Map<String, Value>) -> Option<&str> {
    if obj.get("$type").and_then(Value::as_str) != Some(ALLOWED_NEWTONSOFT_NOTE_TYPE) {
        return None;
    }
    obj.get("$id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
}

fn map_wolverine_err(error: WolverineError) -> Error {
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
