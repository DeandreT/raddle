//! Shared Phase 2 Wolverine V6.62.0 interoperability contracts and fixed test vectors.
//!
//! All contracts map explicitly between canonical Raddle `(name, version)` pairs and
//! Wolverine `[MessageIdentity("...", Version = n)]` wire aliases without runtime type
//! activation or implicit CLR name fallback.

use chrono::{DateTime, Utc};
use raddle::wire::WireMessage;
use raddle_serialization::wolverine::{
    MemoryPackDecode, MemoryPackEncode, MemoryPackReader, MemoryPackWriter, WolverineAliasRegistry,
    WolverineError,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Primary configured interop tenant (`tenant-a`).
pub const TENANT_A: &str = "tenant-a";
/// Opposite tenant used for cross-tenant refusal checks (`tenant-b`).
pub const TENANT_B: &str = "tenant-b";
/// HTTP header carrying the authenticated tenant identity for H1/H2/S1/S2.
pub const TENANT_HEADER: &str = "x-interop-tenant";
/// HTTP header carrying the deterministic request identifier.
pub const REQUEST_ID_HEADER: &str = "x-interop-request-id";

/// Deterministic sample sensor name (`sensor-7`).
pub const SAMPLE_SENSOR: &str = "sensor-7";
/// Deterministic sample sequence number (`42`).
pub const SAMPLE_SEQUENCE: u32 = 42;
/// Deterministic non-ASCII UTF-8 sample note (`München 🌐`).
pub const SAMPLE_NOTE: &str = "München 🌐";
/// Sensor identifier that yields an explicit missing / `404 Not Found` response.
pub const MISSING_SENSOR: &str = "missing";
/// Stable fixture error token asserted in `FailureAcknowledgement` payloads.
pub const FAILURE_ERROR_TOKEN: &str = "INTEROP_CONTROLLED_FAILURE";

/// Default SignalR client/hub operation name (`ReceiveMessage`).
pub const SIGNALR_DEFAULT_OP: &str = "ReceiveMessage";
/// Named SignalR operation for S2 `single-named` (`ReceiveInterop`).
pub const SIGNALR_NAMED_OP: &str = "ReceiveInterop";
/// Coalesced SignalR operation name (`ReceiveCoalescedMessages`).
pub const SIGNALR_COALESCED_OP: &str = "ReceiveCoalescedMessages";

/// Exact CLR `$type` discriminator allowlisted for H2 and C2 (`Interop.Note, Phase2.Contracts`).
pub const ALLOWED_NEWTONSOFT_NOTE_TYPE: &str = "Interop.Note, Phase2.Contracts";
/// Enclosing base type name declared in `Phase2.Contracts`.
pub const ALLOWED_NEWTONSOFT_DETAIL_BASE_TYPE: &str = "Interop.DetailBase, Phase2.Contracts";
/// Enclosing graph request type name declared in `Phase2.Contracts`.
pub const ALLOWED_NEWTONSOFT_GRAPH_TYPE: &str = "Interop.NewtonsoftReadingGraph, Phase2.Contracts";
/// Enclosing graph receipt type name declared in `Phase2.Contracts`.
pub const ALLOWED_NEWTONSOFT_RECEIPT_TYPE: &str =
    "Interop.NewtonsoftReadingReceipt, Phase2.Contracts";

/// Fixed primary request UUID (`00112233-4455-6677-8899-aabbccddeeff`).
pub const SAMPLE_REQUEST_ID: Uuid = Uuid::from_u128(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff);
/// Fixed secondary request UUID (`11223344-5566-7788-99aa-bbccddeeff00`).
pub const SAMPLE_SECONDARY_REQUEST_ID: Uuid =
    Uuid::from_u128(0x1122_3344_5566_7788_99aa_bbcc_ddee_ff00);
/// Fixed reply UUID (`ffeeddcc-bbaa-9988-7766-554433221100`).
pub const SAMPLE_REPLY_ID: Uuid = Uuid::from_u128(0xffee_ddcc_bbaa_9988_7766_5544_3322_1100);

/// Expected 16-byte `.NET Guid.ToByteArray()` mixed-endian layout for [`SAMPLE_REQUEST_ID`].
pub const SAMPLE_REQUEST_DOTNET_GUID_BYTES: [u8; 16] = [
    0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
];

/// Unix epoch seconds for `2026-12-09T12:00:00Z`.
pub const FIXED_UTC_UNIX_SECS: i64 = 1_796_817_600;

/// Returns the fixed deterministic UTC timestamp (`2026-12-09T12:00:00Z`).
#[must_use]
pub fn fixed_utc_timestamp() -> DateTime<Utc> {
    DateTime::from_timestamp(FIXED_UTC_UNIX_SECS, 0).unwrap_or(DateTime::UNIX_EPOCH)
}

/// Common Phase 2 request contract (`interop.put-reading.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutReading {
    /// Sensor identifier (e.g., `"sensor-7"`).
    pub sensor: String,
    /// Sequence number (e.g., `42`).
    pub sequence: u32,
    /// Optional non-ASCII UTF-8 note (e.g., `Some("München 🌐")`).
    #[serde(default)]
    pub note: Option<String>,
}

impl PutReading {
    /// Builds the fixed deterministic sample payload (`sensor-7`, `42`, `"München 🌐"`).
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

/// Common Phase 2 reply contract (`interop.reading-receipt.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadingReceipt {
    /// Echoed sensor identifier.
    pub sensor: String,
    /// Echoed sequence number.
    pub sequence: u32,
    /// Acceptance indicator.
    pub accepted: bool,
}

impl WireMessage for ReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

/// Declared no-reply / ack-only invoke contract (`interop.put-reading-ack.V1`).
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

/// Controlled handler-failure command (`interop.put-reading-fail.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutReadingFail {
    /// Sensor identifier.
    pub sensor: String,
    /// Sequence number.
    pub sequence: u32,
    /// Stable fixture token expected back inside `FailureAcknowledgement`.
    pub token: String,
}

impl WireMessage for PutReadingFail {
    const NAME: &'static str = "interop.put-reading-fail";
    const VERSION: u32 = 1;
}

/// Version-zero alias control: Wolverine omits `.V0` (`interop.reading-v0`).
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

/// First distinguishable SignalR publication event for S2 coalescing (`interop.signalr-event-a.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalREventA {
    /// Sensor identifier.
    pub sensor: String,
    /// Sequence number.
    pub sequence: u32,
    /// Optional UTF-8 note.
    #[serde(default)]
    pub note: Option<String>,
}

impl WireMessage for SignalREventA {
    const NAME: &'static str = "interop.signalr-event-a";
    const VERSION: u32 = 1;
}

/// Second distinguishable SignalR publication event for S2 coalescing (`interop.signalr-event-b.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalREventB {
    /// Sensor identifier.
    pub sensor: String,
    /// Sequence number.
    pub sequence: u32,
    /// Optional UTF-8 note.
    #[serde(default)]
    pub note: Option<String>,
}

impl WireMessage for SignalREventB {
    const NAME: &'static str = "interop.signalr-event-b";
    const VERSION: u32 = 1;
}

/// Explicit named-operation SignalR notice for S2 `single-named` (`interop.signalr-named.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalRNamedNotice {
    /// Sensor identifier.
    pub sensor: String,
    /// Sequence number.
    pub sequence: u32,
    /// Optional UTF-8 note.
    #[serde(default)]
    pub note: Option<String>,
}

impl WireMessage for SignalRNamedNotice {
    const NAME: &'static str = "interop.signalr-named";
    const VERSION: u32 = 1;
}

/// Allowlisted derived detail payload (`Interop.Note, Phase2.Contracts`) for H2 and C2.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InteropNote {
    /// Label field matching C# `DetailBase.Label`.
    #[serde(rename = "Label")]
    pub label: String,
    /// Text field matching C# `Note.Text`.
    #[serde(rename = "Text")]
    pub text: String,
}

/// Shared-reference Newtonsoft graph request (`interop.newtonsoft-reading.V1`).
///
/// On the wire, `Primary` and `Mirror` must reference the same `Interop.Note, Phase2.Contracts`
/// object via `$id` and `$ref`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewtonsoftReadingGraph {
    /// Sensor identifier (`Sensor`).
    #[serde(rename = "Sensor")]
    pub sensor: String,
    /// Sequence number (`Sequence`).
    #[serde(rename = "Sequence")]
    pub sequence: u32,
    /// Primary `Interop.Note` reference (`Primary`).
    #[serde(rename = "Primary")]
    pub primary: InteropNote,
    /// Shared mirror `Interop.Note` reference (`Mirror`).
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
    /// Sensor identifier (`Sensor`).
    #[serde(rename = "Sensor")]
    pub sensor: String,
    /// Sequence number (`Sequence`).
    #[serde(rename = "Sequence")]
    pub sequence: u32,
    /// Acceptance indicator (`Accepted`).
    #[serde(rename = "Accepted")]
    pub accepted: bool,
    /// True when the receiver verified shared `$id`/`$ref` identity (`SharedReferenceObserved`).
    #[serde(rename = "SharedReferenceObserved")]
    pub shared_reference_observed: bool,
    /// Primary echoed `Interop.Note` (`Primary`).
    #[serde(rename = "Primary")]
    pub primary: InteropNote,
    /// Shared mirror echoed `Interop.Note` (`Mirror`).
    #[serde(rename = "Mirror")]
    pub mirror: InteropNote,
}

impl NewtonsoftReadingReceipt {
    /// Constructs a validated shared-reference receipt from a verified request graph.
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

/// C3 MessagePack shape 1: positional `[Key(0)] Name` array (`interop.msgpack-indexed.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackIndexedName {
    /// Single positional field `Name`.
    #[serde(rename = "Name")]
    pub name: String,
}

impl WireMessage for MessagePackIndexedName {
    const NAME: &'static str = "interop.msgpack-indexed";
    const VERSION: u32 = 1;
}

/// C3 MessagePack shape 1 reply (`interop.msgpack-indexed-reply.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackIndexedReply {
    /// Echoed positional field `Name`.
    #[serde(rename = "Name")]
    pub name: String,
    /// Acceptance indicator `Accepted`.
    #[serde(rename = "Accepted")]
    pub accepted: bool,
}

impl WireMessage for MessagePackIndexedReply {
    const NAME: &'static str = "interop.msgpack-indexed-reply";
    const VERSION: u32 = 1;
}

/// C3 MessagePack shape 2: pinned record as positional array (`interop.msgpack-record.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackRecordName {
    /// Single positional record field `Name`.
    #[serde(rename = "Name")]
    pub name: String,
}

impl WireMessage for MessagePackRecordName {
    const NAME: &'static str = "interop.msgpack-record";
    const VERSION: u32 = 1;
}

/// C3 MessagePack shape 2 reply (`interop.msgpack-record-reply.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePackRecordReply {
    /// Echoed record field `Name`.
    #[serde(rename = "Name")]
    pub name: String,
    /// Acceptance indicator `Accepted`.
    #[serde(rename = "Accepted")]
    pub accepted: bool,
}

impl WireMessage for MessagePackRecordReply {
    const NAME: &'static str = "interop.msgpack-record-reply";
    const VERSION: u32 = 1;
}

/// C3 MessagePack shape 3: property-name map `{"Name": value}` (`interop.msgpack-map.V1`).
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

/// C3 MessagePack shape 3 reply (`interop.msgpack-map-reply.V1`).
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

/// C4 MemoryPack contract (`interop.memorypack-name.V1`, gated on pinned 1.21.3 golden vectors).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryPackNameMessage {
    /// Nullable declared `Name` field supporting non-ASCII, empty, and null controls.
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
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TestProtobufMessage {
    /// Protobuf field 1 (`string name = 1`, wire tag `0x0a`).
    pub name: String,
}

impl WireMessage for TestProtobufMessage {
    const NAME: &'static str = "interop.protobuf-name";
    const VERSION: u32 = 1;
}

/// C5 Google.Protobuf body reply (`interop.protobuf-reply.V1`: `string name = 1; bool accepted = 2`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TestProtobufReply {
    /// Protobuf field 1 (`string name = 1`).
    pub name: String,
    /// Protobuf field 2 (`bool accepted = 2`).
    pub accepted: bool,
}

impl WireMessage for TestProtobufReply {
    const NAME: &'static str = "interop.protobuf-reply";
    const VERSION: u32 = 1;
}

/// Registers every Phase 2 HTTP/gRPC/SignalR/Codec wire alias in `aliases`.
pub fn register_interop_aliases(
    aliases: &mut WolverineAliasRegistry,
) -> Result<(), WolverineError> {
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    aliases.register_identity::<ReadingReceipt>("interop.reading-receipt", 1)?;
    aliases.register_identity::<PutReadingAckOnly>("interop.put-reading-ack", 1)?;
    aliases.register_identity::<PutReadingFail>("interop.put-reading-fail", 1)?;
    // Version 0 omits the `.V0` suffix on the wire.
    aliases.register_identity::<ReadingV0Control>("interop.reading-v0", 0)?;
    aliases.register_identity::<SignalREventA>("interop.signalr-event-a", 1)?;
    aliases.register_identity::<SignalREventB>("interop.signalr-event-b", 1)?;
    aliases.register_identity::<SignalRNamedNotice>("interop.signalr-named", 1)?;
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
    Ok(())
}
