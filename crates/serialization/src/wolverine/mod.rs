//! Opt-in Wolverine V6.62.0 wire interoperability foundation.
//!
//! All types in this module sit behind `feature = "wolverine-interop"` (default
//! disabled) and leave native Raddle wire framing, defaults, and custody
//! semantics unchanged. Foreign headers (`source`, `tenant-id`, `user-name`,
//! `destination`, `reply-uri`) are retained as untrusted metadata and never
//! confer origin or tenant authority.

pub mod alias;
pub mod binary;
pub mod cloudevents;
pub mod codecs;
pub mod identity;
pub mod memorypack;
pub mod metadata;
pub mod timestamp;
pub mod uri;

use raddle::wire::Envelope;

pub use alias::{
    ContractKey, WolverineAliasRegistry, WolverineEndpointBinding, WolverineJsonProfile,
    format_message_identity,
};
pub use binary::{
    FAILURE_ACKNOWLEDGEMENT_TYPE, FailureAcknowledgement, PING_MESSAGE_TYPE, RawBinaryEnvelope,
    WOLVERINE_BINARY_BATCH_MEDIA, WOLVERINE_BINARY_SINGLE_MEDIA, WOLVERINE_INTRINSIC_MEDIA,
    WolverineBinaryLimits,
};
pub use cloudevents::{
    CLOUDEVENTS_JSON_CONTENT_TYPE, CLOUDEVENTS_SPEC_VERSION, CLOUDEVENTS_STRUCTURED_MEDIA,
    CoalescedSignalRBatch, WolverineCloudEventsMapper, WolverineCloudEventsOptions,
};
pub use codecs::{MEMORYPACK_CONTENT_TYPE, NewtonsoftGraphCodec, NewtonsoftGraphPolicy};
pub use memorypack::{
    MEMORYPACK_MAX_PROTOCOL_MEMBERS, MEMORYPACK_NULL_COLLECTION, MEMORYPACK_NULL_OBJECT,
    MemoryPackCodec, MemoryPackDecode, MemoryPackEncode, MemoryPackLimits, MemoryPackReader,
    MemoryPackWriter,
};
pub use metadata::{
    DEFAULT_DLQ_NAME, DuplicateHeaderPolicy, MAX_EXCEPTION_STACK_CHARS, PROTOCOL_VERSION_KEY,
    PROTOCOL_VERSION_VALUE, RESERVED_BINARY_HEADERS, WireTimestampMode, WolverineDlqHeaders,
    WolverineMetadata,
};
pub use timestamp::{BooleanWireStyle, TimestampWireFormat};
pub use uri::{
    CustomSchemeKind, ReplyUriAllowlist, ReplyUriPrefix, SqlUriDialect, WolverineEndpointUri,
};

/// Payload-free failure at the opt-in Wolverine wire boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum WolverineError {
    /// Declared count, length, header, depth, node, or frame byte bound exceeded.
    #[error("wolverine wire limit exceeded")]
    Limits,
    /// Malformed, truncated, invalid UTF-8, invalid timestamp, or trailing data.
    #[error("invalid wolverine wire message")]
    Malformed,
    /// Unregistered alias, media type, scheme, protocol version, or `$type`.
    #[error("unsupported wolverine contract, media type, or wire profile")]
    Unsupported,
    /// Invalid or duplicate local interop configuration.
    #[error("invalid wolverine interop configuration")]
    Configuration,
    /// Lossy, cyclic, or unrepresentable projection across the boundary.
    #[error("message cannot be projected across the wolverine boundary")]
    Projection,
    /// Protected Raddle envelope cannot cross a plaintext Wolverine profile.
    #[error("protected raddle envelope cannot cross plaintext wolverine profile")]
    UnsupportedProtection,
    /// Duplicate reserved header or disallowed metadata mutation.
    #[error("reserved or duplicate wolverine metadata")]
    Reserved,
    /// Incoming `reply-uri` is malformed, listen-only, or absent from the allowlist.
    #[error("reply-uri is not in the configured allowlist")]
    UnallowlistedReplyUri,
}

impl From<crate::Error> for WolverineError {
    fn from(error: crate::Error) -> Self {
        match error {
            crate::Error::Limits => Self::Limits,
            crate::Error::Malformed => Self::Malformed,
            crate::Error::Unsupported => Self::Unsupported,
            crate::Error::Configuration => Self::Configuration,
            crate::Error::Projection => Self::Projection,
            crate::Error::UnsupportedProtection => Self::UnsupportedProtection,
            crate::Error::Reserved => Self::Reserved,
        }
    }
}

/// Finite admission bounds shared across Wolverine binary, metadata, URI, and
/// SignalR coalescing parsers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WolverineLimits {
    /// Binary single/batch `EnvelopeSerializer` frame bounds.
    pub binary: WolverineBinaryLimits,
    /// Maximum number of retained foreign headers in `WolverineMetadata`.
    pub max_foreign_headers: usize,
    /// Maximum UTF-8 byte length of a foreign header key.
    pub max_foreign_header_key_bytes: usize,
    /// Maximum UTF-8 byte length of a foreign header value.
    pub max_foreign_header_value_bytes: usize,
    /// Maximum byte length of a Wolverine endpoint URI string.
    pub max_uri_bytes: usize,
    /// Maximum byte length of a `FailureAcknowledgement` body.
    pub max_failure_ack_bytes: usize,
    /// Maximum items allowed in one coalesced SignalR batch wrapper.
    pub max_coalesced_items: usize,
    /// Maximum UTF-8 byte length of one coalesced SignalR batch JSON frame.
    pub max_coalesced_frame_bytes: usize,
}

impl Default for WolverineLimits {
    fn default() -> Self {
        Self {
            binary: WolverineBinaryLimits::default(),
            max_foreign_headers: 128,
            max_foreign_header_key_bytes: 256,
            max_foreign_header_value_bytes: 16_384,
            max_uri_bytes: 2_048,
            max_failure_ack_bytes: 65_536,
            max_coalesced_items: 1_000,
            max_coalesced_frame_bytes: 4 * 1024 * 1024,
        }
    }
}

impl WolverineLimits {
    /// Validates that all configured bounds are non-zero and self-consistent.
    pub fn validate(self) -> Result<(), WolverineError> {
        self.binary.validate()?;
        if self.max_foreign_headers == 0
            || self.max_foreign_header_key_bytes == 0
            || self.max_foreign_header_value_bytes == 0
            || self.max_uri_bytes == 0
            || self.max_failure_ack_bytes < 16
            || self.max_coalesced_items == 0
            || self.max_coalesced_frame_bytes == 0
        {
            return Err(WolverineError::Configuration);
        }
        Ok(())
    }
}

/// Validated canonical Raddle envelope paired with retained Wolverine metadata.
#[derive(Clone, Debug)]
pub struct WolverineEnvelope {
    /// Canonical native envelope ready for independent trusted-origin custody.
    pub envelope: Envelope,
    /// Losslessly retained foreign Wolverine metadata sidecar.
    pub metadata: WolverineMetadata,
}

/// Transport-level control signal recognized before typed body decoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WolverineControlKind {
    /// Wolverine connectivity probe (`message-type = "wolverine-ping"` or `"ping"`).
    Ping,
    /// Kafka null-payload tombstone record.
    KafkaTombstone,
    /// MQTT zero-byte `binary/intrinsic` retained-message clear signal.
    MqttIntrinsicClear,
}

/// Decoded outcome from an opt-in Wolverine wire binding.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum WolverineDecoded {
    /// Typed application message projected into a validated canonical envelope.
    Message(WolverineEnvelope),
    /// Empty-body response acknowledgement (`is-response = true` and empty body).
    EmptyAck(WolverineMetadata),
    /// Remote invocation failure acknowledgement (`binary/wolverine`).
    FailureAck {
        /// Retained outer envelope metadata (callers must verify `conversation_id`).
        metadata: WolverineMetadata,
        /// Decoded mixed-endian request ID and UTF-8 diagnostic text.
        ack: FailureAcknowledgement,
    },
    /// Non-application transport control signal.
    Control {
        /// Specific control signal kind.
        kind: WolverineControlKind,
        /// Retained outer metadata associated with the control signal.
        metadata: WolverineMetadata,
    },
}

/// Alias matching the blueprint wire-disposition vocabulary.
pub type WolverineWireDisposition = WolverineDecoded;

/// Alias matching the blueprint wire-limits vocabulary.
pub type WolverineWireLimits = WolverineLimits;
