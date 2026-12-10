//! Bounded Wolverine V6.62.0 binary `EnvelopeSerializer` single/batch framing
//! and `FailureAcknowledgement` (`binary/wolverine`) codec.
//!
//! Verified upstream authorities (`3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e`):
//! - `EnvelopeSerializer.cs` (`abb9b9e2`)
//! - `BinaryWriterExtensions.cs` (`ffff1e99`)
//! - `EnvelopeReaderLimits.cs` (`bb3be0b0`)
//! - `FailureAcknowledgement.cs` (`d8ed897f`)

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::WolverineError;
use super::identity::{from_dotnet_guid_bytes, to_dotnet_guid_bytes};
use super::metadata::is_reserved_binary_header;
use super::timestamp::{dotnet_binary_to_utc, utc_to_dotnet_binary};

/// Media type for one binary Wolverine envelope (`/_wolverine/invoke`).
pub const WOLVERINE_BINARY_SINGLE_MEDIA: &str = "binary/wolverine-envelope";

/// Media type for a binary Wolverine envelope batch (`/_wolverine/batch/{queue}`).
pub const WOLVERINE_BINARY_BATCH_MEDIA: &str = "binary/wolverine-envelopes";

/// Media type for intrinsic Wolverine control/failure payloads.
pub const WOLVERINE_INTRINSIC_MEDIA: &str = "binary/wolverine";

/// Canonical `message-type` of Wolverine's `FailureAcknowledgement`.
pub const FAILURE_ACKNOWLEDGEMENT_TYPE: &str =
    "Wolverine.Runtime.RemoteInvocation.FailureAcknowledgement";

/// Canonical `message-type` of Wolverine's connectivity ping envelope.
pub const PING_MESSAGE_TYPE: &str = "wolverine-ping";

/// Finite bounds for Wolverine binary single/batch framing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WolverineBinaryLimits {
    /// Maximum envelopes in a batch frame (default `1_000`, matching
    /// `EnvelopeReaderLimits.cs`).
    pub max_batch_envelopes: usize,
    /// Maximum header pairs per envelope (default `128`).
    pub max_headers_per_envelope: usize,
    /// Maximum payload body bytes per envelope (default 4 MiB).
    pub max_body_bytes: usize,
    /// Maximum total encoded frame bytes across a single or batch frame
    /// (default 16 MiB).
    pub max_total_frame_bytes: usize,
    /// Maximum UTF-8 byte length of one binary header key (default 256).
    pub max_header_key_bytes: usize,
    /// Maximum UTF-8 byte length of one binary header value (default 16,384,
    /// comfortably covering Wolverine's 8,207-char truncated `exception-stack`).
    pub max_header_value_bytes: usize,
    /// Reject unread trailing bytes after a single or batch frame (default `true`).
    pub reject_trailing_bytes: bool,
    /// Reject duplicate reserved binary headers in one envelope (default `true`).
    pub reject_duplicate_reserved: bool,
}

impl Default for WolverineBinaryLimits {
    fn default() -> Self {
        Self {
            max_batch_envelopes: 1_000,
            max_headers_per_envelope: 128,
            max_body_bytes: 4 * 1024 * 1024,
            max_total_frame_bytes: 16 * 1024 * 1024,
            max_header_key_bytes: 256,
            max_header_value_bytes: 16_384,
            reject_trailing_bytes: true,
            reject_duplicate_reserved: true,
        }
    }
}

impl WolverineBinaryLimits {
    /// Validates that all configured limits are non-zero and fit within
    /// `.NET BinaryReader` `i32` wire counts.
    pub fn validate(self) -> Result<(), WolverineError> {
        let max_i32 = i32::MAX as usize;
        if self.max_batch_envelopes == 0
            || self.max_batch_envelopes > max_i32
            || self.max_headers_per_envelope == 0
            || self.max_headers_per_envelope > max_i32
            || self.max_body_bytes == 0
            || self.max_body_bytes > max_i32
            || self.max_total_frame_bytes == 0
            || self.max_header_key_bytes == 0
            || self.max_header_key_bytes > max_i32
            || self.max_header_value_bytes == 0
            || self.max_header_value_bytes > max_i32
        {
            return Err(WolverineError::Configuration);
        }
        Ok(())
    }
}

/// Raw decoded or outgoing Wolverine binary envelope frame, preserving exact
/// header wire order for golden diffing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RawBinaryEnvelope {
    /// UTC timestamp carried in the leading `i64LE` `.NET DateTime.ToBinary()` field.
    pub sent_at: DateTime<Utc>,
    /// Ordered header `(key, value)` pairs as serialized on the wire.
    pub headers: Vec<(String, String)>,
    /// Raw payload bytes following `i32LE payload_byte_count`.
    pub body: Vec<u8>,
}

/// Decoded body of `Wolverine.Runtime.RemoteInvocation.FailureAcknowledgement`
/// (`content-type = "binary/wolverine"`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailureAcknowledgement {
    /// Non-nil correlation request ID encoded in `.NET Guid.ToByteArray()` mixed-endian order.
    pub request_id: Uuid,
    /// UTF-8 failure diagnostic text immediately following the 16-byte GUID.
    pub message: String,
}

/// Encodes one Wolverine binary envelope (`EnvelopeSerializer.Write`).
pub fn encode_single(
    frame: &RawBinaryEnvelope,
    limits: WolverineBinaryLimits,
) -> Result<Vec<u8>, WolverineError> {
    limits.validate()?;
    let mut out = Vec::new();
    encode_single_into(&mut out, frame, limits)?;
    Ok(out)
}

/// Decodes one Wolverine binary envelope (`EnvelopeSerializer.ReadFromData`).
pub fn decode_single(
    bytes: &[u8],
    limits: WolverineBinaryLimits,
) -> Result<RawBinaryEnvelope, WolverineError> {
    limits.validate()?;
    if bytes.len() > limits.max_total_frame_bytes {
        return Err(WolverineError::Limits);
    }
    let mut cursor = 0usize;
    let frame = decode_single_at(bytes, &mut cursor, limits)?;
    if limits.reject_trailing_bytes && cursor != bytes.len() {
        return Err(WolverineError::Malformed);
    }
    Ok(frame)
}

/// Encodes a count-prefixed batch of Wolverine binary envelopes
/// (`EnvelopeSerializer.WriteMany`).
pub fn encode_batch(
    frames: &[RawBinaryEnvelope],
    limits: WolverineBinaryLimits,
) -> Result<Vec<u8>, WolverineError> {
    limits.validate()?;
    if frames.len() > limits.max_batch_envelopes {
        return Err(WolverineError::Limits);
    }
    let count = i32::try_from(frames.len()).map_err(|_| WolverineError::Limits)?;
    let mut out = Vec::new();
    out.extend_from_slice(&count.to_le_bytes());
    if out.len() > limits.max_total_frame_bytes {
        return Err(WolverineError::Limits);
    }
    for frame in frames {
        encode_single_into(&mut out, frame, limits)?;
    }
    Ok(out)
}

/// Decodes a count-prefixed batch of Wolverine binary envelopes
/// (`EnvelopeSerializer.ReadMany`).
pub fn decode_batch(
    bytes: &[u8],
    limits: WolverineBinaryLimits,
) -> Result<Vec<RawBinaryEnvelope>, WolverineError> {
    limits.validate()?;
    if bytes.len() > limits.max_total_frame_bytes {
        return Err(WolverineError::Limits);
    }
    let mut cursor = 0usize;
    let count_raw = read_i32_le(bytes, &mut cursor)?;
    if count_raw < 0 {
        return Err(WolverineError::Malformed);
    }
    let count = usize::try_from(count_raw).map_err(|_| WolverineError::Limits)?;
    if count > limits.max_batch_envelopes {
        return Err(WolverineError::Limits);
    }
    // Each single envelope occupies at least 16 bytes (8 sent_at + 4 header_count + 4 body_len).
    let min_remaining = count.checked_mul(16).ok_or(WolverineError::Limits)?;
    if bytes.len().saturating_sub(cursor) < min_remaining {
        return Err(WolverineError::Malformed);
    }
    let mut frames = Vec::with_capacity(count);
    for _ in 0..count {
        frames.push(decode_single_at(bytes, &mut cursor, limits)?);
    }
    if limits.reject_trailing_bytes && cursor != bytes.len() {
        return Err(WolverineError::Malformed);
    }
    Ok(frames)
}

/// Encodes a `FailureAcknowledgement` body: 16 mixed-endian `.NET Guid` bytes
/// followed directly by UTF-8 message bytes with no inner length prefix.
pub fn encode_failure_ack(
    ack: &FailureAcknowledgement,
    max_bytes: usize,
) -> Result<Vec<u8>, WolverineError> {
    if max_bytes < 16 {
        return Err(WolverineError::Configuration);
    }
    if ack.request_id.is_nil() {
        return Err(WolverineError::Malformed);
    }
    let total = 16usize
        .checked_add(ack.message.len())
        .ok_or(WolverineError::Limits)?;
    if total > max_bytes {
        return Err(WolverineError::Limits);
    }
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&to_dotnet_guid_bytes(ack.request_id));
    out.extend_from_slice(ack.message.as_bytes());
    Ok(out)
}

/// Decodes a `FailureAcknowledgement` body (`binary/wolverine`).
pub fn decode_failure_ack(
    bytes: &[u8],
    max_bytes: usize,
) -> Result<FailureAcknowledgement, WolverineError> {
    if max_bytes < 16 {
        return Err(WolverineError::Configuration);
    }
    if bytes.len() > max_bytes {
        return Err(WolverineError::Limits);
    }
    let guid_slice = bytes.get(..16).ok_or(WolverineError::Malformed)?;
    let guid_bytes: [u8; 16] = guid_slice
        .try_into()
        .map_err(|_| WolverineError::Malformed)?;
    let request_id = from_dotnet_guid_bytes(guid_bytes);
    if request_id.is_nil() {
        return Err(WolverineError::Malformed);
    }
    let message = std::str::from_utf8(&bytes[16..])
        .map_err(|_| WolverineError::Malformed)?
        .to_owned();
    Ok(FailureAcknowledgement {
        request_id,
        message,
    })
}

fn encode_single_into(
    out: &mut Vec<u8>,
    frame: &RawBinaryEnvelope,
    limits: WolverineBinaryLimits,
) -> Result<(), WolverineError> {
    if frame.headers.len() > limits.max_headers_per_envelope
        || frame.body.len() > limits.max_body_bytes
    {
        return Err(WolverineError::Limits);
    }
    let sent_at = utc_to_dotnet_binary(frame.sent_at)?;
    let header_count = i32::try_from(frame.headers.len()).map_err(|_| WolverineError::Limits)?;
    let body_len = i32::try_from(frame.body.len()).map_err(|_| WolverineError::Limits)?;

    out.extend_from_slice(&sent_at.to_le_bytes());
    out.extend_from_slice(&header_count.to_le_bytes());
    check_total(out.len(), limits)?;

    let mut seen_reserved = BTreeSet::new();
    for (key, value) in &frame.headers {
        if key.is_empty() {
            return Err(WolverineError::Malformed);
        }
        if key.len() > limits.max_header_key_bytes || value.len() > limits.max_header_value_bytes {
            return Err(WolverineError::Limits);
        }
        if limits.reject_duplicate_reserved
            && is_reserved_binary_header(key)
            && !seen_reserved.insert(key.as_str())
        {
            return Err(WolverineError::Reserved);
        }
        write_dotnet_string(out, key, limits)?;
        write_dotnet_string(out, value, limits)?;
    }

    let next_len = out
        .len()
        .checked_add(4)
        .and_then(|n| n.checked_add(frame.body.len()))
        .ok_or(WolverineError::Limits)?;
    check_total(next_len, limits)?;
    out.extend_from_slice(&body_len.to_le_bytes());
    out.extend_from_slice(&frame.body);
    Ok(())
}

fn decode_single_at(
    bytes: &[u8],
    cursor: &mut usize,
    limits: WolverineBinaryLimits,
) -> Result<RawBinaryEnvelope, WolverineError> {
    let sent_at_raw = read_i64_le(bytes, cursor)?;
    let sent_at = dotnet_binary_to_utc(sent_at_raw)?;

    let header_count_raw = read_i32_le(bytes, cursor)?;
    if header_count_raw < 0 {
        return Err(WolverineError::Malformed);
    }
    let header_count = usize::try_from(header_count_raw).map_err(|_| WolverineError::Limits)?;
    if header_count > limits.max_headers_per_envelope {
        return Err(WolverineError::Limits);
    }
    // Each header requires at least 2 bytes (two 1-byte lengths), plus 4 bytes for body length.
    let min_remaining = header_count
        .checked_mul(2)
        .and_then(|n| n.checked_add(4))
        .ok_or(WolverineError::Limits)?;
    if bytes.len().saturating_sub(*cursor) < min_remaining {
        return Err(WolverineError::Malformed);
    }

    let mut headers = Vec::with_capacity(header_count);
    let mut seen_reserved = BTreeSet::new();
    for _ in 0..header_count {
        let key = read_dotnet_string(bytes, cursor, limits.max_header_key_bytes)?;
        if key.is_empty() {
            return Err(WolverineError::Malformed);
        }
        let value = read_dotnet_string(bytes, cursor, limits.max_header_value_bytes)?;
        if limits.reject_duplicate_reserved
            && is_reserved_binary_header(&key)
            && !seen_reserved.insert(key.clone())
        {
            return Err(WolverineError::Reserved);
        }
        headers.push((key, value));
    }

    let body_len_raw = read_i32_le(bytes, cursor)?;
    if body_len_raw < 0 {
        return Err(WolverineError::Malformed);
    }
    let body_len = usize::try_from(body_len_raw).map_err(|_| WolverineError::Limits)?;
    if body_len > limits.max_body_bytes {
        return Err(WolverineError::Limits);
    }
    let body = take(bytes, cursor, body_len)?.to_vec();
    Ok(RawBinaryEnvelope {
        sent_at,
        headers,
        body,
    })
}

fn check_total(len: usize, limits: WolverineBinaryLimits) -> Result<(), WolverineError> {
    if len > limits.max_total_frame_bytes {
        return Err(WolverineError::Limits);
    }
    Ok(())
}

fn write_dotnet_string(
    out: &mut Vec<u8>,
    value: &str,
    limits: WolverineBinaryLimits,
) -> Result<(), WolverineError> {
    let mut len = u32::try_from(value.len()).map_err(|_| WolverineError::Limits)?;
    if len > i32::MAX as u32 {
        return Err(WolverineError::Limits);
    }
    while len >= 0x80 {
        out.push((len as u8) | 0x80);
        len >>= 7;
    }
    out.push(len as u8);
    let next_len = out
        .len()
        .checked_add(value.len())
        .ok_or(WolverineError::Limits)?;
    check_total(next_len, limits)?;
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn read_dotnet_string(
    bytes: &[u8],
    cursor: &mut usize,
    max_bytes: usize,
) -> Result<String, WolverineError> {
    let len = read_7bit_len(bytes, cursor)?;
    if len > max_bytes {
        return Err(WolverineError::Limits);
    }
    let raw = take(bytes, cursor, len)?;
    std::str::from_utf8(raw)
        .map(str::to_owned)
        .map_err(|_| WolverineError::Malformed)
}

fn read_7bit_len(bytes: &[u8], cursor: &mut usize) -> Result<usize, WolverineError> {
    let mut result = 0u32;
    for shift in (0..35).step_by(7) {
        let byte = take(bytes, cursor, 1)?[0];
        // The 5th byte (shift == 28) may only set bits 28..=30 (non-negative i32, no continuation).
        if shift == 28 && byte > 0x07 {
            return Err(WolverineError::Malformed);
        }
        result |= u32::from(byte & 0x7F) << shift;
        if byte & 0x80 == 0 {
            return usize::try_from(result).map_err(|_| WolverineError::Limits);
        }
    }
    Err(WolverineError::Malformed)
}

fn read_i32_le(bytes: &[u8], cursor: &mut usize) -> Result<i32, WolverineError> {
    let raw: [u8; 4] = take(bytes, cursor, 4)?
        .try_into()
        .map_err(|_| WolverineError::Malformed)?;
    Ok(i32::from_le_bytes(raw))
}

fn read_i64_le(bytes: &[u8], cursor: &mut usize) -> Result<i64, WolverineError> {
    let raw: [u8; 8] = take(bytes, cursor, 8)?
        .try_into()
        .map_err(|_| WolverineError::Malformed)?;
    Ok(i64::from_le_bytes(raw))
}

fn take<'a>(bytes: &'a [u8], cursor: &mut usize, len: usize) -> Result<&'a [u8], WolverineError> {
    let end = cursor.checked_add(len).ok_or(WolverineError::Limits)?;
    let slice = bytes.get(*cursor..end).ok_or(WolverineError::Malformed)?;
    *cursor = end;
    Ok(slice)
}
