//! Bounded typed wire framing for `MemoryPack 1.21.3` (`binary/memorypack`,
//! C4 interop profile).
//!
//! Verified byte-for-byte against live `.NET 10` (`net10.0`, SDK `10.0.114`)
//! source-generated `MemoryPack 1.21.3` output using
//! `MemoryPackSerializerOptions.Default` (UTF-8 string encoding):
//!
//! - Non-null object header: 1-byte `member_count` (`0..=249`); `0xff` denotes
//!   a null reference (`MemoryPackCode.NullObject`).
//! - Nullable UTF-8 string (`StringEncoding.Utf8`, default):
//!   - `None` (`null`): `i32` LE `-1` (`ff ff ff ff`).
//!   - `Some("")`: `i32` LE `0` (`00 00 00 00`), with no secondary length.
//!   - `Some(s)` (non-empty): `i32` LE `!(utf8_len as i32)` (bitwise
//!     complement, `<= -2`), followed by `i32` LE `utf16_code_unit_len`
//!     (`s.encode_utf16().count()`), followed by raw UTF-8 bytes.
//! - Nullable UTF-16LE string (`StringEncoding.Utf16`, accepted on decode):
//!   - `header > 0`: `header` UTF-16 code units (`header * 2` little-endian
//!     bytes) immediately following `header`.
//! - Primitives: `bool` (`0x00` or `0x01`), little-endian fixed-width
//!   integers (`u8`, `i32`, `u32`, `i64`, `u64`).

use std::marker::PhantomData;

use crate::{BodyCodec, Error, Limits};

use super::codecs::MEMORYPACK_CONTENT_TYPE;
use super::{WolverineError, WolverineLimits};

/// Wire marker denoting a `null` MemoryPack object (`MemoryPackCode.NullObject`).
pub const MEMORYPACK_NULL_OBJECT: u8 = 255;

/// Wire marker denoting a `null` MemoryPack string or collection (`MemoryPackCode.NullCollection`).
pub const MEMORYPACK_NULL_COLLECTION: i32 = -1;

/// Maximum valid member count for a standard MemoryPack object header
/// (`MemoryPackCode.Reserved1 = 250`..`255` are reserved control codes).
pub const MEMORYPACK_MAX_PROTOCOL_MEMBERS: u8 = 249;

/// Finite admission bounds for bounded `MemoryPack 1.21.3` encoding/decoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemoryPackLimits {
    /// Maximum total encoded payload bytes (default 4 MiB).
    pub max_bytes: usize,
    /// Maximum UTF-8 or UTF-16 byte length of one decoded/encoded string
    /// (default 1 MiB).
    pub max_string_bytes: usize,
    /// Maximum object member count accepted in an object header (default 64,
    /// capped at [`MEMORYPACK_MAX_PROTOCOL_MEMBERS`]).
    pub max_members: u8,
}

impl Default for MemoryPackLimits {
    fn default() -> Self {
        Self {
            max_bytes: 4 * 1024 * 1024,
            max_string_bytes: 1024 * 1024,
            max_members: 64,
        }
    }
}

impl MemoryPackLimits {
    /// Derives MemoryPack payload bounds from [`WolverineLimits`].
    #[must_use]
    pub fn from_wolverine_limits(limits: WolverineLimits) -> Self {
        let max_bytes = limits.binary.max_body_bytes;
        Self {
            max_bytes,
            max_string_bytes: max_bytes.min(1024 * 1024),
            max_members: 64,
        }
    }

    /// Derives MemoryPack payload bounds from native serialization [`Limits`].
    #[must_use]
    pub fn from_serialization_limits(limits: Limits) -> Self {
        Self {
            max_bytes: limits.max_encoded_bytes,
            max_string_bytes: limits.max_declared_length.min(limits.max_encoded_bytes),
            max_members: 64,
        }
    }

    /// Validates that configured bounds are non-zero and within protocol range.
    pub fn validate(self) -> Result<(), WolverineError> {
        if self.max_bytes == 0
            || self.max_string_bytes == 0
            || self.max_string_bytes > self.max_bytes
            || self.max_members == 0
            || self.max_members > MEMORYPACK_MAX_PROTOCOL_MEMBERS
        {
            return Err(WolverineError::Configuration);
        }
        Ok(())
    }
}

impl From<WolverineLimits> for MemoryPackLimits {
    fn from(limits: WolverineLimits) -> Self {
        Self::from_wolverine_limits(limits)
    }
}

impl From<Limits> for MemoryPackLimits {
    fn from(limits: Limits) -> Self {
        Self::from_serialization_limits(limits)
    }
}

/// Bounded `MemoryPack 1.21.3` binary encoder (`StringEncoding.Utf8` default).
#[derive(Clone, Debug)]
pub struct MemoryPackWriter {
    limits: MemoryPackLimits,
    buf: Vec<u8>,
}

impl MemoryPackWriter {
    /// Creates a new bounded writer after validating `limits`.
    pub fn new(limits: MemoryPackLimits) -> Result<Self, WolverineError> {
        limits.validate()?;
        Ok(Self {
            limits,
            buf: Vec::new(),
        })
    }

    /// Creates a new bounded writer using bounds derived from [`WolverineLimits`].
    pub fn with_wolverine_limits(limits: WolverineLimits) -> Result<Self, WolverineError> {
        limits.validate()?;
        Self::new(MemoryPackLimits::from_wolverine_limits(limits))
    }

    /// Writes a non-null MemoryPack object member-count header byte.
    pub fn write_object_header(&mut self, member_count: u8) -> Result<(), WolverineError> {
        if member_count > MEMORYPACK_MAX_PROTOCOL_MEMBERS {
            return Err(WolverineError::Malformed);
        }
        if member_count > self.limits.max_members {
            return Err(WolverineError::Limits);
        }
        self.write_u8(member_count)
    }

    /// Writes the `MemoryPackCode.NullObject` (`0xff`) sentinel byte.
    pub fn write_null_object(&mut self) -> Result<(), WolverineError> {
        self.write_u8(MEMORYPACK_NULL_OBJECT)
    }

    /// Writes a nullable string using `MemoryPack 1.21.3`'s default UTF-8 layout.
    pub fn write_string(&mut self, value: Option<&str>) -> Result<(), WolverineError> {
        let Some(text) = value else {
            return self.write_i32(MEMORYPACK_NULL_COLLECTION);
        };
        if text.is_empty() {
            return self.write_i32(0);
        }
        let utf8_len = text.len();
        if utf8_len > self.limits.max_string_bytes {
            return Err(WolverineError::Limits);
        }
        let utf8_len_i32 = i32::try_from(utf8_len).map_err(|_| WolverineError::Limits)?;
        let utf16_len = text.encode_utf16().count();
        let utf16_len_i32 = i32::try_from(utf16_len).map_err(|_| WolverineError::Limits)?;
        let encoded_len = !utf8_len_i32;

        self.reserve_checked(8usize.saturating_add(utf8_len))?;
        self.buf.extend_from_slice(&encoded_len.to_le_bytes());
        self.buf.extend_from_slice(&utf16_len_i32.to_le_bytes());
        self.buf.extend_from_slice(text.as_bytes());
        Ok(())
    }

    /// Writes a boolean (`0x00` for `false`, `0x01` for `true`).
    pub fn write_bool(&mut self, value: bool) -> Result<(), WolverineError> {
        self.write_u8(u8::from(value))
    }

    /// Writes a single unsigned byte.
    pub fn write_u8(&mut self, value: u8) -> Result<(), WolverineError> {
        self.reserve_checked(1)?;
        self.buf.push(value);
        Ok(())
    }

    /// Writes a little-endian signed 32-bit integer.
    pub fn write_i32(&mut self, value: i32) -> Result<(), WolverineError> {
        self.write_bytes(&value.to_le_bytes())
    }

    /// Writes a little-endian unsigned 32-bit integer.
    pub fn write_u32(&mut self, value: u32) -> Result<(), WolverineError> {
        self.write_bytes(&value.to_le_bytes())
    }

    /// Writes a little-endian signed 64-bit integer.
    pub fn write_i64(&mut self, value: i64) -> Result<(), WolverineError> {
        self.write_bytes(&value.to_le_bytes())
    }

    /// Writes a little-endian unsigned 64-bit integer.
    pub fn write_u64(&mut self, value: u64) -> Result<(), WolverineError> {
        self.write_bytes(&value.to_le_bytes())
    }

    /// Returns the finished encoded MemoryPack payload bytes.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    fn write_bytes(&mut self, slice: &[u8]) -> Result<(), WolverineError> {
        self.reserve_checked(slice.len())?;
        self.buf.extend_from_slice(slice);
        Ok(())
    }

    fn reserve_checked(&self, additional: usize) -> Result<(), WolverineError> {
        let next = self
            .buf
            .len()
            .checked_add(additional)
            .ok_or(WolverineError::Limits)?;
        if next > self.limits.max_bytes {
            return Err(WolverineError::Limits);
        }
        Ok(())
    }
}

/// Bounded `MemoryPack 1.21.3` binary decoder accepting both default UTF-8 and
/// UTF-16LE string encodings while rejecting truncation, trailing bytes,
/// invalid UTF-8/UTF-16, and non-boolean flag bytes.
#[derive(Clone, Debug)]
pub struct MemoryPackReader<'a> {
    limits: MemoryPackLimits,
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> MemoryPackReader<'a> {
    /// Creates a new bounded reader over `bytes`.
    pub fn new(bytes: &'a [u8], limits: MemoryPackLimits) -> Result<Self, WolverineError> {
        limits.validate()?;
        if bytes.is_empty() {
            return Err(WolverineError::Malformed);
        }
        if bytes.len() > limits.max_bytes {
            return Err(WolverineError::Limits);
        }
        Ok(Self {
            limits,
            bytes,
            cursor: 0,
        })
    }

    /// Creates a new bounded reader using bounds derived from [`WolverineLimits`].
    pub fn with_wolverine_limits(
        bytes: &'a [u8],
        limits: WolverineLimits,
    ) -> Result<Self, WolverineError> {
        limits.validate()?;
        Self::new(bytes, MemoryPackLimits::from_wolverine_limits(limits))
    }

    /// Reads an object header byte, returning `Ok(None)` for `NullObject` (`0xff`)
    /// or `Ok(Some(member_count))` for a non-null object.
    pub fn read_object_header(&mut self) -> Result<Option<u8>, WolverineError> {
        let raw = self.read_u8()?;
        if raw == MEMORYPACK_NULL_OBJECT {
            return Ok(None);
        }
        if raw > MEMORYPACK_MAX_PROTOCOL_MEMBERS {
            return Err(WolverineError::Malformed);
        }
        if raw > self.limits.max_members {
            return Err(WolverineError::Limits);
        }
        Ok(Some(raw))
    }

    /// Reads a non-null object header and verifies its exact member count.
    pub fn expect_object_header(&mut self, expected_members: u8) -> Result<(), WolverineError> {
        match self.read_object_header()? {
            Some(count) if count == expected_members => Ok(()),
            _ => Err(WolverineError::Malformed),
        }
    }

    /// Reads a nullable `MemoryPack 1.21.3` string (supporting null `-1`, empty `0`,
    /// UTF-8 negative `~utf8_len` + `utf16_len`, and UTF-16LE positive `utf16_len`).
    pub fn read_string(&mut self) -> Result<Option<String>, WolverineError> {
        let header = self.read_i32()?;
        if header == MEMORYPACK_NULL_COLLECTION {
            return Ok(None);
        }
        if header == 0 {
            return Ok(Some(String::new()));
        }
        if header < MEMORYPACK_NULL_COLLECTION {
            let utf8_len_i32 = !header;
            let utf8_len = usize::try_from(utf8_len_i32).map_err(|_| WolverineError::Malformed)?;
            if utf8_len > self.limits.max_string_bytes {
                return Err(WolverineError::Limits);
            }
            let declared_utf16_i32 = self.read_i32()?;
            let declared_utf16 =
                usize::try_from(declared_utf16_i32).map_err(|_| WolverineError::Malformed)?;
            let slice = self.take(utf8_len)?;
            let decoded = std::str::from_utf8(slice).map_err(|_| WolverineError::Malformed)?;
            if decoded.encode_utf16().count() != declared_utf16 {
                return Err(WolverineError::Malformed);
            }
            return Ok(Some(decoded.to_owned()));
        }

        // Positive header: UTF-16LE code-unit count (StringEncoding.Utf16).
        let code_units = usize::try_from(header).map_err(|_| WolverineError::Malformed)?;
        let byte_len = code_units.checked_mul(2).ok_or(WolverineError::Limits)?;
        if byte_len > self.limits.max_string_bytes {
            return Err(WolverineError::Limits);
        }
        let slice = self.take(byte_len)?;
        let mut units = Vec::with_capacity(code_units);
        for pair in slice.chunks_exact(2) {
            units.push(u16::from_le_bytes([pair[0], pair[1]]));
        }
        let mut out = String::with_capacity(code_units);
        for item in char::decode_utf16(units) {
            let ch = item.map_err(|_| WolverineError::Malformed)?;
            if out.len().saturating_add(ch.len_utf8()) > self.limits.max_string_bytes {
                return Err(WolverineError::Limits);
            }
            out.push(ch);
        }
        Ok(Some(out))
    }

    /// Reads a strict boolean byte (`0x00` or `0x01`).
    pub fn read_bool(&mut self) -> Result<bool, WolverineError> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(WolverineError::Malformed),
        }
    }

    /// Reads one unsigned byte.
    pub fn read_u8(&mut self) -> Result<u8, WolverineError> {
        let slice = self.take(1)?;
        Ok(slice[0])
    }

    /// Reads a little-endian signed 32-bit integer.
    pub fn read_i32(&mut self) -> Result<i32, WolverineError> {
        let slice = self.take(4)?;
        Ok(i32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
    }

    /// Reads a little-endian unsigned 32-bit integer.
    pub fn read_u32(&mut self) -> Result<u32, WolverineError> {
        let slice = self.take(4)?;
        Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
    }

    /// Reads a little-endian signed 64-bit integer.
    pub fn read_i64(&mut self) -> Result<i64, WolverineError> {
        let slice = self.take(8)?;
        Ok(i64::from_le_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    /// Reads a little-endian unsigned 64-bit integer.
    pub fn read_u64(&mut self) -> Result<u64, WolverineError> {
        let slice = self.take(8)?;
        Ok(u64::from_le_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    /// Ensures all payload bytes were consumed, rejecting trailing bytes.
    pub fn finish(self) -> Result<(), WolverineError> {
        if self.cursor != self.bytes.len() {
            return Err(WolverineError::Malformed);
        }
        Ok(())
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], WolverineError> {
        let end = self
            .cursor
            .checked_add(len)
            .ok_or(WolverineError::Malformed)?;
        let slice = self
            .bytes
            .get(self.cursor..end)
            .ok_or(WolverineError::Malformed)?;
        self.cursor = end;
        Ok(slice)
    }
}

/// Trait for Rust wire types that encode into bounded `MemoryPack 1.21.3` bytes.
pub trait MemoryPackEncode {
    /// Writes this value into `writer`.
    fn encode_memorypack(&self, writer: &mut MemoryPackWriter) -> Result<(), WolverineError>;
}

/// Trait for Rust wire types that decode from bounded `MemoryPack 1.21.3` bytes.
pub trait MemoryPackDecode: Sized {
    /// Reads this value from `reader`.
    fn decode_memorypack(reader: &mut MemoryPackReader<'_>) -> Result<Self, WolverineError>;
}

/// Opt-in bounded [`BodyCodec`] for `binary/memorypack` (`C4`) backed by typed
/// [`MemoryPackEncode`] / [`MemoryPackDecode`] wire framing.
#[derive(Clone, Copy, Debug)]
pub struct MemoryPackCodec<T> {
    _marker: PhantomData<fn() -> T>,
}

impl<T> Default for MemoryPackCodec<T> {
    fn default() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<T> MemoryPackCodec<T> {
    /// Creates a new typed `binary/memorypack` codec.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<T> BodyCodec<T> for MemoryPackCodec<T>
where
    T: MemoryPackEncode + MemoryPackDecode + 'static,
{
    fn content_type(&self) -> &'static str {
        MEMORYPACK_CONTENT_TYPE
    }

    fn encode(&self, message: &T, limits: Limits) -> Result<Vec<u8>, Error> {
        check_serialization_limits(limits)?;
        let mp_limits = MemoryPackLimits::from_serialization_limits(limits);
        let mut writer = MemoryPackWriter::new(mp_limits).map_err(to_serialization_error)?;
        message
            .encode_memorypack(&mut writer)
            .map_err(to_serialization_error)?;
        Ok(writer.into_bytes())
    }

    fn decode(&self, bytes: &[u8], limits: Limits) -> Result<T, Error> {
        check_serialization_limits(limits)?;
        let mp_limits = MemoryPackLimits::from_serialization_limits(limits);
        let mut reader = MemoryPackReader::new(bytes, mp_limits).map_err(to_serialization_error)?;
        let value = T::decode_memorypack(&mut reader).map_err(to_serialization_error)?;
        reader.finish().map_err(to_serialization_error)?;
        Ok(value)
    }
}

/// Encodes a 1-member `MemoryPack` object containing one nullable string
/// (matching `Phase2.Contracts.MemoryPackNameMessage`).
pub fn encode_single_nullable_string(
    value: Option<&str>,
    limits: MemoryPackLimits,
) -> Result<Vec<u8>, WolverineError> {
    let mut writer = MemoryPackWriter::new(limits)?;
    writer.write_object_header(1)?;
    writer.write_string(value)?;
    Ok(writer.into_bytes())
}

/// Decodes a 1-member `MemoryPack` object containing one nullable string
/// (matching `Phase2.Contracts.MemoryPackNameMessage`).
pub fn decode_single_nullable_string(
    bytes: &[u8],
    limits: MemoryPackLimits,
) -> Result<Option<String>, WolverineError> {
    let mut reader = MemoryPackReader::new(bytes, limits)?;
    reader.expect_object_header(1)?;
    let value = reader.read_string()?;
    reader.finish()?;
    Ok(value)
}

/// Encodes a 2-member `MemoryPack` object containing `(Option<&str>, bool)`
/// (matching `Phase2.Contracts.MemoryPackNameReply`).
pub fn encode_nullable_string_and_bool(
    name: Option<&str>,
    accepted: bool,
    limits: MemoryPackLimits,
) -> Result<Vec<u8>, WolverineError> {
    let mut writer = MemoryPackWriter::new(limits)?;
    writer.write_object_header(2)?;
    writer.write_string(name)?;
    writer.write_bool(accepted)?;
    Ok(writer.into_bytes())
}

/// Decodes a 2-member `MemoryPack` object containing `(Option<String>, bool)`
/// (matching `Phase2.Contracts.MemoryPackNameReply`).
pub fn decode_nullable_string_and_bool(
    bytes: &[u8],
    limits: MemoryPackLimits,
) -> Result<(Option<String>, bool), WolverineError> {
    let mut reader = MemoryPackReader::new(bytes, limits)?;
    reader.expect_object_header(2)?;
    let name = reader.read_string()?;
    let accepted = reader.read_bool()?;
    reader.finish()?;
    Ok((name, accepted))
}

fn check_serialization_limits(limits: Limits) -> Result<(), Error> {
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
