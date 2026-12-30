//! Unified timestamp, `.NET DateTime.ToBinary`, and boolean wire codecs for
//! Wolverine interop.
//!
//! Wolverine emits distinct UTC timestamp wire representations across its
//! binary serializer, broker mappers, SQLite queues, CloudEvents, and MQTT 5
//! user properties. Centralizing them here avoids per-adapter drift and keeps
//! formatting compatible with `chrono 0.4` (which does not support `%.7f`).

use chrono::{DateTime, NaiveDateTime, Utc};

use super::WolverineError;

const UNIX_EPOCH_DOTNET_TICKS: i128 = 621_355_968_000_000_000;
const MAX_DOTNET_TICKS: i128 = 3_155_378_975_999_999_999;
const TICKS_PER_SECOND: i128 = 10_000_000;
const DOTNET_UTC_KIND_BIT: u64 = 0x4000_0000_0000_0000;
const DOTNET_TICKS_MASK: u64 = 0x3FFF_FFFF_FFFF_FFFF;

/// Outgoing Wolverine timestamp wire format selector.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TimestampWireFormat {
    /// Broker `EnvelopeMapper` header format: `yyyy-MM-dd HH:mm:ss:ffffff Z`.
    BrokerTransportHeader,
    /// V7 broker `DateTimeOffset.ToUniversalTime().ToString("o")` with `+00:00`.
    BrokerDateTimeOffset,
    /// RFC 3339 / `.NET` `"o"` round-trip UTC format: `yyyy-MM-ddTHH:mm:ss.fffffffZ`.
    Rfc3339RoundTrip,
    /// Binary `EnvelopeSerializer` `time-to-send` / `keep-until` format without
    /// offset: `yyyy-MM-ddTHH:mm:ss.fffffff`.
    BinaryUtcNoOffset,
    /// SQLite `julianday()`-compatible UTC text: `yyyy-MM-dd HH:mm:ss.fffffff`.
    SqliteUtcJulianday,
}

/// Outgoing boolean wire casing selector.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum BooleanWireStyle {
    /// Capitalized `.NET bool.ToString()` spelling (`"True"` / `"False"`), used
    /// inside binary `EnvelopeSerializer` frames and MQTT user properties.
    BinaryCapitalized,
    /// Lowercase spelling (`"true"` / `"false"`), used by broker `EnvelopeMapper`
    /// text headers.
    BrokerLowercase,
}

/// Formats a UTC timestamp in the selected Wolverine wire shape.
pub fn format_timestamp(dt: DateTime<Utc>, format: TimestampWireFormat) -> String {
    let clamped_nanos = dt.timestamp_subsec_nanos().min(999_999_999);
    let ticks_7 = clamped_nanos / 100;
    let micros_6 = clamped_nanos / 1_000;
    match format {
        TimestampWireFormat::BrokerTransportHeader => {
            format!("{}:{micros_6:06} Z", dt.format("%Y-%m-%d %H:%M:%S"))
        }
        TimestampWireFormat::BrokerDateTimeOffset => {
            format!("{}.{ticks_7:07}+00:00", dt.format("%Y-%m-%dT%H:%M:%S"))
        }
        TimestampWireFormat::Rfc3339RoundTrip => {
            format!("{}.{ticks_7:07}Z", dt.format("%Y-%m-%dT%H:%M:%S"))
        }
        TimestampWireFormat::BinaryUtcNoOffset => {
            format!("{}.{ticks_7:07}", dt.format("%Y-%m-%dT%H:%M:%S"))
        }
        TimestampWireFormat::SqliteUtcJulianday => {
            format!("{}.{ticks_7:07}", dt.format("%Y-%m-%d %H:%M:%S"))
        }
    }
}

/// Parses a broker `EnvelopeMapper` header timestamp, trying Wolverine's legacy
/// `yyyy-MM-dd HH:mm:ss:ffffff Z` format first and then RFC 3339.
pub fn parse_broker_timestamp(raw: &str) -> Result<DateTime<Utc>, WolverineError> {
    if let Ok(naive) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S:%6f Z") {
        return Ok(naive.and_utc());
    }
    parse_rfc3339_utc(raw)
}

/// Parses an RFC 3339 / `.NET` `"o"` timestamp into UTC.
pub fn parse_rfc3339_utc(raw: &str) -> Result<DateTime<Utc>, WolverineError> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|_| WolverineError::Malformed)
}

/// Parses a binary `EnvelopeSerializer` `time-to-send` / `keep-until` UTC
/// timestamp (`yyyy-MM-ddTHH:mm:ss[.fffffff]` assumed UTC), falling back to
/// RFC 3339.
pub fn parse_binary_utc_timestamp(raw: &str) -> Result<DateTime<Utc>, WolverineError> {
    if let Ok(naive) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S%.f") {
        return Ok(naive.and_utc());
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S") {
        return Ok(naive.and_utc());
    }
    parse_rfc3339_utc(raw)
}

/// Parses a SQLite UTC queue timestamp (`yyyy-MM-dd HH:mm:ss[.fffffff]` assumed
/// UTC), falling back to RFC 3339.
pub fn parse_sqlite_utc_timestamp(raw: &str) -> Result<DateTime<Utc>, WolverineError> {
    if let Ok(naive) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f") {
        return Ok(naive.and_utc());
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S") {
        return Ok(naive.and_utc());
    }
    parse_rfc3339_utc(raw)
}

/// Parses an MQTT 5 user-property timestamp across RFC 3339, Wolverine broker
/// transport header format, and `.NET` `CultureInfo.InvariantCulture`
/// `DateTimeOffset.ToString()` (`MM/dd/yyyy HH:mm:ss +00:00`).
pub fn parse_mqtt_timestamp(raw: &str) -> Result<DateTime<Utc>, WolverineError> {
    if let Ok(dt) = parse_rfc3339_utc(raw) {
        return Ok(dt);
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S:%6f Z") {
        return Ok(naive.and_utc());
    }
    DateTime::parse_from_str(raw, "%m/%d/%Y %H:%M:%S %:z")
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|_| WolverineError::Malformed)
}

/// Encodes a UTC timestamp into `.NET DateTime.UtcDateTime.ToBinary()` ticks
/// with the UTC kind bit (`0x4000_0000_0000_0000`) set.
pub fn utc_to_dotnet_binary(dt: DateTime<Utc>) -> Result<i64, WolverineError> {
    let secs = i128::from(dt.timestamp());
    let subsec_ticks = i128::from(dt.timestamp_subsec_nanos().min(999_999_999) / 100);
    let ticks = secs
        .checked_mul(TICKS_PER_SECOND)
        .and_then(|t| t.checked_add(subsec_ticks))
        .and_then(|t| t.checked_add(UNIX_EPOCH_DOTNET_TICKS))
        .ok_or(WolverineError::Malformed)?;
    if !(0..=MAX_DOTNET_TICKS).contains(&ticks) {
        return Err(WolverineError::Malformed);
    }
    let ticks_u64 = u64::try_from(ticks).map_err(|_| WolverineError::Malformed)?;
    Ok((ticks_u64 | DOTNET_UTC_KIND_BIT) as i64)
}

/// Decodes a `.NET DateTime.ToBinary()` 64-bit value into UTC.
///
/// Accepts UTC (`0b01`) and Unspecified (`0b00`, treated as UTC per Wolverine's
/// `EnvelopeSerializer.cs`) and strictly rejects Local (`0b10`/`0b11`) or
/// out-of-range ticks.
pub fn dotnet_binary_to_utc(raw: i64) -> Result<DateTime<Utc>, WolverineError> {
    let bits = raw as u64;
    let kind = bits >> 62;
    if kind != 0 && kind != 1 {
        return Err(WolverineError::Malformed);
    }
    let ticks = i128::from(bits & DOTNET_TICKS_MASK);
    if ticks > MAX_DOTNET_TICKS {
        return Err(WolverineError::Malformed);
    }
    let unix_ticks = ticks - UNIX_EPOCH_DOTNET_TICKS;
    let secs = unix_ticks.div_euclid(TICKS_PER_SECOND);
    let rem_ticks = unix_ticks.rem_euclid(TICKS_PER_SECOND);
    let secs_i64 = i64::try_from(secs).map_err(|_| WolverineError::Malformed)?;
    let nanos = u32::try_from(rem_ticks * 100).map_err(|_| WolverineError::Malformed)?;
    DateTime::from_timestamp(secs_i64, nanos).ok_or(WolverineError::Malformed)
}

/// Formats a boolean in the requested Wolverine wire casing.
pub fn format_bool(value: bool, style: BooleanWireStyle) -> &'static str {
    match (value, style) {
        (true, BooleanWireStyle::BinaryCapitalized) => "True",
        (false, BooleanWireStyle::BinaryCapitalized) => "False",
        (true, BooleanWireStyle::BrokerLowercase) => "true",
        (false, BooleanWireStyle::BrokerLowercase) => "false",
    }
}

/// Parses a Wolverine boolean header value (`"True"` / `"true"` / `"False"` /
/// `"false"`, ASCII case-insensitive, rejecting numeric or arbitrary strings).
pub fn parse_bool(raw: &str) -> Result<bool, WolverineError> {
    if raw.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if raw.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(WolverineError::Malformed)
    }
}
