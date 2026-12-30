//! Blocking PostgreSQL admission and independent local claim/settlement operations.
mod inbox;
mod ingress;
mod publish;
use std::{panic::catch_unwind, slice, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata};
use raddle_postgres::{Delivery, DeliveryKind, Error, Scope};
use serde::Deserialize;
use sqlx::{Connection, PgConnection};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
enum Failure {
    Invalid = -1,
    Conflict = -2,
    Capacity = -3,
    Unavailable = -4,
    Uncertain = -5,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Frame {
    source: String,
    tenant: String,
    destination: String,
    remote: bool,
    id: Uuid,
    contract: String,
    version: u32,
    created_ms: i64,
    available_ms: i64,
    expires_ms: Option<i64>,
    payload: serde_json::Value,
}

struct Admission {
    source: String,
    tenant: String,
    envelope: Envelope,
    delivery: Delivery,
}

fn instant(ms: i64) -> Result<DateTime<Utc>, Failure> {
    DateTime::from_timestamp_millis(ms).ok_or(Failure::Invalid)
}

// Compare decimal values without converting the original digits to a float.
// Input is a valid JSON number in the bounded frame or its stock wire encoding.
fn decimal(token: &str) -> Result<(bool, String, i64), Failure> {
    let unsigned = token.strip_prefix('-').unwrap_or(token);
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let digits = mantissa.replace('.', "");
    let significant = digits.trim_matches('0');
    if significant.is_empty() {
        return Ok((false, String::new(), 0));
    }
    let fraction = mantissa.split_once('.').map_or(0, |(_, f)| f.len());
    let trailing = digits.len() - digits.trim_end_matches('0').len();
    let power = exponent
        .parse::<i64>()
        .map_err(|_| Failure::Invalid)?
        .checked_add(trailing as i64 - fraction as i64)
        .ok_or(Failure::Invalid)?;
    Ok((token.starts_with('-'), significant.to_owned(), power))
}

// Serde has already validated the JSON grammar. Walk the original bytes, not
// the rounded Value. This also checks numbers in overwritten object members.
fn check_numbers(bytes: &[u8]) -> Result<(), Failure> {
    let mut quoted = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' if quoted => i += 2,
            b'"' => {
                quoted = !quoted;
                i += 1;
            }
            b'-' | b'0'..=b'9' if !quoted => {
                let start = i;
                while i < bytes.len()
                    && matches!(bytes[i], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
                {
                    i += 1;
                }
                let raw = &bytes[start..i];
                let number: serde_json::Number =
                    serde_json::from_slice(raw).map_err(|_| Failure::Invalid)?;
                if number.is_i64() || number.is_u64() {
                    continue; // The stock parser retained an exact integer.
                }
                let wire = serde_json::to_string(&number).map_err(|_| Failure::Invalid)?;
                if raw != wire.as_bytes() {
                    let original = std::str::from_utf8(raw).map_err(|_| Failure::Invalid)?;
                    if decimal(original)? != decimal(&wire)? {
                        return Err(Failure::Invalid);
                    }
                }
            }
            _ => i += 1,
        }
    }
    Ok(())
}

fn prepare(bytes: &[u8]) -> Result<Admission, Failure> {
    let f: Frame = serde_json::from_slice(bytes).map_err(|_| Failure::Invalid)?;
    check_numbers(bytes)?;
    if [&f.source, &f.tenant]
        .iter()
        .any(|s| s.is_empty() || s.len() > 128 || s.contains('\0'))
        || f.expires_ms.is_some_and(|expiry| expiry <= f.available_ms)
        || f.available_ms < f.created_ms
    {
        return Err(Failure::Invalid);
    }
    raddle::SubscriptionName::try_new(f.destination.as_str()).map_err(|_| Failure::Invalid)?;
    let kind = if f.remote {
        DeliveryKind::Remote
    } else {
        DeliveryKind::Local
    };
    let mut delivery = Delivery::new(kind, f.destination, instant(f.available_ms)?);
    delivery.expires_at = f.expires_ms.map(instant).transpose()?;

    // stage_idempotent hashes contract, version, application headers and payload,
    // but excludes creation time and Delivery. Bind those fields explicitly so
    // reusing one producer ID cannot silently choose another route or schedule.
    let binding = serde_json::to_string(&(
        f.remote,
        &delivery.destination,
        f.created_ms,
        f.available_ms,
        f.expires_ms,
    ))
    .map_err(|_| Failure::Invalid)?;
    let metadata = EnvelopeMetadata {
        id: f.id,
        contract: f.contract,
        version: f.version,
        created_at: instant(f.created_ms)?,
        correlation_id: None,
        causation_id: None,
        headers: [("dotnet-admission-v1".to_owned(), binding)].into(),
    };
    let envelope = Envelope::from_parts(metadata, f.payload, EnvelopeLimits::default())
        .map_err(|_| Failure::Invalid)?;
    envelope.require_plaintext().map_err(|_| Failure::Invalid)?;
    Ok(Admission {
        source: f.source,
        tenant: f.tenant,
        envelope,
        delivery,
    })
}

async fn admit(url: &str, input: Admission) -> Result<(), Failure> {
    let mut connection = PgConnection::connect(url)
        .await
        .map_err(|_| Failure::Unavailable)?;
    let tx = connection.begin().await.map_err(|_| Failure::Unavailable)?;
    let mut scope = Scope::enroll(tx);
    let id = input.envelope.id();
    let key = format!("dotnet-admit-v1:{id}");
    let staged = scope
        .stage_idempotent(
            &input.source,
            &input.tenant,
            &key,
            &input.envelope,
            &[input.delivery],
        )
        .await;
    let failure = match staged {
        Ok(actual) if actual == id => {
            return scope
                .commit(Utc::now())
                .await
                .map_err(|_| Failure::Uncertain);
        }
        Ok(_) | Err(Error::IdentityConflict) => Failure::Conflict,
        Err(Error::Capacity) => Failure::Capacity,
        Err(Error::Invalid(_) | Error::Wire(_)) => Failure::Invalid,
        Err(_) => Failure::Unavailable,
    };
    scope.rollback().await.map_err(|_| Failure::Unavailable)?;
    Err(failure)
}

fn submit(url: &[u8], frame: &[u8]) -> Result<(), Failure> {
    let url = std::str::from_utf8(url).map_err(|_| Failure::Invalid)?;
    if url.contains('\0') || !(url.starts_with("postgres://") || url.starts_with("postgresql://")) {
        return Err(Failure::Invalid);
    }
    let input = prepare(frame)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Failure::Unavailable)?;
    // The caller owns this thread until the connection and runtime have dropped.
    // A deadline can race COMMIT, so it never authorizes a new message ID.
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(30), admit(url, input))
            .await
            .map_err(|_| Failure::Uncertain)?
    })
}

/// # Safety
/// Both ranges must remain readable and immutable for the entire blocking call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_durable_v1_admit(
    url: *const u8,
    url_len: u32,
    frame: *const u8,
    frame_len: u32,
) -> i32 {
    if url.is_null()
        || frame.is_null()
        || !(1..=8192).contains(&url_len)
        || !(1..=1_048_576).contains(&frame_len)
    {
        return Failure::Invalid as i32;
    }
    catch_unwind(|| {
        // SAFETY: the caller guarantees both bounded input ranges until return.
        let (url, frame) = unsafe {
            (
                slice::from_raw_parts(url, url_len as usize).to_vec(),
                slice::from_raw_parts(frame, frame_len as usize).to_vec(),
            )
        };
        submit(&url, &frame).map_or_else(|error| error as i32, |()| 0)
    })
    .unwrap_or(Failure::Uncertain as i32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(payload: &str) -> Vec<u8> {
        format!(
            r#"{{
            "source":"orders-api","tenant":"shop","destination":"orders","remote":false,
            "id":"23442fca-2ef6-4062-8d9a-f1ba00818904","contract":"order.placed","version":3,
            "created_ms":1700000000000,"available_ms":1700000000000,"payload":{payload}
        }}"#
        )
        .into_bytes()
    }

    #[test]
    fn direct_abi_rejects_each_lossy_token_before_connecting() {
        // Invalid port: a connection attempt would yield Unavailable, never Invalid.
        let url = b"postgres://localhost:invalid/db";
        for token in [
            "1.00000000000000001",
            "1.00000000000000002",
            "100000000000000001e-17",
            "18446744073709551617",
            "-1e-9999",
        ] {
            for payload in [token.to_owned(), format!(r#"{{"a":[{{"b":{token}}}]}}"#)] {
                let bytes = frame(&payload);
                assert!(matches!(prepare(&bytes), Err(Failure::Invalid)), "{token}");
                // SAFETY: both slices remain live and immutable through the call.
                let rc = unsafe {
                    raddle_durable_v1_admit(
                        url.as_ptr(),
                        url.len() as u32,
                        bytes.as_ptr(),
                        bytes.len() as u32,
                    )
                };
                assert_eq!(rc, Failure::Invalid as i32, "{token}");
            }
        }
    }

    #[test]
    fn ordinary_numbers_keep_stock_identity_and_strings_keep_all_digits() {
        let input = r#"{"1.00000000000000001":["\"1.00000000000000002\\",{"n":12.500,"v":[0.1,-2.5E+1,18446744073709551615,-9223372036854775808]}]}"#;
        let wire = |payload: &str| {
            prepare(&frame(payload))
                .unwrap()
                .envelope
                .content_bytes()
                .unwrap()
        };
        assert_eq!(wire(input), wire(&input.replace("12.500", "1.25e1")));
        assert_ne!(wire(input), wire(&input.replace("12.500", "12.75")));
        assert_ne!(
            wire(r#""1.00000000000000001""#),
            wire(r#""1.00000000000000002""#)
        );
        let hidden = input.replace("12.500", "1.00000000000000002");
        assert!(matches!(prepare(&frame(&hidden)), Err(Failure::Invalid)));
    }
}
