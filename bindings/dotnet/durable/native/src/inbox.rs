use std::{
    collections::HashMap,
    future::Future,
    panic::catch_unwind,
    slice,
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};

use raddle_postgres::{Claim, Error, FailureDisposition, JobStatus, RetryPolicy, Store};
use serde::Deserialize;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

const OUTPUT: u32 = 1_048_576 + 4096;
const INVALID: i32 = -1;
const FULL: i32 = -3;
const UNAVAILABLE: i32 = -4;
const UNCERTAIN: i32 = -5;
const STALE: i32 = -6;
const BAD_ENVELOPE: i32 = -7;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Route {
    source: String,
    tenant: String,
    destination: String,
    lease_ms: u64,
}

// Keep the original private owner/generation and database binding, never a
// connection, transaction, managed pointer or caller-supplied settlement ID.
struct Held {
    claim: Claim,
    options: PgConnectOptions,
    discard_at: Instant,
}

static CLAIMS: LazyLock<Mutex<HashMap<Uuid, Held>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn run(operation: impl Future<Output = Result<i32, i32>>) -> Result<i32, i32> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| UNAVAILABLE)?;
    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(15), operation)
            .await
            .map_err(|_| UNCERTAIN)?
    })
}

async fn connect(options: PgConnectOptions) -> Result<Store, i32> {
    PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .map(Store::new)
        .map_err(|_| UNAVAILABLE)
}

fn outcome(error: Error) -> i32 {
    match error {
        Error::StaleClaim => STALE,
        Error::Invalid(_) => INVALID,
        _ => UNCERTAIN,
    }
}

fn claim(url: &[u8], route: &[u8], out: &mut [u8]) -> Result<i32, i32> {
    let url = std::str::from_utf8(url).map_err(|_| INVALID)?;
    if url.contains('\0') || !(url.starts_with("postgres://") || url.starts_with("postgresql://")) {
        return Err(INVALID);
    }
    let options: PgConnectOptions = url.parse().map_err(|_| INVALID)?;
    let r: Route = serde_json::from_slice(route).map_err(|_| INVALID)?;
    if !(1000..=3_600_000).contains(&r.lease_ms) {
        return Err(INVALID);
    }
    if [&r.source, &r.tenant]
        .iter()
        .any(|s| s.is_empty() || s.len() > 128 || s.contains('\0'))
        || raddle::SubscriptionName::try_new(r.destination.as_str()).is_err()
    {
        return Err(INVALID);
    }
    let lease = Duration::from_millis(r.lease_ms);
    {
        let mut claims = CLAIMS.lock().map_err(|_| UNCERTAIN)?;
        claims.retain(|_, held| held.discard_at > Instant::now());
        if claims.len() >= 64 {
            return Err(FULL);
        }
    }
    run(async {
        let store = connect(options.clone()).await?;
        let started = Instant::now();
        let Some(claim) = store
            .claim_scoped_inbox(&r.tenant, &r.source, &r.destination, lease)
            .await
            .map_err(outcome)?
        else {
            return Ok(0);
        };
        // Avoid handing a slow round trip to a handler with no lease budget.
        // PostgreSQL remains authoritative for the actual settlement deadline.
        if started.elapsed() >= lease {
            return Err(STALE);
        }
        let envelope = claim.envelope().and_then(|wire| {
            wire.require_legacy_dispatch()?;
            wire.require_plaintext()?;
            Ok(wire)
        });
        let Ok(envelope) = envelope else {
            store
                .settle_failed_inbox(
                    &claim,
                    FailureDisposition::Reject,
                    RetryPolicy::default(),
                    "invalid-envelope",
                )
                .await
                .map_err(outcome)?;
            return Err(BAD_ENVELOPE);
        };
        #[derive(serde::Serialize)]
        struct Delivery<'a> {
            job_id: Uuid,
            source: &'a str,
            tenant: &'a str,
            destination: &'a str,
            envelope: raddle::wire::Envelope,
        }
        let bytes = serde_json::to_vec(&Delivery {
            job_id: claim.id(),
            source: claim.source(),
            tenant: claim.tenant(),
            destination: claim.destination(),
            envelope,
        })
        .map_err(|_| UNCERTAIN)?;
        if bytes.len() + 16 > OUTPUT as usize {
            return Err(UNCERTAIN);
        }
        let token = Uuid::new_v4();
        let mut claims = CLAIMS.lock().map_err(|_| UNCERTAIN)?;
        if claims.len() >= 64 || claims.contains_key(&token) {
            // Another caller filled the registry during I/O. Leave custody leased.
            return Err(UNCERTAIN);
        }
        claims.insert(
            token,
            Held {
                claim,
                options,
                discard_at: Instant::now() + lease,
            },
        );
        let dest = &mut out[..bytes.len() + 16];
        dest[..16].copy_from_slice(token.as_bytes());
        dest[16..].copy_from_slice(&bytes);
        Ok(dest.len() as i32)
    })
}

fn settle(token: Uuid, action: i32) -> Result<i32, i32> {
    if !(0..=3).contains(&action) {
        return Err(INVALID);
    }
    let held = CLAIMS
        .lock()
        .map_err(|_| UNCERTAIN)?
        .remove(&token)
        .ok_or(STALE)?;
    if action == 0 {
        return Ok(0);
    }
    run(async {
        let store = connect(held.options).await?;
        if action == 1 {
            store
                .settle_handled_inbox(&[&held.claim])
                .await
                .map_err(outcome)?;
            return Ok(1);
        }
        let (disposition, code) = if action == 2 {
            (FailureDisposition::Retry, "handler-retry")
        } else {
            (FailureDisposition::Reject, "handler-rejected")
        };
        match store
            .settle_failed_inbox(&held.claim, disposition, RetryPolicy::default(), code)
            .await
            .map_err(outcome)?
        {
            JobStatus::Ready => Ok(2),
            JobStatus::Dead if action == 3 => Ok(3),
            JobStatus::Dead => Ok(4),
            _ => Err(UNCERTAIN),
        }
    })
}

/// # Safety
/// Inputs must remain readable and immutable and output uniquely writable
/// for their declared lengths through the call. No ranges may overlap.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_durable_v1_claim(
    url: *const u8,
    url_len: u32,
    route: *const u8,
    route_len: u32,
    out: *mut u8,
    capacity: u32,
) -> i32 {
    if url.is_null()
        || route.is_null()
        || out.is_null()
        || capacity < OUTPUT
        || !(1..=8192).contains(&url_len)
        || !(1..=4096).contains(&route_len)
    {
        return INVALID;
    }
    catch_unwind(|| {
        // SAFETY: caller guarantees both input spans and exclusive output until return.
        let (url, route, out) = unsafe {
            (
                slice::from_raw_parts(url, url_len as usize),
                slice::from_raw_parts(route, route_len as usize),
                slice::from_raw_parts_mut(out, OUTPUT as usize),
            )
        };
        claim(url, route, out).unwrap_or_else(|status| status)
    })
    .unwrap_or(UNCERTAIN)
}

/// # Safety
/// `token` must address 16 readable bytes for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_durable_v1_settle(token: *const u8, action: i32) -> i32 {
    if token.is_null() {
        return INVALID;
    }
    catch_unwind(|| {
        // SAFETY: the token is a readable byte array; no alignment beyond one.
        let token = unsafe { *token.cast::<[u8; 16]>() };
        settle(Uuid::from_bytes(token), action).unwrap_or_else(|status| status)
    })
    .unwrap_or(UNCERTAIN)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_claim_and_foreign_settlement_have_distinct_statuses() {
        let url = b"postgres://localhost:invalid/db";
        let route = br#"{"tenant":"t","source":"s","destination":"orders","lease_ms":2000}"#;
        let mut out = vec![0xa5; OUTPUT as usize];
        // SAFETY: inputs and output are disjoint slices of the declared sizes.
        let rc = unsafe {
            raddle_durable_v1_claim(
                url.as_ptr(),
                url.len() as u32,
                route.as_ptr(),
                route.len() as u32,
                out.as_mut_ptr(),
                OUTPUT - 1,
            )
        };
        assert_eq!(rc, INVALID);
        assert!(out.iter().all(|byte| *byte == 0xa5));
        for (action, expected) in [(0, STALE), (1, STALE), (2, STALE), (3, STALE), (4, INVALID)] {
            // SAFETY: the first sixteen bytes of out remain readable.
            assert_eq!(
                unsafe { raddle_durable_v1_settle(out.as_ptr(), action) },
                expected
            );
        }
    }
}
