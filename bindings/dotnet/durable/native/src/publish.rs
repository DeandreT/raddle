use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    slice,
    sync::atomic::{AtomicU8, Ordering},
    time::{Duration, SystemTime},
};

use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_postgres::{DeliveryKind, Error, JobStatus, OutboxWorker, RetryPolicy, Store};
use raddle_rabbitmq::{Connection, PublishOutcome, Route};
use serde::Deserialize;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    source: String,
    tenant: String,
    destination: String,
}

const INVALID: i32 = -1;
const UNAVAILABLE: i32 = -4;
const UNKNOWN: i32 = -5;
const CONFIRMED: u8 = 1;
const RETURNED: u8 = 2;
const FAILED: u8 = 3;
const UNCERTAIN: u8 = 4;

struct Attempt<'a> {
    uri: &'a str,
    binding: &'a Binding,
    expires: Option<SystemTime>,
    observed: &'a AtomicU8,
}

impl Transport for Attempt<'_> {
    fn supports_confirmed_expiration(&self) -> bool {
        true
    }

    async fn publish_scoped_expiring_confirmed(
        &self,
        destination: &str,
        tenant: &str,
        envelope: &Envelope,
        expires_at: SystemTime,
    ) -> Result<(), TransportError> {
        self.preflight_publish(destination, Some(tenant))?;
        if self.expires != Some(expires_at) {
            return Err(TransportError::Rejected);
        }
        self.publish(destination, envelope).await
    }

    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        if destination != self.binding.destination || tenant != Some(self.binding.tenant.as_str()) {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        // No broker connection for empty claims. Setup failure cannot have sent a message.
        self.observed.store(FAILED, Ordering::Relaxed);
        let connection = Connection::connect(self.uri)
            .await
            .map_err(|_| TransportError::Transient)?;
        let route = Route {
            alias: self.binding.destination.clone(),
            exchange: String::new(),
            routing_key: self.binding.destination.clone(),
        };
        let publisher = connection
            .publisher([route])
            .await
            .map_err(|_| TransportError::Transient)?;
        self.observed.store(UNCERTAIN, Ordering::Relaxed);
        let outcome = publisher
            .publish_observed(destination, envelope, self.expires)
            .await;
        let (code, result) = match outcome {
            PublishOutcome::Confirmed => (CONFIRMED, Ok(())),
            PublishOutcome::Unroutable => (RETURNED, Err(TransportError::Unroutable)),
            PublishOutcome::Nacked => (FAILED, Err(TransportError::Transient)),
            PublishOutcome::Rejected => (FAILED, Err(TransportError::Rejected)),
            PublishOutcome::Uncertain => (UNCERTAIN, Err(TransportError::Transient)),
        };
        self.observed.store(code, Ordering::Relaxed);
        // Only the isolated fixture build can terminate the process. There is
        // no environment or request switch in the production library.
        #[cfg(feature = "confirm-crash-witness")]
        if code == CONFIRMED {
            std::process::exit(86);
        }
        result
    }
}

fn parse(binding: &[u8], frame: &[u8]) -> Result<(Binding, super::Admission), i32> {
    let binding: Binding = serde_json::from_slice(binding).map_err(|_| INVALID)?;
    let input = super::prepare(frame).map_err(|_| INVALID)?;
    if input.delivery.kind != DeliveryKind::Remote
        || input.envelope.id().is_nil()
        || binding.source != input.source
        || binding.tenant != input.tenant
        || binding.destination != input.delivery.destination
        || binding.destination.len() > 255
    {
        return Err(INVALID);
    }
    Ok((binding, input))
}

#[derive(Default)]
struct Report {
    job: Option<Uuid>,
    observed: AtomicU8,
    settlement: u8,
}

fn dispatch(
    pg: &[u8],
    amqp: &[u8],
    binding: &[u8],
    frame: &[u8],
    report: &mut Report,
) -> Result<i32, i32> {
    let (binding, input) = parse(binding, frame)?;
    let pg = std::str::from_utf8(pg).map_err(|_| INVALID)?;
    let uri = std::str::from_utf8(amqp).map_err(|_| INVALID)?;
    if pg.contains('\0')
        || uri.contains('\0')
        || !(pg.starts_with("postgres://") || pg.starts_with("postgresql://"))
        || !(uri.starts_with("amqp://") || uri.starts_with("amqps://"))
    {
        return Err(INVALID);
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| UNAVAILABLE)?;
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(50), async {
            let pool = PgPoolOptions::new()
                .max_connections(1)
                .connect(pg)
                .await
                .map_err(|_| UNAVAILABLE)?;
            let transport = Attempt {
                uri,
                binding: &binding,
                expires: input.delivery.expires_at.map(SystemTime::from),
                observed: &report.observed,
            };
            let worker = OutboxWorker::new(Store::new(pool), transport, RetryPolicy::default());
            let result = worker
                .publish_exact_remote(
                    &input.source,
                    &input.tenant,
                    &input.envelope,
                    &input.delivery,
                    |job| report.job = Some(job),
                )
                .await;
            report.settlement = match result {
                Ok(None) => return Ok(0),
                Ok(Some(JobStatus::Completed))
                    if report.observed.load(Ordering::Relaxed) == CONFIRMED =>
                {
                    1
                }
                Ok(Some(JobStatus::Ready)) => 2,
                Ok(Some(JobStatus::Dead)) => 3,
                Err(Error::StaleClaim) if report.job.is_some() => 4,
                _ => return Err(UNKNOWN),
            };
            Ok(1)
        })
        .await
        .map_err(|_| UNKNOWN)?
    })
}

/// # Safety
/// Supply immutable readable input ranges and a disjoint writable 18-byte
/// report for the entire blocking call. No pointers survive the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_durable_v1_publish(
    pg: *const u8,
    pg_len: u32,
    amqp: *const u8,
    amqp_len: u32,
    binding: *const u8,
    binding_len: u32,
    frame: *const u8,
    frame_len: u32,
    out: *mut u8,
    capacity: u32,
) -> i32 {
    if out.is_null()
        || capacity < 18
        || pg.is_null()
        || amqp.is_null()
        || binding.is_null()
        || frame.is_null()
        || !(1..=8192).contains(&pg_len)
        || !(1..=8192).contains(&amqp_len)
        || !(1..=4096).contains(&binding_len)
        || !(1..=1_048_576).contains(&frame_len)
    {
        return INVALID;
    }
    let mut report = Report::default();
    let status = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: bounded immutable inputs are live through dispatch.
        unsafe {
            dispatch(
                slice::from_raw_parts(pg, pg_len as usize),
                slice::from_raw_parts(amqp, amqp_len as usize),
                slice::from_raw_parts(binding, binding_len as usize),
                slice::from_raw_parts(frame, frame_len as usize),
                &mut report,
            )
        }
        .unwrap_or_else(|e| e)
    }))
    .unwrap_or(UNKNOWN);
    // SAFETY: caller supplies the checked disjoint writable range.
    let bytes = unsafe { slice::from_raw_parts_mut(out, 18) };
    bytes.fill(0);
    if let Some(job) = report.job {
        bytes[..16].copy_from_slice(job.as_bytes());
        bytes[16] = report.observed.load(Ordering::Relaxed);
        bytes[17] = if status == UNKNOWN {
            5
        } else {
            report.settlement
        };
        return 1;
    }
    status
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trusted_route_is_independent_of_prepared_bytes() {
        let binding = br#"{"source":"api","tenant":"shop","destination":"orders"}"#;
        let frame = r#"{"source":"api","tenant":"shop","destination":"orders","remote":true,
            "id":"23442fca-2ef6-4062-8d9a-f1ba00818904","contract":"order.placed","version":3,
            "created_ms":1700000000000,"available_ms":1700000000001,"payload":1}"#;
        assert!(parse(binding, frame.as_bytes()).is_ok());
        for field in ["api", "shop", "orders", "true"] {
            let changed = frame.replace(field, if field == "true" { "false" } else { "foreign" });
            assert!(matches!(parse(binding, changed.as_bytes()), Err(INVALID)));
        }
    }
}
