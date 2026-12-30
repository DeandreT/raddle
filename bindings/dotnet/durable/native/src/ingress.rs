use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    slice,
    time::Duration,
};

use chrono::Utc;
use raddle::wire::Envelope;
use raddle_postgres::{Delivery, DeliveryKind, Error, Scope};
use raddle_rabbitmq::{Connection, HeldMessage, Requeue};
use serde::Deserialize;
use sqlx::{Connection as _, PgConnection};
use uuid::Uuid;

use super::{Failure, instant};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    source: String,
    tenant: String,
    destination: String,
    contract: String,
    version: u32,
}

impl Binding {
    fn parse(bytes: &[u8]) -> Result<Self, Failure> {
        let b: Self = serde_json::from_slice(bytes).map_err(|_| Failure::Invalid)?;
        if [&b.source, &b.tenant]
            .iter()
            .any(|v| v.is_empty() || v.len() > 128 || v.contains('\0'))
            || b.version == 0
            || [&b.destination, &b.contract]
                .iter()
                .any(|v| raddle::SubscriptionName::try_new(v.as_str()).is_err())
        {
            return Err(Failure::Invalid);
        }
        Ok(b)
    }

    fn decode(&self, bytes: &[u8]) -> Result<(Envelope, Delivery), Failure> {
        let invalid = Failure::Invalid;
        let wire = Envelope::from_slice(bytes, Default::default()).map_err(|_| invalid)?;
        wire.require_plaintext().map_err(|_| invalid)?;
        wire.require_legacy_dispatch().map_err(|_| invalid)?;
        let header = wire.headers().get("dotnet-admission-v1").ok_or(invalid)?;
        let schedule: (bool, String, i64, i64, Option<i64>) =
            serde_json::from_str(header).map_err(|_| invalid)?;
        let (remote, ref queue, created, due, expiry) = schedule;
        if !remote
            || queue != &self.destination
            || wire.contract() != self.contract
            || wire.version() != self.version
            || wire.headers().len() != 1
            || wire.correlation_id().is_some()
            || wire.causation_id().is_some()
            || instant(created)? != wire.created_at()
            || due < created
            || expiry.is_some_and(|ms| ms <= due)
            || serde_json::to_string(&schedule).map_err(|_| invalid)? != *header
            || wire.to_vec().map_err(|_| invalid)? != bytes
        {
            return Err(invalid);
        }
        let mut local = Delivery::new(DeliveryKind::Local, queue.clone(), instant(due)?);
        local.expires_at = expiry.map(instant).transpose()?;
        Ok((wire, local))
    }
}

// Serialize the observation with Scope's tenant admission fence. An unlocked
// pre-read could label two concurrent deliveries as new. Only stage_received
// can authorize a replay, including after completion or a retry reschedule.
async fn stage(
    scope: &mut Scope<'_>,
    b: &Binding,
    wire: &Envelope,
    local: Delivery,
) -> Result<(Uuid, bool), Failure> {
    sqlx::query(
        "INSERT INTO raddle_quotas(tenant) VALUES($1) ON CONFLICT (tenant)
        DO UPDATE SET max_pending=raddle_quotas.max_pending",
    )
    .bind(&b.tenant)
    .execute(scope.connection())
    .await
    .map_err(|_| Failure::Unavailable)?;
    // Pin a retained receipt through commit, but never wait on a worker
    // holding its job lock while we hold the tenant quota lock.
    let prior: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM raddle_jobs WHERE source=$1 AND tenant=$2 AND destination=$3
         AND kind='local' AND message_id=$4 FOR KEY SHARE NOWAIT",
    )
    .bind(&b.source)
    .bind(&b.tenant)
    .bind(&b.destination)
    .bind(wire.id())
    .fetch_optional(scope.connection())
    .await
    .map_err(|_| Failure::Unavailable)?;
    let ids = scope
        .stage_received(&b.source, &b.tenant, wire, &[local])
        .await
        .map_err(|e| match e {
            Error::IdentityConflict => Failure::Conflict,
            Error::Capacity => Failure::Capacity,
            _ => Failure::Unavailable,
        })?;
    match ids.as_slice() {
        [job] if prior.is_none_or(|old| old == *job) => Ok((*job, prior.is_some())),
        _ => Err(Failure::Unavailable),
    }
}

async fn persist(
    pg: &str,
    b: &Binding,
    held: &HeldMessage,
    message: &mut Uuid,
) -> Result<(Uuid, bool), Failure> {
    let (bytes, props) = held.native().map_err(|_| Failure::Invalid)?;
    let (wire, local) = b.decode(bytes)?;
    *message = wire.id();
    if props.delivery_mode().as_ref() != Some(&2)
        || props.content_type().as_ref().map(|s| s.as_str()) != Some("application/json")
        || props.message_id().as_ref().map(|s| s.as_str()) != Some(wire.id().to_string().as_str())
    {
        return Err(Failure::Invalid);
    }
    let mut db = PgConnection::connect(pg)
        .await
        .map_err(|_| Failure::Unavailable)?;
    let mut scope = Scope::enroll(db.begin().await.map_err(|_| Failure::Unavailable)?);
    let result = match stage(&mut scope, b, &wire, local).await {
        Ok(result) => result,
        Err(e) => {
            scope.rollback().await.map_err(|_| Failure::Unavailable)?;
            return Err(e);
        }
    };
    #[cfg(feature = "ingress-before-commit-witness")]
    witness(87);
    scope
        .commit(Utc::now())
        .await
        .map_err(|_| Failure::Uncertain)?;
    Ok(result)
}

#[cfg(any(
    feature = "ingress-before-commit-witness",
    feature = "ingress-before-ack-witness"
))]
fn witness(code: i32) {
    std::process::exit(code);
}

#[derive(Default)]
struct Report {
    message: Uuid,
    committed: Option<(Uuid, bool)>,
    refused: Option<Failure>,
    settlement: u8,
}

async fn receive(pg: &str, amqp: &str, b: &Binding, report: &mut Report) -> Result<(), Failure> {
    let broker = Connection::connect(amqp)
        .await
        .map_err(|_| Failure::Unavailable)?;
    let mut receiver = broker
        .receiver(&b.destination, 1)
        .await
        .map_err(|_| Failure::Unavailable)?;
    let result = match receiver.receive(Duration::from_secs(2)).await {
        Ok(None) => Ok(()),
        Err(_) => Err(Failure::Unavailable),
        Ok(Some(mut held)) => match persist(pg, b, &held, &mut report.message).await {
            Ok(custody) => {
                report.committed = Some(custody);
                #[cfg(feature = "ingress-before-ack-witness")]
                witness(88);
                report.settlement = 3;
                if held.complete().await.is_ok() {
                    report.settlement = 1;
                }
                Ok(())
            }
            Err(e @ (Failure::Invalid | Failure::Conflict)) => {
                report.refused = Some(e);
                report.settlement = 3;
                if held.reject(Requeue::No).await.is_ok() {
                    report.settlement = 2;
                }
                Err(e)
            }
            Err(e) => Err(e), // Channel close returns unsettled work to a retained queue.
        },
    };
    let _ = receiver.close().await;
    let _ = broker.close().await;
    result
}

fn run(pg: &[u8], amqp: &[u8], binding: &[u8], report: &mut Report) -> Result<(), Failure> {
    let pg = std::str::from_utf8(pg).map_err(|_| Failure::Invalid)?;
    let amqp = std::str::from_utf8(amqp).map_err(|_| Failure::Invalid)?;
    let b = Binding::parse(binding)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Failure::Unavailable)?;
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(30), receive(pg, amqp, &b, report))
            .await
            .map_err(|_| Failure::Uncertain)?
    })
}

/// # Safety
/// Immutable input ranges and disjoint writable output must remain live
/// through this blocking call. No pointer survives the return.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_durable_v1_receive(
    pg: *const u8,
    pg_len: u32,
    amqp: *const u8,
    amqp_len: u32,
    binding: *const u8,
    binding_len: u32,
    out: *mut u8,
    capacity: u32,
) -> i32 {
    if out.is_null()
        || capacity < 33
        || pg.is_null()
        || amqp.is_null()
        || binding.is_null()
        || !(1..=8192).contains(&pg_len)
        || !(1..=8192).contains(&amqp_len)
        || !(1..=4096).contains(&binding_len)
    {
        return Failure::Invalid as i32;
    }
    let mut report = Report::default();
    let result = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: ranges validated above and live by caller contract.
        unsafe {
            run(
                slice::from_raw_parts(pg, pg_len as usize),
                slice::from_raw_parts(amqp, amqp_len as usize),
                slice::from_raw_parts(binding, binding_len as usize),
                &mut report,
            )
        }
    }))
    .unwrap_or(Err(Failure::Uncertain));
    // SAFETY: checked disjoint output is writable for 33 bytes.
    let bytes = unsafe { slice::from_raw_parts_mut(out, 33) };
    bytes[..16].copy_from_slice(report.message.as_bytes());
    bytes[32] = report.settlement;
    if let Some((job, duplicate)) = report.committed {
        bytes[16..32].copy_from_slice(job.as_bytes());
        return if duplicate { 2 } else { 1 };
    }
    bytes[16..32].fill(0);
    if let Some(reason) = report.refused {
        return reason as i32;
    }
    result.map_or_else(|e| e as i32, |()| 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publisher_envelope_preserves_schedule_and_requires_exact_binding() {
        let binding = Binding::parse(br#"{"source":"orders-api","tenant":"shop","destination":"orders.publish","contract":"order.placed","version":3}"#).unwrap();
        let frame = r#"{"source":"orders-api","tenant":"shop","destination":"orders.publish",
            "remote":true,"id":"23442fca-2ef6-4062-8d9a-f1ba00818904","contract":"order.placed","version":3,
            "created_ms":1700000000000,"available_ms":1700000001000,"expires_ms":1700000002000,
            "payload":{"number":42}}"#;
        let encode = |s: &str| {
            crate::prepare(s.as_bytes())
                .unwrap()
                .envelope
                .to_vec()
                .unwrap()
        };
        let bytes = encode(frame);
        let (wire, local) = binding.decode(&bytes).unwrap();
        assert_eq!(wire.to_vec().unwrap(), bytes);
        assert_eq!(local.kind, DeliveryKind::Local);
        assert_eq!(local.destination, binding.destination);
        assert_eq!(local.available_at.timestamp_millis(), 1700000001000);
        assert_eq!(local.expires_at.unwrap().timestamp_millis(), 1700000002000);
        for (from, to) in [
            ("orders.publish", "other"),
            ("true", "false"),
            ("order.placed", "other"),
            ("\"version\":3", "\"version\":4"),
        ] {
            assert!(binding.decode(&encode(&frame.replace(from, to))).is_err());
        }
        let text = String::from_utf8(bytes).unwrap();
        for (from, to) in [
            ("1700000002000", "1700000001000"),
            ("1700000000000", "1699999999999"),
            (":42}", ":1.00000000000000001}"),
        ] {
            let changed = text.replace(from, to);
            assert_ne!(changed, text);
            assert!(binding.decode(changed.as_bytes()).is_err());
        }
    }
}
