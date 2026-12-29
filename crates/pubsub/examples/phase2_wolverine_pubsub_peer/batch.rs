//! Observe an actual released WriteMany frame and the database at each broker RPC.

use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

use raddle::wire::{Codecs, Envelope, EnvelopeLimits};
use raddle_postgres::{HandlerFailure, RetryPolicy, Store, Worker};
use raddle_pubsub::{Code, Custody, Subscriber};
use raddle_serialization::wolverine::{WolverineMetadata, binary};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use super::super::{
    Args, BATCHED_ATTRIBUTE, LoopbackBroker, PutReading, Queued, protocol::PubsubMessage,
};
use super::{DESTINATION, Failure, TENANT, counts};

// The nontransactional sequence proves we reached the second insert in the
// same transaction as the first job, even though both writes roll back.
pub(super) const REFUSE_SECOND: &str = "
    CREATE FUNCTION pubsub_refuse_second() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
        IF (SELECT count(*) FROM raddle_jobs) = 1
           AND (SELECT count(*) FROM raddle_idempotency) = 2 THEN
            IF nextval('pubsub_commit_probe') = 1 THEN
                RAISE EXCEPTION 'fixture refuses second job' USING ERRCODE='23514';
            END IF;
        END IF;
        RETURN NEW;
    END; $$;
    CREATE TRIGGER refuse_second BEFORE INSERT ON raddle_jobs
    FOR EACH ROW EXECUTE FUNCTION pubsub_refuse_second();";

#[derive(Default)]
pub(super) struct Probe {
    original: OnceLock<PubsubMessage>,
    committed: OnceLock<Vec<StoredMember>>,
    handles: Mutex<Vec<String>>,
}

// Vector position is the receipt ordinal. Compare the actual bytea, not its decoding.
#[derive(PartialEq)]
struct StoredMember {
    wire_id: Uuid,
    job_id: Uuid,
    envelope: Vec<u8>,
}

type Readings = BTreeMap<Uuid, PutReading>;

fn originals(message: &PubsubMessage, args: &Args) -> Result<Readings, Failure> {
    if message
        .attributes
        .get(BATCHED_ATTRIBUTE)
        .map(String::as_str)
        != Some("1")
        || message.message_id.is_empty()
    {
        return Err("expected one released Shape 2 broker message".into());
    }
    let frames = binary::decode_batch(&message.data, Default::default())?;
    if frames.len() != 2 {
        return Err("expected exactly two WriteMany members".into());
    }
    let mut readings = Readings::new();
    for (frame, sequence) in frames.iter().zip([
        args.sequence,
        args.sequence.checked_add(1).ok_or("invalid sequence")?,
    ]) {
        let meta = WolverineMetadata::from_binary_envelope(frame, Default::default())?;
        let id = meta
            .id
            .filter(|id| !id.is_nil())
            .ok_or("missing wire UUID")?;
        let body: PutReading = serde_json::from_slice(&frame.body)?;
        if meta.message_type.as_deref() != Some("interop.put-reading.V1")
            || body.sensor != args.sensor
            || body.sequence != sequence
            || body.note.as_deref() != Some(args.note.as_str())
            || readings.insert(id, body).is_some()
        {
            return Err("WriteMany originals differ from the released typed sends".into());
        }
    }
    Ok(readings)
}

impl Probe {
    pub(super) async fn verify(
        &self,
        reads: &PgPool,
        subscription: &str,
        handle: &str,
        queued: &Queued,
        acknowledge: bool,
    ) -> Result<(), Failure> {
        let message = self
            .original
            .get()
            .ok_or("missing captured release frame")?;
        if message != &queued.message || handle.is_empty() {
            return Err("broker changed the published message or lost the handle".into());
        }
        let expected = match (queued.attempt, acknowledge) {
            (1, false) => (0, 0, 0),
            (2, true) => (2, 2, 0),
            (3, true) => (2, 2, 2),
            _ => return Err("unexpected batch settlement".into()),
        };
        let mut conn = reads.acquire().await?;
        let seen = counts(&mut conn).await?;
        let (backend, probe, called): (i32, i64, bool) = sqlx::query_as(
            "SELECT pg_backend_pid(), last_value, is_called FROM pubsub_commit_probe",
        )
        .fetch_one(&mut *conn)
        .await?;
        if seen != expected || !called || probe != if acknowledge { 2 } else { 1 } {
            return Err(format!("unexpected batch custody: {seen:?}, probe {probe}").into());
        }
        let frames = binary::decode_batch(&message.data, Default::default())?;
        let mut joined = Vec::new();
        let mut jobs = Vec::new();
        for (index, frame) in frames.iter().enumerate() {
            let id = WolverineMetadata::from_binary_envelope(frame, Default::default())?
                .id
                .ok_or("missing wire identity")?;
            let reading: PutReading = serde_json::from_slice(&frame.body)?;
            if acknowledge {
                let (job_id, bytes, status, tries): (Uuid, Vec<u8>, String, i32) = sqlx::query_as(
                    "SELECT j.id,j.envelope,j.status,j.attempts FROM raddle_idempotency i
                     JOIN raddle_jobs j USING(tenant,source,message_id)
                     WHERE i.tenant=$1 AND i.source=$2 AND i.key=$3 AND i.message_id=$4
                       AND j.destination=$5 AND j.kind='local'",
                )
                .bind(TENANT)
                .bind(format!(
                    "pubsub.pull.{:x}",
                    Sha256::digest(subscription.as_bytes())
                ))
                .bind(format!(
                    "batch:{:x}:{index}",
                    Sha256::digest(message.message_id.as_bytes())
                ))
                .bind(id)
                .bind(DESTINATION)
                .fetch_one(&mut *conn)
                .await?;
                let stored = Envelope::from_slice(&bytes, EnvelopeLimits::default())?;
                let state = if queued.attempt == 2 {
                    ("ready", 0)
                } else {
                    ("completed", 1)
                };
                if job_id.is_nil()
                    || stored.id() != id
                    || stored.decode::<PutReading>()? != reading
                    || stored.headers().get("pubsub-message-id") != Some(&message.message_id)
                    || (status.as_str(), tries) != state
                {
                    return Err("inbox job did not match the released batch member".into());
                }
                joined.push(json!({
                    "id":id,"body":reading,"job_id":job_id,
                    "envelope_sha256":format!("{:x}", Sha256::digest(&bytes))
                }));
                jobs.push(StoredMember {
                    wire_id: id,
                    job_id,
                    envelope: bytes,
                });
            } else {
                joined.push(json!({"id":id,"body":reading}));
            }
        }
        if acknowledge {
            if !matches!(&jobs[..], [a, b] if a.job_id != b.job_id && a.wire_id != b.wire_id) {
                return Err("expected two distinct batch jobs and wire identities".into());
            }
            if queued.attempt == 2 {
                self.committed
                    .set(jobs)
                    .map_err(|_| "duplicate batch commit observation")?;
            } else if self.committed.get() != Some(&jobs) {
                return Err("batch job or stored envelope changed after ACK refusal".into());
            }
        }
        let mut handles = self.handles.lock().map_err(|_| "handle lock poisoned")?;
        if handles.len() + 1 != queued.attempt as usize || handles.iter().any(|h| h == handle) {
            return Err("expected a fresh handle for the same batch".into());
        }
        handles.push(handle.into());
        LoopbackBroker::log_json(json!({
            "event":"batch_boundary","ack":acknowledge,"handle":handle,"attempt":queued.attempt,
            "provider_id":message.message_id,"frame_sha256":format!("{:x}",Sha256::digest(&message.data)),
            "members":joined,"backend":backend,"second_insert_probe":probe,
            "receipts":seen.0,"jobs":seen.1,"effects":seen.2
        }));
        Ok(())
    }
}

pub(super) async fn exercise(
    args: &Args,
    subscriber: Subscriber<PutReading>,
    store: &Store,
    broker: &LoopbackBroker,
    probe: &Probe,
    reads: &PgPool,
) -> Result<(), Failure> {
    let message = {
        let state = broker.state.lock().map_err(|_| "broker lock poisoned")?;
        if state.next_message_id != 1 || state.pending.len() != 1 {
            return Err("released producer did not emit one broker message".into());
        }
        state
            .pending
            .values()
            .next()
            .and_then(|q| q.front())
            .ok_or("missing released message")?
            .message
            .clone()
    };
    let expected = originals(&message, args)?;
    let provider = message.message_id.clone();
    probe
        .original
        .set(message)
        .map_err(|_| "duplicate publish")?;
    let mut subscriber = subscriber.with_wolverine_batch_custody(broker.codec.clone());
    for (custody, settlement) in [
        (Custody::Unavailable, Ok(())),
        (Custody::Committed, Err(Code::Unavailable)),
    ] {
        let reports = subscriber.receive_once(None).await?;
        if !matches!(&reports[..], [report] if report.custody == custody
            && report.settlement == settlement && report.message_id.as_ref() == Some(&provider))
        {
            return Err(format!("unexpected batch admission: {reports:?}").into());
        }
    }
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker.handle::<PutReading, _>(DESTINATION, Codecs::default(), |body, scope| {
        Box::pin(async move {
            let envelope = scope
                .envelope()
                .map_err(|_| HandlerFailure::Retry)?
                .ok_or(HandlerFailure::Reject)?;
            if scope.tenant() != Some(TENANT) {
                return Err(HandlerFailure::Reject);
            }
            sqlx::query("INSERT INTO pubsub_effect VALUES ($1,$2,$3,$4)")
                .bind(envelope.id())
                .bind(body.sensor)
                .bind(i64::from(body.sequence))
                .bind(body.note)
                .execute(scope.connection())
                .await
                .map_err(|_| HandlerFailure::Retry)?;
            Ok(())
        })
    })?;
    for _ in 0..2 {
        if worker.run_once(1).await? != 1 {
            return Err("missing typed batch job".into());
        }
    }
    let final_ack = subscriber.receive_once(None).await?;
    if !matches!(&final_ack[..], [report] if report.custody == Custody::Committed
        && report.settlement.is_ok() && report.message_id.as_ref() == Some(&provider))
        || !subscriber.receive_once(None).await?.is_empty()
        || worker.run_once(1).await? != 0
        || probe
            .handles
            .lock()
            .map_err(|_| "handle lock poisoned")?
            .len()
            != 3
    {
        return Err("redelivery failed to settle or created duplicate work".into());
    }
    let rows: Vec<(Uuid, String, i64, Option<String>)> =
        sqlx::query_as("SELECT id,sensor,sequence,note FROM pubsub_effect")
            .fetch_all(reads)
            .await?;
    let mut effects = Readings::new();
    for (id, sensor, sequence, note) in rows {
        effects.insert(
            id,
            PutReading {
                sensor,
                sequence: sequence.try_into()?,
                note,
            },
        );
    }
    if effects != expected {
        return Err("typed effects differ from the two released originals".into());
    }
    let state = broker.state.lock().map_err(|_| "broker lock poisoned")?;
    if !state.in_flight.is_empty() || state.pending.values().any(|q| !q.is_empty()) {
        return Err("broker did not drain".into());
    }
    LoopbackBroker::log_json(
        json!({"event":"batch_drained","provider_id":provider,"effects":effects}),
    );
    Ok(())
}
