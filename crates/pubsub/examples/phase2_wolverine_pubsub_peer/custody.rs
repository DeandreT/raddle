//! Ordinary Subscriber intake with an independent PostgreSQL settlement observer.

#[path = "batch.rs"]
mod batch;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use raddle::wire::{Codecs, EnvelopeLimits};
use raddle_postgres::{HandlerFailure, RetryPolicy, Store, Worker};
use raddle_pubsub::{Custody, Subscriber};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use super::{
    Args, Envelope, LoopbackBroker, PublisherServer, PutReading, Queued, Server, Status,
    SubscriberServer, Subscription, TcpListener, TcpListenerStream, Topic, WolverinePubSubCodec,
};

const DESTINATION: &str = "wolverine.readings";
const TENANT: &str = "raddle-local";

type Failure = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug)]
struct Settlement {
    acknowledge: bool,
    handle: String,
    provider_id: String,
    original: Uuid,
    raw_body: Vec<u8>,
}

pub(super) struct Observer {
    pool: PgPool,
    settlements: std::sync::Mutex<Vec<Settlement>>,
    batch: Option<batch::Probe>,
}

type Counts = (i64, i64, i64);

async fn counts(conn: &mut PgConnection) -> Result<Counts, sqlx::Error> {
    sqlx::query_as(
        "SELECT (SELECT count(*) FROM raddle_idempotency),
                (SELECT count(*) FROM raddle_jobs),
                (SELECT count(*) FROM pubsub_effect)",
    )
    .fetch_one(conn)
    .await
}

impl Observer {
    pub(super) async fn verify(
        &self,
        subscription: &str,
        handle: &str,
        queued: &Queued,
        acknowledge: bool,
    ) -> Result<(), Status> {
        LoopbackBroker::log_json(json!({
            "event": "settlement_received",
            "method": if acknowledge { "Acknowledge" } else { "ModifyAckDeadline(0)" },
            "handle": handle,
            "attempt": queued.attempt,
            "provider_id": queued.message.message_id,
        }));
        if let Some(batch) = &self.batch {
            return batch
                .verify(&self.pool, subscription, handle, queued, acknowledge)
                .await
                .map_err(|error| Status::failed_precondition(error.to_string()));
        }
        self.read_boundary(subscription, handle, queued, acknowledge)
            .await
            .map_err(|error| Status::failed_precondition(error.to_string()))
    }

    async fn read_boundary(
        &self,
        subscription: &str,
        handle: &str,
        queued: &Queued,
        acknowledge: bool,
    ) -> Result<(), Failure> {
        let msg = &queued.message;
        let original: Uuid = msg
            .attributes
            .get("id")
            .ok_or("missing Wolverine id")?
            .parse()?;
        let reading: PutReading = serde_json::from_slice(&msg.data)?;
        let mut conn = self.pool.acquire().await?;
        let observed = counts(&mut conn).await?;
        let backend: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *conn)
            .await?;
        let forced: (i64, bool) =
            sqlx::query_as("SELECT last_value, is_called FROM pubsub_commit_probe")
                .fetch_one(&mut *conn)
                .await?;
        if forced != (1, true) {
            return Err("the deferred commit refusal did not run exactly once".into());
        }
        if acknowledge {
            if queued.attempt != 2 || observed != (1, 1, 0) {
                return Err(format!("ACK before expected committed custody: {observed:?}").into());
            }
            let source = format!("pubsub.pull.{:x}", Sha256::digest(subscription.as_bytes()));
            let (id, bytes): (Uuid, Vec<u8>) = sqlx::query_as(
                "SELECT i.message_id,j.envelope FROM raddle_idempotency i
                 JOIN raddle_jobs j USING (tenant,source,message_id)
                 WHERE i.tenant=$1 AND i.source=$2 AND i.key=$3
                   AND j.destination=$4 AND j.kind='local' AND j.status='ready'",
            )
            .bind(TENANT)
            .bind(source)
            .bind(&msg.message_id)
            .bind(DESTINATION)
            .fetch_one(&mut *conn)
            .await?;
            let stored = Envelope::from_slice(&bytes, EnvelopeLimits::default())?;
            if id != original
                || stored.id() != original
                || stored.decode::<PutReading>()? != reading
            {
                return Err("queued original and committed inbox identity/body differ".into());
            }
            LoopbackBroker::log_json(json!({
                "event": "committed_before_ack",
                "original_id": original,
                "backend": backend,
                "raw_body": msg.data,
                "raw_body_sha256": format!("{:x}", Sha256::digest(&msg.data)),
                "stored_envelope_sha256": format!("{:x}", Sha256::digest(&bytes)),
                "receipts": observed.0,
                "ready_jobs": observed.1,
                "typed_effects": observed.2,
            }));
        } else {
            if queued.attempt != 1 || observed != (0, 0, 0) {
                return Err(format!("commit failure left accepted custody: {observed:?}").into());
            }
            LoopbackBroker::log_json(json!({
                "event": "rollback_before_redelivery_request",
                "original_id": original,
                "backend": backend,
                "commit_probe": forced.0,
                "receipts": observed.0,
                "jobs": observed.1,
                "typed_effects": observed.2,
            }));
        }
        self.settlements
            .lock()
            .map_err(|_| "settlement lock poisoned")?
            .push(Settlement {
                acknowledge,
                handle: handle.to_owned(),
                provider_id: msg.message_id.clone(),
                original,
                raw_body: msg.data.clone(),
            });
        Ok(())
    }
}

async fn produce(args: &Args, port: u16, dll: PathBuf) -> Result<(), Failure> {
    let (shape, count) = match args.shape.as_str() {
        "single" => ("single", "1"),
        "batched" => ("batched", "2"),
        _ => return Err("expected single or batched custody".into()),
    };
    let emulator = format!("127.0.0.1:{port}");
    let project = args.project.clone();
    let topic = args.outbound.clone();
    let sensor = args.sensor.clone();
    let sequence = args.sequence.to_string();
    let note = args.note.clone();
    let tenant = args.tenant.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new("timeout")
            .args([
                "--kill-after=10s",
                "90s",
                "dotnet",
                "exec",
                "--fx-version",
                "10.0.14",
            ])
            .arg(dll)
            .args([
                "--mode",
                "client",
                "--profile",
                "pubsub",
                "--pubsub-emulator-host",
                &emulator,
                "--pubsub-project",
                &project,
                "--pubsub-shape",
                shape,
                "--outbound",
                &topic,
                "--tenant",
                &tenant,
                "--action",
                "send",
                "--count",
                count,
                "--sensor",
                &sensor,
                "--sequence",
                &sequence,
                "--note",
                &note,
            ])
            .output()
    })
    .await??;
    LoopbackBroker::log_json(json!({
        "event": "released_clr_producer",
        "exit": output.status.code(),
        "stdout": String::from_utf8_lossy(&output.stdout),
        "stderr": String::from_utf8_lossy(&output.stderr),
    }));
    if !output.status.success() {
        return Err("released Wolverine Publish failed".into());
    }
    Ok(())
}

async fn exercise(
    args: &Args,
    port: u16,
    pool: &PgPool,
    store: &Store,
    broker: &LoopbackBroker,
    observer: &Observer,
    subscription: &str,
) -> Result<(), Failure> {
    let dll = PathBuf::from(std::env::var_os("RADDLE_PUBSUB_CLR_DLL").ok_or("missing CLR input")?);
    produce(args, port, dll).await?;
    let channel = raddle_pubsub::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await?;
    let subscriber =
        Subscriber::<PutReading>::new(channel, subscription, TENANT, DESTINATION, store.clone())?;
    if let Some(probe) = &observer.batch {
        return batch::exercise(args, subscriber, store, broker, probe, &observer.pool).await;
    }
    let mut subscriber = subscriber.with_wolverine_custody(broker.codec.clone());

    let failed = subscriber.receive_once(None).await?;
    let [rejected] = failed.as_slice() else {
        return Err(format!("expected one failed delivery; got {failed:?}").into());
    };
    if rejected.custody != Custody::Unavailable || rejected.settlement.is_err() {
        return Err(
            format!("expected failed commit and confirmed retry request: {failed:?}").into(),
        );
    }
    {
        let attempts = observer
            .settlements
            .lock()
            .map_err(|_| "settlement lock poisoned")?;
        if !matches!(attempts.as_slice(), [item] if !item.acknowledge) {
            return Err("failure did not produce exactly one retry request and zero ACKs".into());
        }
    }
    sqlx::query("DROP TRIGGER pubsub_fail_at_commit ON raddle_jobs")
        .execute(pool)
        .await?;
    let admitted = subscriber.receive_once(None).await?;
    let [accepted] = admitted.as_slice() else {
        return Err(format!("expected one redelivery; got {admitted:?}").into());
    };
    if accepted.custody != Custody::Committed
        || accepted.settlement.is_err()
        || rejected.message_id != accepted.message_id
        || !subscriber.receive_once(None).await?.is_empty()
    {
        return Err(format!("redelivery did not settle the original: {admitted:?}").into());
    }
    let (original, reading) = {
        let attempts = observer
            .settlements
            .lock()
            .map_err(|_| "settlement lock poisoned")?;
        let [retry, ack] = attempts.as_slice() else {
            return Err("expected exactly two settlement attempts".into());
        };
        if retry.acknowledge
            || !ack.acknowledge
            || retry.handle == ack.handle
            || retry.provider_id != ack.provider_id
            || retry.original != ack.original
            || retry.raw_body != ack.raw_body
        {
            return Err("redelivery did not retain original provider ID, UUID and bytes".into());
        }
        (
            ack.original,
            serde_json::from_slice::<PutReading>(&ack.raw_body)?,
        )
    };
    if (
        reading.sensor.as_str(),
        reading.sequence,
        reading.note.as_deref(),
    ) != (
        args.sensor.as_str(),
        args.sequence,
        Some(args.note.as_str()),
    ) {
        return Err("original published body differs from the released producer input".into());
    }
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker.handle::<PutReading, _>(DESTINATION, Codecs::default(), move |body, scope| {
        Box::pin(async move {
            let envelope = scope
                .envelope()
                .map_err(|_| HandlerFailure::Retry)?
                .ok_or(HandlerFailure::Reject)?;
            if scope.tenant() != Some(TENANT) || envelope.id() != original {
                return Err(HandlerFailure::Reject);
            }
            sqlx::query("INSERT INTO pubsub_effect VALUES ($1,$2,$3,$4)")
                .bind(original)
                .bind(body.sensor)
                .bind(i64::from(body.sequence))
                .bind(body.note)
                .execute(scope.connection())
                .await
                .map_err(|_| HandlerFailure::Retry)?;
            Ok(())
        })
    })?;
    if worker.run_once(1).await? != 1 || worker.run_once(1).await? != 0 {
        return Err("ordinary typed Worker did not settle exactly one job".into());
    }
    let (id, sensor, sequence, note, state, attempts): (
        Uuid,
        String,
        i64,
        Option<String>,
        String,
        i32,
    ) = sqlx::query_as(
        "SELECT e.id,e.sensor,e.sequence,e.note,j.status,j.attempts
             FROM pubsub_effect e JOIN raddle_jobs j ON j.message_id=e.id",
    )
    .fetch_one(&observer.pool)
    .await?;
    let mut conn = observer.pool.acquire().await?;
    if counts(&mut conn).await? != (1, 1, 1)
        || (
            id,
            sensor.as_str(),
            sequence,
            note.as_deref(),
            state.as_str(),
            attempts,
        ) != (
            original,
            reading.sensor.as_str(),
            i64::from(reading.sequence),
            reading.note.as_deref(),
            "completed",
            1,
        )
    {
        return Err("typed effect or final custody did not match the broker original".into());
    }
    LoopbackBroker::log_json(json!({
        "event": "typed_worker_completed",
        "original_id": original,
        "provider_id": accepted.message_id,
        "body": { "sensor": sensor, "sequence": sequence, "note": note },
        "typed_effects": 1,
        "attempts": attempts,
        "scope": "local Pub/Sub v1 protocol and PostgreSQL",
    }));
    Ok(())
}

pub(super) async fn run(
    args: Args,
    codec: WolverinePubSubCodec,
) -> Result<(), Box<dyn std::error::Error>> {
    run_owned(args, codec)
        .await
        .map_err(|error| -> Box<dyn std::error::Error> { error })
}

async fn run_owned(args: Args, codec: WolverinePubSubCodec) -> Result<(), Failure> {
    let socket = std::env::var("RADDLE_PUBSUB_PG_SOCKET")?;
    let data = std::env::var("RADDLE_PUBSUB_PG_DATA")?;
    let user = std::env::var("USER")?;
    let options = PgConnectOptions::new()
        .socket(&socket)
        .username(&user)
        .database("postgres");
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await?;
    let reads = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    let (private, observed_dir): (bool, String) =
        sqlx::query_as("SELECT inet_server_addr() IS NULL, current_setting('data_directory')")
            .fetch_one(&reads)
            .await?;
    if !private || Path::new(&observed_dir).canonicalize()? != Path::new(&data).canonicalize()? {
        return Err("PostgreSQL fixture is not the requested owned socket/data directory".into());
    }
    let store = Store::new(pool.clone());
    store.migrate().await?;
    sqlx::raw_sql(
        "CREATE TABLE pubsub_effect (id uuid PRIMARY KEY, sensor text, sequence bigint, note text);
         CREATE SEQUENCE pubsub_commit_probe;",
    )
    .execute(&pool)
    .await?;
    let batched = args.shape == "batched";
    sqlx::raw_sql(if batched {
        batch::REFUSE_SECOND
    } else {
        "CREATE FUNCTION pubsub_refuse_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM nextval('pubsub_commit_probe');
             RAISE EXCEPTION 'fixture refuses Pub/Sub custody commit' USING ERRCODE='23514';
         END; $$;
         CREATE CONSTRAINT TRIGGER pubsub_fail_at_commit AFTER INSERT ON raddle_jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION pubsub_refuse_commit();"
    })
    .execute(&pool)
    .await?;

    let observer = std::sync::Arc::new(Observer {
        pool: reads,
        settlements: std::sync::Mutex::new(Vec::new()),
        batch: batched.then(batch::Probe::default),
    });
    let mut broker = LoopbackBroker::new(args.project.clone(), codec);
    broker.custody = Some(observer.clone());
    let topic = format!("projects/{}/topics/{}", args.project, args.outbound);
    let subscription = format!("projects/{}/subscriptions/custody", args.project);
    {
        let mut state = broker.state.lock().map_err(|_| "broker lock poisoned")?;
        state.topics.insert(
            topic.clone(),
            Topic {
                name: topic.clone(),
            },
        );
        state.subscriptions.insert(
            subscription.clone(),
            Subscription {
                name: subscription.clone(),
                topic,
                ..Subscription::default()
            },
        );
    }
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let port = listener.local_addr()?.port();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(PublisherServer::new(broker.clone()))
            .add_service(SubscriberServer::new(broker.clone()))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                let _ = stopped.await;
            }),
    );
    let result = exercise(
        &args,
        port,
        &pool,
        &store,
        &broker,
        &observer,
        &subscription,
    )
    .await;
    let _ = stop.send(());
    tokio::time::timeout(Duration::from_secs(8), server).await???;
    pool.close().await;
    observer.pool.close().await;
    if tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .is_ok()
    {
        return Err("owned Pub/Sub listener still accepts after shutdown".into());
    }
    LoopbackBroker::log_json(json!({"event": "pubsub_listener_stopped", "port": port}));
    result
}
