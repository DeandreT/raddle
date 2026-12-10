//! Turnkey Phase 2 file-based SQLite WAL bidirectional peer CLI speaking
//! directly to `Phase2.SqlTransports` and `runners/run-tier1-sql.sh`
//! (`SQLITE-Q1..Q3`; strictly refuses `:memory:` / `Mode=Memory`).
//!
//! Invocation contract (`run-tier1-sql.sh`):
//! ```text
//! phase2_wolverine_sqlite_peer \
//!   --engine sqlite --profile <sqlite-q1|sqlite-q2|sqlite-q3> \
//!   --database-url <sqlite:///path/to/file.db> \
//!   --storage-schema wv --transport-schema wvq \
//!   --raddle-schema raddle_app --tenant tenant-a \
//!   [--mode <peer|send|poll|inspect>] [--listen-queue raddle_in] [--send-queue orders]
//! ```

use std::error::Error;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::WolverineMetadata;
use raddle_sqlite::Store;
use raddle_sqlite::wolverine_interop::{
    WOLVERINE_SQLITE_ENGINE_TAG, WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT, WolverineSqliteConfig,
    WolverineSqliteError, WolverineSqliteMalformedPolicy, WolverineSqlitePutReading,
    WolverineSqliteQueue, WolverineSqliteTables, WolverineSqliteWitnessRow,
    wolverine_sqlite_assert_file_based, wolverine_sqlite_count_witness,
    wolverine_sqlite_default_binding, wolverine_sqlite_ensure_witness_table,
    wolverine_sqlite_open_file, wolverine_sqlite_record_witness,
    wolverine_sqlite_validate_identifier,
};
use serde_json::{Value, json};
use uuid::Uuid;

struct CliOptions {
    engine: String,
    profile: String,
    mode: String,
    database_url: String,
    storage_schema: String,
    transport_schema: String,
    raddle_schema: String,
    tenant: String,
    listen_queue: String,
    send_queue: String,
}

fn parse_args() -> Result<CliOptions, String> {
    let mut opts = CliOptions {
        engine: "sqlite".to_owned(),
        profile: "sqlite-q1".to_owned(),
        mode: "peer".to_owned(),
        database_url: String::new(),
        storage_schema: "wv".to_owned(),
        transport_schema: "wvq".to_owned(),
        raddle_schema: "raddle_app".to_owned(),
        tenant: "tenant-a".to_owned(),
        listen_queue: "raddle_in".to_owned(),
        send_queue: "orders".to_owned(),
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--engine" => opts.engine = args.next().ok_or("missing --engine value")?,
            "--profile" => opts.profile = args.next().ok_or("missing --profile value")?,
            "--mode" => opts.mode = args.next().ok_or("missing --mode value")?,
            "--database-url" => {
                opts.database_url = args.next().ok_or("missing --database-url value")?;
            }
            "--storage-schema" => {
                opts.storage_schema = args.next().ok_or("missing --storage-schema value")?;
            }
            "--transport-schema" => {
                opts.transport_schema = args.next().ok_or("missing --transport-schema value")?;
            }
            "--raddle-schema" => {
                opts.raddle_schema = args.next().ok_or("missing --raddle-schema value")?;
            }
            "--tenant" => opts.tenant = args.next().ok_or("missing --tenant value")?,
            "--listen-queue" => {
                opts.listen_queue = args.next().ok_or("missing --listen-queue value")?;
            }
            "--send-queue" => {
                opts.send_queue = args.next().ok_or("missing --send-queue value")?;
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if !matches!(opts.engine.as_str(), "sqlite" | "sqlite-wal") {
        return Err(format!(
            "phase2_wolverine_sqlite_peer handles only --engine sqlite (got '{}')",
            opts.engine
        ));
    }
    if !matches!(
        opts.profile.as_str(),
        "sqlite-q1" | "sqlite-q2" | "sqlite-q3"
    ) {
        return Err(format!("unsupported SQLite profile '{}'", opts.profile));
    }
    if !matches!(opts.mode.as_str(), "peer" | "send" | "poll" | "inspect") {
        return Err(format!("unsupported --mode '{}'", opts.mode));
    }
    if opts.database_url.is_empty() {
        return Err("--database-url is required".to_owned());
    }
    Ok(opts)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let opts = parse_args().map_err(std::io::Error::other)?;
    wolverine_sqlite_validate_identifier(&opts.storage_schema)?;
    wolverine_sqlite_validate_identifier(&opts.transport_schema)?;
    wolverine_sqlite_validate_identifier(&opts.raddle_schema)?;

    // Enforce file-based SQLite both before and after stripping sqlite:// URI prefix.
    wolverine_sqlite_assert_file_based(&opts.database_url)?;
    let db_path = opts
        .database_url
        .strip_prefix("sqlite://")
        .unwrap_or(opts.database_url.as_str());
    wolverine_sqlite_assert_file_based(db_path)?;

    let in_memory_refusal_verified = matches!(
        wolverine_sqlite_assert_file_based(":memory:"),
        Err(WolverineSqliteError::InMemoryForbidden)
    ) && matches!(
        wolverine_sqlite_assert_file_based("Data Source=forbidden;Mode=Memory"),
        Err(WolverineSqliteError::InMemoryForbidden)
    );

    let store = Store::open(db_path).await?;
    store.migrate().await?;
    let pool = wolverine_sqlite_open_file(db_path, Duration::from_secs(5)).await?;
    wolverine_sqlite_ensure_witness_table(&pool, &opts.raddle_schema).await?;

    let binding = wolverine_sqlite_default_binding(Some("reply_"))?;
    let listen_cfg = WolverineSqliteConfig::new(
        opts.listen_queue.as_str(),
        "wolverine-sqlite",
        opts.tenant.as_str(),
        "interop.readings",
    )
    .with_prefixes(
        opts.storage_schema.as_str(),
        opts.transport_schema.as_str(),
        opts.raddle_schema.as_str(),
    )
    .with_deterministic_ordering(true);
    let send_cfg = WolverineSqliteConfig::new(
        opts.send_queue.as_str(),
        "wolverine-sqlite",
        opts.tenant.as_str(),
        "interop.readings",
    )
    .with_prefixes(
        opts.storage_schema.as_str(),
        opts.transport_schema.as_str(),
        opts.raddle_schema.as_str(),
    )
    .with_deterministic_ordering(true);

    let listen_queue = WolverineSqliteQueue::new(listen_cfg, binding.clone())?;
    let send_queue = WolverineSqliteQueue::new(send_cfg, binding.clone())?;
    listen_queue.provision_transport_tables(&pool).await?;
    send_queue.provision_transport_tables(&pool).await?;

    let now = Utc::now();
    let do_poll = matches!(opts.mode.as_str(), "peer" | "poll");
    let do_send = matches!(opts.mode.as_str(), "peer" | "send");

    let mut received: Vec<Value> = Vec::new();
    let mut sent: Vec<Value> = Vec::new();
    let mut rejected_count: usize = 0;
    let mut expired_discarded: usize = 0;
    let mut promoted_count: u64 = 0;

    if do_poll {
        promoted_count = listen_queue.promote_due_scheduled(&pool, now, 50).await?;
        let report = listen_queue
            .poll_into_raddle_inbox(
                &store,
                now,
                50,
                WolverineSqliteMalformedPolicy::DiscardAndRecord,
            )
            .await?;
        rejected_count = report.rejected.len();
        expired_discarded = report.expired_discarded;
        for (idx, msg) in report.accepted.iter().enumerate() {
            if let Ok(reading) = msg.envelope.decode::<WolverineSqlitePutReading>() {
                let order = i64::try_from(idx + 1).unwrap_or(i64::MAX);
                let witness = WolverineSqliteWitnessRow {
                    envelope_id: msg.row_id.hyphenated().to_string(),
                    effect_order: order,
                    profile: opts.profile.clone(),
                    sensor: reading.sensor.clone(),
                    sequence: i64::from(reading.sequence),
                    note: reading.note.clone(),
                    attempts: 1,
                    handled_at: now,
                };
                wolverine_sqlite_record_witness(&pool, &opts.raddle_schema, &witness).await?;
                received.push(json!({
                    "id": msg.row_id.hyphenated().to_string(),
                    "sensor": reading.sensor,
                    "sequence": reading.sequence,
                    "note": reading.note,
                    "untrusted_wire_tenant": msg.metadata.tenant_id,
                    "staged_jobs": msg.staged_job_ids.len(),
                }));
            }
        }
    }

    if do_send {
        let id = Uuid::new_v4();
        let reading = WolverineSqlitePutReading {
            sensor: "sensor-7".to_owned(),
            sequence: 42,
            note: Some("München 🌐".to_owned()),
        };
        let env = Envelope::with_identity(id, now, &reading)?;
        let meta = WolverineMetadata {
            correlation_id: Some(format!("phase2-rust-{}", opts.profile)),
            tenant_id: Some(opts.tenant.clone()),
            keep_until: Some(now + TimeDelta::minutes(10)),
            ..WolverineMetadata::default()
        };
        let receipt = send_queue.send(&pool, &env, &meta, now, None).await?;
        sent.push(json!({
            "id": receipt.id_text,
            "table": receipt.table,
            "message_type": receipt.message_type,
            "inserted": receipt.inserted,
        }));

        if opts.profile == "sqlite-q3" {
            let due = now + TimeDelta::seconds(1);
            for seq in 1u32..=3u32 {
                let sid = Uuid::new_v4();
                let sreading = WolverineSqlitePutReading {
                    sensor: "sensor-7".to_owned(),
                    sequence: seq,
                    note: Some(format!("rust-tied-{seq}")),
                };
                let senv = Envelope::with_identity(sid, now, &sreading)?;
                let sreceipt = send_queue
                    .schedule(&pool, &senv, &meta, due, now, None)
                    .await?;
                sent.push(json!({
                    "id": sreceipt.id_text,
                    "table": sreceipt.table,
                    "message_type": sreceipt.message_type,
                    "scheduled_sequence": seq,
                }));
            }
        }
    }

    let tables = WolverineSqliteTables::new(
        opts.storage_schema.as_str(),
        opts.raddle_schema.as_str(),
        binding,
    )?;
    let snapshot = tables
        .inspect_storage_snapshot(
            &pool,
            Some((opts.transport_schema.as_str(), opts.send_queue.as_str())),
        )
        .await?;
    let witness_count = wolverine_sqlite_count_witness(&pool, &opts.raddle_schema).await?;

    let payload = json!({
        "engine": WOLVERINE_SQLITE_ENGINE_TAG,
        "oracle_mysql_credit": WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT,
        "in_memory_refusal_verified": in_memory_refusal_verified,
        "profile": opts.profile,
        "mode": opts.mode,
        "storage_schema": opts.storage_schema,
        "transport_schema": opts.transport_schema,
        "raddle_schema": opts.raddle_schema,
        "tenant": opts.tenant,
        "promoted_scheduled": promoted_count,
        "received_count": received.len(),
        "received": received,
        "sent_count": sent.len(),
        "sent": sent,
        "rejected_count": rejected_count,
        "expired_discarded": expired_discarded,
        "raddle_witness_rows": witness_count,
        "storage_snapshot": {
            "wolverine_nodes": snapshot.wolverine_nodes,
            "incoming_total": snapshot.incoming_total,
            "incoming_lowercase_distinct_ids": snapshot.incoming_lowercase_distinct_ids,
            "incoming_handled": snapshot.incoming_handled,
            "incoming_owned": snapshot.incoming_owned,
            "outgoing_total": snapshot.outgoing_total,
            "outgoing_owned": snapshot.outgoing_owned,
            "dead_letters": snapshot.dead_letters,
            "dead_letter_history": snapshot.dead_letter_history,
            "active_locks": snapshot.active_locks,
            "scheduled_columns": snapshot.scheduled_columns,
            "scheduled_layout_matches_v6_62": snapshot.scheduled_layout_matches_v6_62,
        }
    });
    println!("{}", serde_json::to_string(&payload)?);

    pool.close().await;
    store.close().await;
    Ok(())
}
