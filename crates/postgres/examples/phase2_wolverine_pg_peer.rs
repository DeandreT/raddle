//! Turnkey Phase 2 PostgreSQL 18.7 bidirectional peer CLI speaking directly to
//! `Phase2.SqlTransports` and `runners/run-tier1-sql.sh` (`PG-Q1..Q4`, `PG-EXT1`).
//!
//! Invocation contract (`run-tier1-sql.sh`):
//! ```text
//! phase2_wolverine_pg_peer \
//!   --engine postgres --profile <pg-q1|pg-q2|pg-q3|pg-q4|pg-ext1> \
//!   --database-url <postgres://...> \
//!   --storage-schema wolverine_app --transport-schema wolverine_queues \
//!   --raddle-schema raddle_app --tenant tenant-a \
//!   [--mode <peer|send|poll|inspect>] [--listen-queue raddle_in] \
//!   [--send-queue orders] [--external-schema ext_interop] [--external-table readings_in]
//! ```

use std::error::Error;

use chrono::{TimeDelta, Utc};
use raddle::wire::Envelope;
use raddle_postgres::Store;
use raddle_postgres::wolverine_interop::{
    WOLVERINE_PG_ENGINE_TAG, WOLVERINE_PG_ORACLE_MYSQL_CREDIT, WolverinePgConfig,
    WolverinePgExternalConfig, WolverinePgExternalTable, WolverinePgMalformedPolicy,
    WolverinePgPutReading, WolverinePgQueue, WolverinePgTables, WolverinePgWitnessRow,
    wolverine_pg_count_witness, wolverine_pg_default_binding, wolverine_pg_ensure_witness_table,
    wolverine_pg_record_witness, wolverine_pg_validate_identifier,
};
use raddle_serialization::wolverine::WolverineMetadata;
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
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
    external_schema: String,
    external_table: String,
}

fn parse_args() -> Result<CliOptions, String> {
    let mut opts = CliOptions {
        engine: "postgres".to_owned(),
        profile: "pg-q1".to_owned(),
        mode: "peer".to_owned(),
        database_url: String::new(),
        storage_schema: "wolverine_app".to_owned(),
        transport_schema: "wolverine_queues".to_owned(),
        raddle_schema: "raddle_app".to_owned(),
        tenant: "tenant-a".to_owned(),
        listen_queue: "raddle_in".to_owned(),
        send_queue: "orders".to_owned(),
        external_schema: "ext_interop".to_owned(),
        external_table: "readings_in".to_owned(),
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
            "--external-schema" => {
                opts.external_schema = args.next().ok_or("missing --external-schema value")?;
            }
            "--external-table" => {
                opts.external_table = args.next().ok_or("missing --external-table value")?;
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if !matches!(
        opts.engine.as_str(),
        "postgres" | "postgresql" | "postgresql-18.7"
    ) {
        return Err(format!(
            "phase2_wolverine_pg_peer handles only --engine postgres (got '{}')",
            opts.engine
        ));
    }
    if !matches!(
        opts.profile.as_str(),
        "pg-q1" | "pg-q2" | "pg-q3" | "pg-q4" | "pg-ext1"
    ) {
        return Err(format!("unsupported PostgreSQL profile '{}'", opts.profile));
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
    wolverine_pg_validate_identifier(&opts.storage_schema)?;
    wolverine_pg_validate_identifier(&opts.transport_schema)?;
    wolverine_pg_validate_identifier(&opts.raddle_schema)?;

    let base_opts: PgConnectOptions = opts.database_url.parse()?;
    let base_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(base_opts.clone())
        .await?;

    sqlx::query(&format!(
        "CREATE SCHEMA IF NOT EXISTS \"{}\"",
        opts.raddle_schema
    ))
    .execute(&base_pool)
    .await?;

    let raddle_opts = base_opts
        .clone()
        .options([("search_path", opts.raddle_schema.as_str())]);
    let raddle_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(raddle_opts)
        .await?;
    let store = Store::new(raddle_pool.clone());
    store.migrate().await?;
    wolverine_pg_ensure_witness_table(&base_pool, &opts.raddle_schema).await?;

    let binding = wolverine_pg_default_binding(Some("reply_"))?;
    let now = Utc::now();
    let do_poll = matches!(opts.mode.as_str(), "peer" | "poll");
    let do_send = matches!(opts.mode.as_str(), "peer" | "send");

    let mut received: Vec<Value> = Vec::new();
    let mut sent: Vec<Value> = Vec::new();
    let mut rejected_count: usize = 0;
    let mut expired_discarded: usize = 0;
    let mut promoted_count: u64 = 0;

    if opts.profile == "pg-ext1" {
        let ext_cfg = WolverinePgExternalConfig::new(
            opts.external_schema.as_str(),
            opts.external_table.as_str(),
            "wolverine-pg-ext1",
            opts.tenant.as_str(),
            "interop.readings",
        )
        .with_default_message_type("interop.put-reading.V1");
        let ext = WolverinePgExternalTable::new(ext_cfg)?;
        ext.provision_table(&base_pool).await?;

        if do_poll {
            let report = ext
                .poll_into_raddle_inbox(
                    &store,
                    &binding,
                    now,
                    50,
                    WolverinePgMalformedPolicy::DiscardAndRecord,
                )
                .await?;
            rejected_count = report.rejected.len();
            for (idx, msg) in report.accepted.iter().enumerate() {
                if let Ok(reading) = msg.envelope.decode::<WolverinePgPutReading>() {
                    let order = i32::try_from(idx + 1).unwrap_or(i32::MAX);
                    let witness = WolverinePgWitnessRow {
                        envelope_id: msg.row_id.hyphenated().to_string(),
                        effect_order: order,
                        profile: opts.profile.clone(),
                        sensor: reading.sensor.clone(),
                        sequence: i64::from(reading.sequence),
                        note: reading.note.clone(),
                        attempts: 1,
                        handled_at: now,
                    };
                    wolverine_pg_record_witness(&base_pool, &opts.raddle_schema, &witness).await?;
                    received.push(json!({
                        "id": msg.row_id.hyphenated().to_string(),
                        "sensor": reading.sensor,
                        "sequence": reading.sequence,
                        "note": reading.note,
                        "staged_jobs": msg.staged_job_ids.len(),
                    }));
                }
            }
        }

        if do_send {
            let id = Uuid::new_v4();
            let reading = WolverinePgPutReading {
                sensor: "sensor-7".to_owned(),
                sequence: 42,
                note: Some("München 🌐".to_owned()),
            };
            let inserted = ext
                .insert_message(&base_pool, id, "interop.put-reading.V1", &reading)
                .await?;
            sent.push(json!({
                "id": id.hyphenated().to_string(),
                "table": format!("{}.{}", opts.external_schema, opts.external_table),
                "inserted": inserted,
                "sensor": reading.sensor,
                "sequence": reading.sequence,
                "note": reading.note,
            }));
        }
    } else {
        let deterministic = opts.profile == "pg-q3";
        let listen_cfg = WolverinePgConfig::new(
            opts.listen_queue.as_str(),
            "wolverine-pg",
            opts.tenant.as_str(),
            "interop.readings",
        )
        .with_schemas(
            opts.storage_schema.as_str(),
            opts.transport_schema.as_str(),
            opts.raddle_schema.as_str(),
        )
        .with_deterministic_ordering(deterministic)
        .with_queue_notifications(true);
        let send_cfg = WolverinePgConfig::new(
            opts.send_queue.as_str(),
            "wolverine-pg",
            opts.tenant.as_str(),
            "interop.readings",
        )
        .with_schemas(
            opts.storage_schema.as_str(),
            opts.transport_schema.as_str(),
            opts.raddle_schema.as_str(),
        )
        .with_deterministic_ordering(deterministic)
        .with_queue_notifications(true);

        let listen_queue = WolverinePgQueue::new(listen_cfg, binding.clone())?;
        let send_queue = WolverinePgQueue::new(send_cfg, binding.clone())?;
        listen_queue.provision_transport_tables(&base_pool).await?;
        send_queue.provision_transport_tables(&base_pool).await?;

        if do_poll {
            promoted_count = listen_queue.promote_due_scheduled(&base_pool, 50).await?;
            let report = listen_queue
                .poll_into_raddle_inbox(
                    &store,
                    now,
                    50,
                    WolverinePgMalformedPolicy::DiscardAndRecord,
                )
                .await?;
            rejected_count = report.rejected.len();
            expired_discarded = report.expired_discarded;
            for (idx, msg) in report.accepted.iter().enumerate() {
                if let Ok(reading) = msg.envelope.decode::<WolverinePgPutReading>() {
                    let order = i32::try_from(idx + 1).unwrap_or(i32::MAX);
                    let witness = WolverinePgWitnessRow {
                        envelope_id: msg.row_id.hyphenated().to_string(),
                        effect_order: order,
                        profile: opts.profile.clone(),
                        sensor: reading.sensor.clone(),
                        sequence: i64::from(reading.sequence),
                        note: reading.note.clone(),
                        attempts: 1,
                        handled_at: now,
                    };
                    wolverine_pg_record_witness(&base_pool, &opts.raddle_schema, &witness).await?;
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
            let reading = WolverinePgPutReading {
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
            let receipt = send_queue.send(&base_pool, &env, &meta, None).await?;
            sent.push(json!({
                "id": receipt.id.hyphenated().to_string(),
                "table": receipt.table,
                "message_type": receipt.message_type,
                "inserted": receipt.inserted,
                "notified": receipt.notified,
            }));

            if opts.profile == "pg-q3" {
                let due = now + TimeDelta::seconds(1);
                for seq in 1u32..=3u32 {
                    let sid = Uuid::new_v4();
                    let sreading = WolverinePgPutReading {
                        sensor: "sensor-7".to_owned(),
                        sequence: seq,
                        note: Some(format!("rust-tied-{seq}")),
                    };
                    let senv = Envelope::with_identity(sid, now, &sreading)?;
                    let sreceipt = send_queue
                        .schedule(&base_pool, &senv, &meta, due, None)
                        .await?;
                    sent.push(json!({
                        "id": sreceipt.id.hyphenated().to_string(),
                        "table": sreceipt.table,
                        "message_type": sreceipt.message_type,
                        "scheduled_sequence": seq,
                    }));
                }
            }
        }
    }

    let tables = WolverinePgTables::new(
        opts.storage_schema.as_str(),
        opts.raddle_schema.as_str(),
        binding,
    )?;
    let snapshot = tables.inspect_storage_snapshot(&base_pool).await?;
    let witness_count = wolverine_pg_count_witness(&base_pool, &opts.raddle_schema).await?;

    let payload = json!({
        "engine": WOLVERINE_PG_ENGINE_TAG,
        "oracle_mysql_credit": WOLVERINE_PG_ORACLE_MYSQL_CREDIT,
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
            "incoming_handled": snapshot.incoming_handled,
            "incoming_owned": snapshot.incoming_owned,
            "outgoing_total": snapshot.outgoing_total,
            "outgoing_owned": snapshot.outgoing_owned,
            "dead_letters": snapshot.dead_letters,
            "dead_letter_history": snapshot.dead_letter_history,
            "control_queue": snapshot.control_queue,
            "active_advisory_locks": snapshot.active_advisory_locks,
        }
    });
    println!("{}", serde_json::to_string(&payload)?);

    raddle_pool.close().await;
    base_pool.close().await;
    Ok(())
}
