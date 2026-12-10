//! Turnkey Phase 2 MariaDB 13.1.2 bidirectional peer CLI speaking directly to
//! `Phase2.SqlTransports` and `runners/run-tier1-sql.sh` (`MDB-Q1..Q3`,
//! explicitly tagged `engine=mariadb-13.1.2`, `oracle_mysql_credit=none`).
//!
//! Invocation contract (`run-tier1-sql.sh`):
//! ```text
//! phase2_wolverine_mysql_peer \
//!   --engine mariadb-13.1.2 --profile <mdb-q1|mdb-q2|mdb-q3> \
//!   --database-url <mysql://...> \
//!   --storage-schema wolverine_app --transport-schema wolverine_queues \
//!   --raddle-schema raddle_app --tenant tenant-a \
//!   [--mode <peer|send|poll|inspect>] [--listen-queue raddle_in] [--send-queue orders]
//! ```

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

use chrono::{TimeDelta, Utc};
use raddle::wire::Envelope;
use raddle_mysql::Store;
use raddle_mysql::wolverine_interop::{
    WOLVERINE_MYSQL_ENGINE_TAG, WOLVERINE_MYSQL_ORACLE_CREDIT, WolverineMySqlConfig,
    WolverineMySqlMalformedPolicy, WolverineMySqlPutReading, WolverineMySqlQueue,
    WolverineMySqlTables, WolverineMySqlWitnessRow, wolverine_mysql_count_witness,
    wolverine_mysql_default_binding, wolverine_mysql_ensure_witness_table,
    wolverine_mysql_record_witness, wolverine_mysql_validate_identifier,
};
use raddle_serialization::wolverine::WolverineMetadata;
use serde_json::{Value, json};
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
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
        engine: WOLVERINE_MYSQL_ENGINE_TAG.to_owned(),
        profile: "mdb-q1".to_owned(),
        mode: "peer".to_owned(),
        database_url: String::new(),
        storage_schema: "wolverine_app".to_owned(),
        transport_schema: "wolverine_queues".to_owned(),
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
    if !matches!(opts.engine.as_str(), "mariadb-13.1.2" | "mariadb" | "mysql") {
        return Err(format!(
            "phase2_wolverine_mysql_peer handles only --engine mariadb-13.1.2 (got '{}')",
            opts.engine
        ));
    }
    if !matches!(opts.profile.as_str(), "mdb-q1" | "mdb-q2" | "mdb-q3") {
        return Err(format!("unsupported MariaDB profile '{}'", opts.profile));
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
    wolverine_mysql_validate_identifier(&opts.storage_schema)?;
    wolverine_mysql_validate_identifier(&opts.transport_schema)?;
    wolverine_mysql_validate_identifier(&opts.raddle_schema)?;

    let base_opts: MySqlConnectOptions = opts.database_url.parse()?;
    let base_pool = MySqlPoolOptions::new()
        .max_connections(4)
        .connect_with(base_opts.clone())
        .await?;

    sqlx::query(&format!(
        "CREATE DATABASE IF NOT EXISTS `{}`",
        opts.raddle_schema
    ))
    .execute(&base_pool)
    .await?;

    let raddle_pool = MySqlPoolOptions::new()
        .max_connections(4)
        .connect_with(base_opts.database(&opts.raddle_schema))
        .await?;
    let store = Store::new(raddle_pool.clone());
    store.migrate().await?;
    wolverine_mysql_ensure_witness_table(&base_pool, &opts.raddle_schema).await?;

    let binding = wolverine_mysql_default_binding(Some("reply_"))?;
    let deterministic = opts.profile == "mdb-q3";
    let listen_cfg = WolverineMySqlConfig::new(
        opts.listen_queue.as_str(),
        "wolverine-mariadb",
        opts.tenant.as_str(),
        "interop.readings",
    )
    .with_databases(
        opts.storage_schema.as_str(),
        opts.transport_schema.as_str(),
        opts.raddle_schema.as_str(),
    )
    .with_deterministic_ordering(deterministic);
    let send_cfg = WolverineMySqlConfig::new(
        opts.send_queue.as_str(),
        "wolverine-mariadb",
        opts.tenant.as_str(),
        "interop.readings",
    )
    .with_databases(
        opts.storage_schema.as_str(),
        opts.transport_schema.as_str(),
        opts.raddle_schema.as_str(),
    )
    .with_deterministic_ordering(deterministic);

    let listen_queue = WolverineMySqlQueue::new(listen_cfg, binding.clone())?;
    let send_queue = WolverineMySqlQueue::new(send_cfg, binding.clone())?;
    let preflight = listen_queue.verify_mariadb_preflight(&base_pool).await?;
    listen_queue.provision_transport_tables(&base_pool).await?;
    send_queue.provision_transport_tables(&base_pool).await?;

    let now = Utc::now();
    let do_poll = matches!(opts.mode.as_str(), "peer" | "poll");
    let do_send = matches!(opts.mode.as_str(), "peer" | "send");

    let mut received: Vec<Value> = Vec::new();
    let mut sent: Vec<Value> = Vec::new();
    let mut rejected_count: usize = 0;
    let mut expired_discarded: usize = 0;
    let mut promoted_count: u64 = 0;

    if do_poll {
        promoted_count = listen_queue.promote_due_scheduled(&base_pool, 50).await?;
        let counter = Arc::new(AtomicI32::new(0));
        let profile_for_cb = opts.profile.clone();
        let raddle_db_for_cb = opts.raddle_schema.clone();
        let report = listen_queue
            .poll_batch(
                &base_pool,
                now,
                50,
                WolverineMySqlMalformedPolicy::DiscardAndRecord,
                move |conn, wenv, _cfg| {
                    let counter = Arc::clone(&counter);
                    let profile = profile_for_cb.clone();
                    let raddle_db = raddle_db_for_cb.clone();
                    let id_str = wenv.envelope.id().hyphenated().to_string();
                    let reading = wenv.envelope.decode::<WolverineMySqlPutReading>().ok();
                    Box::pin(async move {
                        if let Some(reading) = reading {
                            let ord = counter.fetch_add(1, Ordering::Relaxed) + 1;
                            let witness = WolverineMySqlWitnessRow {
                                envelope_id: id_str,
                                effect_order: ord,
                                profile,
                                sensor: reading.sensor,
                                sequence: i64::from(reading.sequence),
                                note: reading.note,
                                attempts: 1,
                                handled_at: now,
                            };
                            wolverine_mysql_record_witness(conn, &raddle_db, &witness).await?;
                        }
                        Ok(())
                    })
                },
            )
            .await?;

        rejected_count = report.rejected.len();
        expired_discarded = report.expired_discarded;
        for msg in &report.accepted {
            if let Ok(reading) = msg.envelope.decode::<WolverineMySqlPutReading>() {
                received.push(json!({
                    "id": msg.row_id_char36,
                    "sensor": reading.sensor,
                    "sequence": reading.sequence,
                    "note": reading.note,
                    "untrusted_wire_tenant": msg.metadata.tenant_id,
                }));
            }
        }
    }

    if do_send {
        let id = Uuid::new_v4();
        let reading = WolverineMySqlPutReading {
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
            "id": receipt.id_char36,
            "table": receipt.table,
            "message_type": receipt.message_type,
            "inserted": receipt.inserted,
        }));

        if opts.profile == "mdb-q3" {
            let due = now + TimeDelta::seconds(1);
            for seq in 1u32..=3u32 {
                let sid = Uuid::new_v4();
                let sreading = WolverineMySqlPutReading {
                    sensor: "sensor-7".to_owned(),
                    sequence: seq,
                    note: Some(format!("rust-tied-{seq}")),
                };
                let senv = Envelope::with_identity(sid, now, &sreading)?;
                let sreceipt = send_queue
                    .schedule(&base_pool, &senv, &meta, due, None)
                    .await?;
                sent.push(json!({
                    "id": sreceipt.id_char36,
                    "table": sreceipt.table,
                    "message_type": sreceipt.message_type,
                    "scheduled_sequence": seq,
                }));
            }
        }
    }

    let tables = WolverineMySqlTables::new(
        opts.storage_schema.as_str(),
        opts.raddle_schema.as_str(),
        binding,
    )?;
    let snapshot = tables.inspect_storage_snapshot(&base_pool).await?;
    let witness_count = wolverine_mysql_count_witness(&base_pool, &opts.raddle_schema).await?;

    let payload = json!({
        "engine": WOLVERINE_MYSQL_ENGINE_TAG,
        "oracle_mysql_credit": WOLVERINE_MYSQL_ORACLE_CREDIT,
        "server_version": preflight.server_version,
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
            "leader_lock_free": snapshot.leader_lock_free,
        }
    });
    println!("{}", serde_json::to_string(&payload)?);

    raddle_pool.close().await;
    base_pool.close().await;
    Ok(())
}
