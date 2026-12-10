//! Offline unit and disposable file-WAL tests for the opt-in SQLite Wolverine
//! V6.62.0 SQL-transport and durability-table interop adapter (`SQLITE-Q1..Q3`).
#![cfg(feature = "wolverine-interop")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::{WolverineDecoded, WolverineError, WolverineMetadata};
use raddle_sqlite::Store;
use raddle_sqlite::wolverine_interop::{
    WOLVERINE_SQLITE_ENGINE_TAG, WOLVERINE_SQLITE_LOCKS_TABLE,
    WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT, WOLVERINE_SQLITE_SCHEDULED_COLUMNS,
    WolverineSqliteConfig, WolverineSqliteError, WolverineSqliteMalformedPolicy,
    WolverineSqlitePutReading, WolverineSqlitePutReadingAckOnly, WolverineSqliteQueue,
    WolverineSqliteTables, WolverineSqliteWitnessRow, wolverine_sqlite_assert_file_based,
    wolverine_sqlite_count_witness, wolverine_sqlite_default_binding,
    wolverine_sqlite_ensure_witness_table, wolverine_sqlite_format_utc,
    wolverine_sqlite_format_uuid_queue, wolverine_sqlite_normalize_uuid_lower,
    wolverine_sqlite_open_file, wolverine_sqlite_parse_utc, wolverine_sqlite_parse_uuid_ci,
    wolverine_sqlite_prefixed_table, wolverine_sqlite_queue_table_name, wolverine_sqlite_queue_uri,
    wolverine_sqlite_record_witness, wolverine_sqlite_scheduled_table_name,
};
use uuid::Uuid;

fn sample_utc() -> DateTime<Utc> {
    DateTime::from_timestamp(1_796_826_605, 123_456_700).unwrap()
}

#[tokio::test]
async fn sqlite_refuses_in_memory_paths_and_connection_strings() {
    for forbidden in [
        "",
        "   ",
        ":memory:",
        ":MEMORY:",
        "file::memory:?cache=shared",
        "Data Source=:memory:",
        "Data Source=phase2_forbidden;Mode=Memory;Cache=Shared",
        "file:/tmp/foo.db?mode=memory",
    ] {
        assert!(
            matches!(
                wolverine_sqlite_assert_file_based(forbidden),
                Err(WolverineSqliteError::InMemoryForbidden)
            ),
            "expected InMemoryForbidden for {forbidden:?}"
        );
    }

    let err = wolverine_sqlite_open_file(":memory:", Duration::from_secs(5))
        .await
        .err()
        .unwrap();
    assert!(matches!(err, WolverineSqliteError::InMemoryForbidden));
}

#[test]
fn sqlite_table_prefixing_keeps_wolverine_locks_bare_and_five_col_scheduled() {
    assert_eq!(WOLVERINE_SQLITE_ENGINE_TAG, "sqlite-wal");
    assert_eq!(WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT, "n/a");
    assert_eq!(WOLVERINE_SQLITE_LOCKS_TABLE, "wolverine_locks");
    assert_eq!(
        WOLVERINE_SQLITE_SCHEDULED_COLUMNS,
        ["id", "body", "message_type", "execution_time", "timestamp"]
    );
    assert!(!WOLVERINE_SQLITE_SCHEDULED_COLUMNS.contains(&"keep_until"));

    // TablePrefixing.cs rule: "main" or "" -> bare; non-"main" -> "{prefix}_{table}".
    assert_eq!(
        wolverine_sqlite_prefixed_table("main", "wolverine_incoming_envelopes").unwrap(),
        "wolverine_incoming_envelopes"
    );
    assert_eq!(
        wolverine_sqlite_prefixed_table("", "wolverine_incoming_envelopes").unwrap(),
        "wolverine_incoming_envelopes"
    );
    assert_eq!(
        wolverine_sqlite_prefixed_table("wv", "wolverine_incoming_envelopes").unwrap(),
        "wv_wolverine_incoming_envelopes"
    );
    // Unprefixed wolverine_locks stays bare regardless of storage prefix.
    assert_eq!(
        wolverine_sqlite_prefixed_table("wv", "wolverine_locks").unwrap(),
        "wolverine_locks"
    );

    assert_eq!(
        wolverine_sqlite_queue_table_name("wvq", "orders").unwrap(),
        "wvq_wolverine_queue_orders"
    );
    assert_eq!(
        wolverine_sqlite_scheduled_table_name("wvq", "orders").unwrap(),
        "wvq_wolverine_queue_orders_scheduled"
    );

    assert_eq!(
        wolverine_sqlite_queue_uri("orders", None)
            .unwrap()
            .to_string(),
        "sqlite://orders"
    );

    // Distinct prefixes enforced.
    let overlap = WolverineSqliteConfig::new("orders", "src", "tenant-a", "interop.readings")
        .with_prefixes("wv", "wv", "raddle");
    assert!(matches!(
        overlap.validate(),
        Err(WolverineSqliteError::Invalid(_))
    ));
}

#[test]
fn sqlite_lower_id_uuid_normalization_and_julianday_utc_timestamps() {
    let id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    let lower = wolverine_sqlite_format_uuid_queue(id);
    let upper = "11111111-2222-4333-8444-555555555555".to_ascii_uppercase();
    assert_eq!(lower, "11111111-2222-4333-8444-555555555555");
    assert_eq!(wolverine_sqlite_parse_uuid_ci(&lower).unwrap(), id);
    assert_eq!(wolverine_sqlite_parse_uuid_ci(&upper).unwrap(), id);
    assert_eq!(
        wolverine_sqlite_normalize_uuid_lower(&upper).unwrap(),
        lower
    );

    assert!(matches!(
        wolverine_sqlite_parse_uuid_ci("00000000-0000-0000-0000-000000000000"),
        Err(WolverineSqliteError::MalformedRow("nil-sqlite-uuid"))
    ));
    assert!(matches!(
        wolverine_sqlite_parse_uuid_ci("11111111222243338444555555555555"),
        Err(WolverineSqliteError::MalformedRow("invalid-sqlite-uuid"))
    ));

    let formatted = wolverine_sqlite_format_utc(sample_utc());
    assert_eq!(formatted, "2026-12-09 14:30:05.1234567");
    assert!(!formatted.contains('T'));
    assert!(!formatted.ends_with('Z'));
    assert_eq!(
        wolverine_sqlite_parse_utc(&formatted).unwrap(),
        sample_utc()
    );
}

#[test]
fn sqlite_binary_blob_roundtrip_and_negative_controls() {
    let binding = wolverine_sqlite_default_binding(Some("reply_")).unwrap();
    binding.validate_reply_uri("sqlite://reply_orders").unwrap();
    assert_eq!(
        binding.validate_reply_uri("sqlite://untrusted_orders"),
        Err(WolverineError::UnallowlistedReplyUri)
    );

    let id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    let reading = WolverineSqlitePutReading {
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: Some("München 🌐".to_owned()),
    };
    let envelope = Envelope::with_identity(id, sample_utc(), &reading).unwrap();
    let blob = binding
        .encode_binary_single(&envelope, &WolverineMetadata::default(), None)
        .unwrap();
    match binding.decode_binary_single(&blob).unwrap() {
        WolverineDecoded::Message(wenv) => {
            assert_eq!(wenv.envelope.id(), id);
            assert_eq!(
                wenv.envelope.decode::<WolverineSqlitePutReading>().unwrap(),
                reading
            );
        }
        other => panic!("expected Message, got {other:?}"),
    }

    // Verify PutReadingAckOnly preserves optional UTF-8 note and defaults omitted note to None.
    let ack_only = WolverineSqlitePutReadingAckOnly {
        sensor: "sensor-7".to_owned(),
        sequence: 43,
        note: Some("München 🌐".to_owned()),
    };
    let ack_env = Envelope::with_identity(Uuid::new_v4(), sample_utc(), &ack_only).unwrap();
    let ack_blob = binding
        .encode_binary_single(&ack_env, &WolverineMetadata::default(), None)
        .unwrap();
    match binding.decode_binary_single(&ack_blob).unwrap() {
        WolverineDecoded::Message(wenv) => {
            assert_eq!(
                wenv.envelope
                    .decode::<WolverineSqlitePutReadingAckOnly>()
                    .unwrap(),
                ack_only
            );
        }
        other => panic!("expected Message, got {other:?}"),
    }
    let ack_default: WolverineSqlitePutReadingAckOnly =
        serde_json::from_str(r#"{"sensor":"sensor-7","sequence":44}"#).unwrap();
    assert_eq!(ack_default.note, None);
}

#[tokio::test]
async fn sqlite_file_wal_end_to_end_queue_schedule_promote_rollback_and_raddle_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("phase2-sqlite-interop.db");

    // Open Raddle store on disposable on-disk WAL file and run native Raddle migrations.
    let store = Store::open(&db_path).await.unwrap();
    store.migrate().await.unwrap();

    // Open peer Wolverine WAL connection on the same disposable file.
    let pool = wolverine_sqlite_open_file(&db_path, Duration::from_secs(5))
        .await
        .unwrap();
    let binding = wolverine_sqlite_default_binding(Some("reply_")).unwrap();
    let cfg = WolverineSqliteConfig::new(
        "raddle_in",
        "wolverine-sqlite",
        "tenant-a",
        "interop.readings",
    )
    .with_prefixes("wv", "wvq", "raddle")
    .with_deterministic_ordering(true);
    let queue = WolverineSqliteQueue::new(cfg, binding.clone()).unwrap();
    queue.provision_transport_tables(&pool).await.unwrap();

    // Verify exact 5-column _scheduled schema (zero keep_until) and bare wolverine_locks.
    let tables = WolverineSqliteTables::new("wv", "raddle", binding.clone()).unwrap();
    let snap = tables
        .inspect_storage_snapshot(&pool, Some(("wvq", "raddle_in")))
        .await
        .unwrap();
    assert_eq!(snap.scheduled_layout_matches_v6_62, Some(true));
    assert_eq!(
        snap.scheduled_columns.as_deref(),
        Some(
            &[
                "id".to_owned(),
                "body".to_owned(),
                "message_type".to_owned(),
                "execution_time".to_owned(),
                "timestamp".to_owned(),
            ][..]
        )
    );
    assert_eq!(snap.active_locks, None);

    let now = sample_utc();
    let good_id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    let reading = WolverineSqlitePutReading {
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: Some("München 🌐".to_owned()),
    };
    let env = Envelope::with_identity(good_id, now, &reading).unwrap();
    let spoofed_meta = WolverineMetadata {
        tenant_id: Some("evil-spoofed-tenant".to_owned()),
        correlation_id: Some("phase2-sqlite-q2-1".to_owned()),
        ..WolverineMetadata::default()
    };

    // Enqueue valid message + duplicate id (must be ignored).
    let first = queue
        .send(&pool, &env, &spoofed_meta, now, None)
        .await
        .unwrap();
    assert!(first.inserted);
    assert_eq!(first.id_text, "11111111-2222-4333-8444-555555555555");
    let dup = queue
        .send(&pool, &env, &spoofed_meta, now, None)
        .await
        .unwrap();
    assert!(!dup.inserted);

    // Inject malformed binary + expired row.
    let bad_id = Uuid::new_v4();
    let expired_id = Uuid::new_v4();
    queue
        .send_raw_for_negative_control(
            &pool,
            &wolverine_sqlite_format_uuid_queue(bad_id),
            "interop.put-reading.V1",
            b"not-valid-binary",
            None,
            now + TimeDelta::milliseconds(1),
        )
        .await
        .unwrap();
    queue
        .send_raw_for_negative_control(
            &pool,
            &wolverine_sqlite_format_uuid_queue(expired_id),
            "interop.put-reading.V1",
            b"expired-bytes",
            Some(now - TimeDelta::seconds(30)),
            now + TimeDelta::milliseconds(2),
        )
        .await
        .unwrap();

    // RollbackBatch aborts on the malformed row and leaves ALL rows untouched in the queue.
    assert!(
        queue
            .poll_into_raddle_inbox(
                &store,
                now,
                10,
                WolverineSqliteMalformedPolicy::RollbackBatch
            )
            .await
            .is_err()
    );
    assert!(store.inspect("tenant-a", good_id).await.unwrap().is_none());

    // DiscardAndRecord sweeps expired + rejects malformed while atomically staging valid message under trusted tenant-a.
    let report = queue
        .poll_into_raddle_inbox(
            &store,
            now,
            10,
            WolverineSqliteMalformedPolicy::DiscardAndRecord,
        )
        .await
        .unwrap();
    assert_eq!(report.scanned, 3);
    assert_eq!(report.accepted.len(), 1);
    assert_eq!(report.accepted[0].row_id, good_id);
    assert_eq!(
        report.accepted[0].metadata.tenant_id.as_deref(),
        Some("evil-spoofed-tenant")
    );
    assert_eq!(report.rejected.len(), 1);
    assert_eq!(report.expired_discarded, 1);
    assert!(
        store
            .inspect("tenant-a", report.accepted[0].staged_job_ids[0])
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .inspect("evil-spoofed-tenant", report.accepted[0].staged_job_ids[0])
            .await
            .unwrap()
            .is_none()
    );

    // SQLITE-Q3: 3 tied-timestamp scheduled rows preserve exact rowid tie order (1 -> 2 -> 3).
    let due_time = now + TimeDelta::seconds(5);
    let mut tied_ids = Vec::new();
    for seq in 1u32..=3u32 {
        let tid = Uuid::new_v4();
        tied_ids.push(tid);
        let msg = WolverineSqlitePutReading {
            sensor: "sensor-7".to_owned(),
            sequence: seq,
            note: Some(format!("tied-{seq}")),
        };
        let tenv = Envelope::with_identity(tid, now, &msg).unwrap();
        queue
            .schedule(
                &pool,
                &tenv,
                &WolverineMetadata::default(),
                due_time,
                now,
                None,
            )
            .await
            .unwrap();
    }
    assert_eq!(
        queue.promote_due_scheduled(&pool, now, 10).await.unwrap(),
        0
    );
    assert_eq!(
        queue
            .promote_due_scheduled(&pool, due_time + TimeDelta::milliseconds(1), 10)
            .await
            .unwrap(),
        3
    );
    let tied_report = queue
        .poll_into_raddle_inbox(
            &store,
            due_time + TimeDelta::milliseconds(2),
            10,
            WolverineSqliteMalformedPolicy::DiscardAndRecord,
        )
        .await
        .unwrap();
    let observed_seqs: Vec<u32> = tied_report
        .accepted
        .iter()
        .map(|a| {
            a.envelope
                .decode::<WolverineSqlitePutReading>()
                .unwrap()
                .sequence
        })
        .collect();
    assert_eq!(observed_seqs, vec![1, 2, 3]);

    // Verify Microsoft.Data.Sqlite uppercase Guid lookup via lower(id) + bare wolverine_locks.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS \"wv_wolverine_incoming_envelopes\" (
            id TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            owner_id INTEGER NOT NULL,
            attempts INTEGER DEFAULT 0,
            body BLOB NOT NULL,
            message_type TEXT NOT NULL,
            received_at TEXT
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS \"wolverine_locks\" (
            lock_id INTEGER PRIMARY KEY,
            acquired_at TEXT NOT NULL
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    let upper_id = good_id.hyphenated().to_string().to_ascii_uppercase();
    sqlx::query(
        "INSERT INTO \"wv_wolverine_incoming_envelopes\" (id, status, owner_id, attempts, body, message_type, received_at)
         VALUES (?, 'Handled', 0, 1, ?, 'interop.put-reading.V1', 'sqlite://raddle_in')",
    )
    .bind(&upper_id)
    .bind(Vec::<u8>::new())
    .execute(&pool)
    .await
    .unwrap();

    let found = tables
        .find_incoming_by_id_ci(&pool, good_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.id, good_id);
    assert_eq!(found.raw_id, upper_id);
    assert_eq!(found.status, "Handled");
    assert!(found.decoded.is_none());

    let after_snap = tables
        .inspect_storage_snapshot(&pool, Some(("wvq", "raddle_in")))
        .await
        .unwrap();
    assert_eq!(after_snap.incoming_total, Some(1));
    assert_eq!(after_snap.incoming_lowercase_distinct_ids, Some(1));
    assert_eq!(after_snap.active_locks, Some(0));

    // Witness helper round-trip.
    wolverine_sqlite_ensure_witness_table(&pool, "wv")
        .await
        .unwrap();
    let witness_row = WolverineSqliteWitnessRow {
        envelope_id: upper_id,
        effect_order: 1,
        profile: "sqlite-q2".to_owned(),
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: Some("München 🌐".to_owned()),
        attempts: 1,
        handled_at: now,
    };
    assert!(
        wolverine_sqlite_record_witness(&pool, "wv", &witness_row)
            .await
            .unwrap()
    );
    assert!(
        !wolverine_sqlite_record_witness(&pool, "wv", &witness_row)
            .await
            .unwrap()
    );
    assert_eq!(
        wolverine_sqlite_count_witness(&pool, "wv").await.unwrap(),
        1
    );

    pool.close().await;
    store.close().await;
}
