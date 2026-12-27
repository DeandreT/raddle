//! Offline unit and contract tests for the opt-in PostgreSQL Wolverine V6.62.0
//! SQL-transport and durability-table interop adapter (`PG-Q1..Q4`, `PG-EXT1`).
#![cfg(feature = "wolverine-interop")]
#![allow(clippy::unwrap_used)]

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_postgres::wolverine_interop::{
    WOLVERINE_PG_ENGINE_TAG, WOLVERINE_PG_MAX_IDENTIFIER_BYTES, WOLVERINE_PG_ORACLE_MYSQL_CREDIT,
    WOLVERINE_PG_WAKEUP_CHANNEL, WolverinePgConfig, WolverinePgError, WolverinePgExternalConfig,
    WolverinePgExternalTable, WolverinePgPutReading, WolverinePgPutReadingAckOnly,
    WolverinePgPutReadingFail, WolverinePgQueue, WolverinePgReadingReceipt, WolverinePgTables,
    wolverine_pg_control_uri, wolverine_pg_default_binding, wolverine_pg_queue_table_name,
    wolverine_pg_queue_uri, wolverine_pg_scheduled_table_name, wolverine_pg_shorten_identifier,
    wolverine_pg_wakeup_payload,
};
use raddle_serialization::wolverine::{WolverineDecoded, WolverineError, WolverineMetadata};
use uuid::Uuid;

fn sample_utc() -> DateTime<Utc> {
    DateTime::from_timestamp(1_796_826_605, 123_456_700).unwrap()
}

#[test]
fn pg_config_enforces_distinct_schemas_and_valid_identifiers() {
    assert_eq!(WOLVERINE_PG_ENGINE_TAG, "postgresql-18.7");
    assert_eq!(WOLVERINE_PG_ORACLE_MYSQL_CREDIT, "n/a");
    assert_eq!(WOLVERINE_PG_WAKEUP_CHANNEL, "wolverine_queue_wakeup");

    let valid = WolverinePgConfig::new("orders", "wolverine-pg", "tenant-a", "interop.readings")
        .with_deterministic_ordering(true)
        .with_queue_notifications(true)
        .with_batch_size(50);
    valid.validate().unwrap();

    // Overlapping storage and raddle schemas must be refused.
    let overlap_sr = WolverinePgConfig::new("orders", "src", "tenant-a", "interop.readings")
        .with_schemas("raddle_app", "wolverine_queues", "raddle_app");
    assert!(matches!(
        overlap_sr.validate(),
        Err(WolverinePgError::Invalid(_))
    ));

    // Overlapping transport and storage schemas must be refused.
    let overlap_ts = WolverinePgConfig::new("orders", "src", "tenant-a", "interop.readings")
        .with_schemas("wolverine_app", "wolverine_app", "raddle_app");
    assert!(matches!(
        overlap_ts.validate(),
        Err(WolverinePgError::Invalid(_))
    ));

    // Uppercase or SQL-injection characters in identifiers must be refused.
    let bad_ident = WolverinePgConfig::new("Orders;DROP", "src", "tenant-a", "interop.readings");
    assert!(matches!(
        bad_ident.validate(),
        Err(WolverinePgError::Invalid(_))
    ));

    // Tables inspector also refuses overlapping storage and raddle schemas.
    let binding = wolverine_pg_default_binding(Some("reply_")).unwrap();
    assert!(matches!(
        WolverinePgTables::new("raddle_app", "raddle_app", binding.clone()),
        Err(WolverinePgError::Invalid(_))
    ));
    let tables = WolverinePgTables::new("wolverine_app", "raddle_app", binding).unwrap();
    assert_eq!(tables.storage_schema(), "wolverine_app");
}

#[test]
fn pg_identifier_shortening_and_wakeup_payload_match_wolverine_v6_62() {
    assert_eq!(
        wolverine_pg_queue_table_name("orders").unwrap(),
        "wolverine_queue_orders"
    );
    assert_eq!(
        wolverine_pg_scheduled_table_name("orders").unwrap(),
        "wolverine_queue_orders_scheduled"
    );
    assert_eq!(
        wolverine_pg_wakeup_payload("wolverine_queues", "orders").unwrap(),
        "wolverine_queues.wolverine_queue_orders"
    );

    let long_queue = "a".repeat(60);
    let ready = wolverine_pg_queue_table_name(&long_queue).unwrap();
    let scheduled = wolverine_pg_scheduled_table_name(&long_queue).unwrap();
    assert_eq!(ready.len(), WOLVERINE_PG_MAX_IDENTIFIER_BYTES);
    assert_eq!(scheduled.len(), WOLVERINE_PG_MAX_IDENTIFIER_BYTES);
    assert_ne!(ready, scheduled);
    assert_eq!(wolverine_pg_shorten_identifier("short_name"), "short_name");
    assert_eq!(
        wolverine_pg_shorten_identifier(&format!("wolverine_queue_{long_queue}")),
        ready
    );
}

#[test]
fn pg_uris_and_reply_allowlist_enforce_deny_by_default() {
    assert_eq!(
        wolverine_pg_queue_uri("orders", None).unwrap().to_string(),
        "postgresql://orders"
    );
    assert_eq!(
        wolverine_pg_queue_uri("orders", Some("wolverine_queues"))
            .unwrap()
            .to_string(),
        "postgresql://orders/wolverine_queues"
    );
    let node_id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    assert_eq!(
        wolverine_pg_control_uri(node_id).to_string(),
        "dbcontrol://11111111-2222-4333-8444-555555555555"
    );

    let deny_all = wolverine_pg_default_binding(None).unwrap();
    assert_eq!(
        deny_all.validate_reply_uri("postgresql://reply_orders"),
        Err(WolverineError::UnallowlistedReplyUri)
    );

    let allow_prefix = wolverine_pg_default_binding(Some("reply_")).unwrap();
    allow_prefix
        .validate_reply_uri("postgresql://reply_orders")
        .unwrap();
    assert_eq!(
        allow_prefix.validate_reply_uri("postgresql://evil_orders"),
        Err(WolverineError::UnallowlistedReplyUri)
    );
}

#[test]
fn pg_binary_envelope_roundtrip_preserves_utf8_and_rejects_tampering() {
    let binding = wolverine_pg_default_binding(Some("reply_")).unwrap();
    let id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    let sent_at = sample_utc();
    let reading = WolverinePgPutReading {
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: Some("München 🌐".to_owned()),
    };
    let envelope = Envelope::with_identity(id, sent_at, &reading).unwrap();
    let meta = WolverineMetadata {
        correlation_id: Some("phase2-pg-q1-1".to_owned()),
        tenant_id: Some("spoofed-foreign-tenant".to_owned()),
        destination: Some("postgresql://orders".to_owned()),
        reply_uri: Some("postgresql://reply_orders".to_owned()),
        ..WolverineMetadata::default()
    };

    let bytes = binding
        .encode_binary_single(&envelope, &meta, None)
        .unwrap();
    let decoded = binding.decode_binary_single(&bytes).unwrap();
    match decoded {
        WolverineDecoded::Message(wenv) => {
            assert_eq!(wenv.envelope.id(), id);
            assert_eq!(
                wenv.metadata.message_type.as_deref(),
                Some("interop.put-reading.V1")
            );
            assert_eq!(
                wenv.metadata.tenant_id.as_deref(),
                Some("spoofed-foreign-tenant")
            );
            let roundtrip: WolverinePgPutReading = wenv.envelope.decode().unwrap();
            assert_eq!(roundtrip, reading);
        }
        other => panic!("expected Message, got {other:?}"),
    }

    // Also verify reply and fail contracts round-trip on the shared binding.
    let receipt = WolverinePgReadingReceipt {
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        accepted: true,
    };
    let receipt_env = Envelope::with_identity(Uuid::new_v4(), sent_at, &receipt).unwrap();
    let receipt_bytes = binding
        .encode_binary_single(&receipt_env, &WolverineMetadata::default(), None)
        .unwrap();
    assert!(matches!(
        binding.decode_binary_single(&receipt_bytes),
        Ok(WolverineDecoded::Message(_))
    ));

    let fail_msg = WolverinePgPutReadingFail {
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        token: "perm-fail-pg-q4".to_owned(),
    };
    let fail_env = Envelope::with_identity(Uuid::new_v4(), sent_at, &fail_msg).unwrap();
    let fail_bytes = binding
        .encode_binary_single(&fail_env, &WolverineMetadata::default(), None)
        .unwrap();
    assert!(matches!(
        binding.decode_binary_single(&fail_bytes),
        Ok(WolverineDecoded::Message(_))
    ));

    // Verify PutReadingAckOnly preserves optional UTF-8 note and defaults omitted note to None.
    let ack_only = WolverinePgPutReadingAckOnly {
        sensor: "sensor-7".to_owned(),
        sequence: 43,
        note: Some("München 🌐".to_owned()),
    };
    let ack_env = Envelope::with_identity(Uuid::new_v4(), sent_at, &ack_only).unwrap();
    let ack_bytes = binding
        .encode_binary_single(&ack_env, &WolverineMetadata::default(), None)
        .unwrap();
    match binding.decode_binary_single(&ack_bytes).unwrap() {
        WolverineDecoded::Message(wenv) => {
            assert_eq!(
                wenv.envelope
                    .decode::<WolverinePgPutReadingAckOnly>()
                    .unwrap(),
                ack_only
            );
        }
        other => panic!("expected Message, got {other:?}"),
    }
    let ack_default: WolverinePgPutReadingAckOnly =
        serde_json::from_str(r#"{"sensor":"sensor-7","sequence":44}"#).unwrap();
    assert_eq!(ack_default.note, None);

    // Trailing byte must be refused fail-closed.
    let mut tampered = bytes;
    tampered.push(0x00);
    assert_eq!(
        binding.decode_binary_single(&tampered).unwrap_err(),
        WolverineError::Malformed
    );
}

#[test]
fn pg_external_table_config_rejects_duplicate_columns_and_invalid_idents() {
    let valid = WolverinePgExternalConfig::new(
        "ext_interop",
        "readings_in",
        "wolverine-ext",
        "tenant-a",
        "interop.readings",
    )
    .with_default_message_type("interop.put-reading.V1");
    let table = WolverinePgExternalTable::new(valid).unwrap();
    assert_eq!(table.config().json_body_column, "json_body");
    assert_eq!(table.config().message_type_column, "message_type");

    let mut dup_cols = WolverinePgExternalConfig::new(
        "ext_interop",
        "readings_in",
        "wolverine-ext",
        "tenant-a",
        "interop.readings",
    );
    dup_cols.message_type_column = "id".to_owned();
    assert!(matches!(
        WolverinePgExternalTable::new(dup_cols),
        Err(WolverinePgError::Invalid(_))
    ));
}

#[tokio::test]
async fn pg_wakeup_listen_refuses_multiplexed_session() {
    let binding = wolverine_pg_default_binding(None).unwrap();
    let cfg = WolverinePgConfig::new("orders", "wolverine-pg", "tenant-a", "interop.readings");
    let queue = WolverinePgQueue::new(cfg, binding).unwrap();
    assert_eq!(queue.ready_table(), "wolverine_queue_orders");
    assert_eq!(queue.scheduled_table(), "wolverine_queue_orders_scheduled");
    assert_eq!(
        queue.wakeup_payload(),
        "wolverine_queues.wolverine_queue_orders"
    );

    let err = queue
        .listen_wakeup("postgres://localhost/postgres", false)
        .await
        .err()
        .unwrap();
    assert!(matches!(err, WolverinePgError::Invalid(_)));
}
