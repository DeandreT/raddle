//! Offline unit and contract tests for the opt-in MariaDB 13.1.2 /
//! `Wolverine.MySql` SQL-transport interop adapter (`MDB-Q1..Q3`).
#![cfg(feature = "wolverine-interop")]
#![allow(clippy::unwrap_used)]

use chrono::{DateTime, Timelike, Utc};
use raddle::wire::Envelope;
use raddle_mysql::wolverine_interop::{
    WOLVERINE_MYSQL_ENGINE_TAG, WOLVERINE_MYSQL_LEADER_LOCK_NAME,
    WOLVERINE_MYSQL_MAX_IDENTIFIER_BYTES, WOLVERINE_MYSQL_ORACLE_CREDIT, WolverineMySqlConfig,
    WolverineMySqlError, WolverineMySqlPutReading, WolverineMySqlPutReadingAckOnly,
    WolverineMySqlQueue, WolverineMySqlTables, wolverine_mysql_datetime6_utc,
    wolverine_mysql_default_binding, wolverine_mysql_format_char36_uuid,
    wolverine_mysql_parse_char36_uuid, wolverine_mysql_queue_table_name, wolverine_mysql_queue_uri,
    wolverine_mysql_scheduled_table_name, wolverine_mysql_shorten_identifier,
};
use raddle_serialization::wolverine::{WolverineDecoded, WolverineError, WolverineMetadata};
use uuid::Uuid;

fn sample_utc() -> DateTime<Utc> {
    DateTime::from_timestamp(1_796_826_605, 123_456_700).unwrap()
}

#[test]
fn mysql_config_enforces_distinct_databases_and_mariadb_tags() {
    assert_eq!(WOLVERINE_MYSQL_ENGINE_TAG, "mariadb-13.1.2");
    assert_eq!(WOLVERINE_MYSQL_ORACLE_CREDIT, "none");
    assert_eq!(WOLVERINE_MYSQL_LEADER_LOCK_NAME, "wolverine_9999999");

    let valid =
        WolverineMySqlConfig::new("orders", "wolverine-mdb", "tenant-a", "interop.readings")
            .with_deterministic_ordering(true)
            .with_batch_size(50);
    valid.validate().unwrap();

    let binding = wolverine_mysql_default_binding(Some("reply_")).unwrap();
    let queue = WolverineMySqlQueue::new(valid, binding.clone()).unwrap();
    assert_eq!(queue.ready_table(), "wolverine_queue_orders");
    assert_eq!(queue.scheduled_table(), "wolverine_queue_orders_scheduled");

    // Overlapping storage and raddle databases must be refused.
    let overlap_sr = WolverineMySqlConfig::new("orders", "src", "tenant-a", "interop.readings")
        .with_databases("raddle_app", "wolverine_queues", "raddle_app");
    assert!(matches!(
        overlap_sr.validate(),
        Err(WolverineMySqlError::Invalid(_))
    ));

    // Overlapping transport and storage databases must be refused.
    let overlap_ts = WolverineMySqlConfig::new("orders", "src", "tenant-a", "interop.readings")
        .with_databases("wolverine_app", "wolverine_app", "raddle_app");
    assert!(matches!(
        overlap_ts.validate(),
        Err(WolverineMySqlError::Invalid(_))
    ));

    assert!(matches!(
        WolverineMySqlTables::new("raddle_app", "raddle_app", binding.clone()),
        Err(WolverineMySqlError::Invalid(_))
    ));
    let tables = WolverineMySqlTables::new("wolverine_app", "raddle_app", binding).unwrap();
    assert_eq!(tables.storage_database(), "wolverine_app");
}

#[test]
fn mysql_char36_uuid_contract_distinct_from_raddle_binary16() {
    let id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    let char36 = wolverine_mysql_format_char36_uuid(id);
    assert_eq!(char36.len(), 36);
    assert_eq!(char36, "11111111-2222-4333-8444-555555555555");
    assert_eq!(wolverine_mysql_parse_char36_uuid(&char36).unwrap(), id);

    // Reject compact 32-char hex (not CHAR(36)), braced forms, nil UUID, and garbage.
    assert!(matches!(
        wolverine_mysql_parse_char36_uuid("11111111222243338444555555555555"),
        Err(WolverineMySqlError::MalformedRow("invalid-char36-uuid"))
    ));
    assert!(matches!(
        wolverine_mysql_parse_char36_uuid("{11111111-2222-4333-8444-555555555555}"),
        Err(WolverineMySqlError::MalformedRow("invalid-char36-uuid"))
    ));
    assert!(matches!(
        wolverine_mysql_parse_char36_uuid("00000000-0000-0000-0000-000000000000"),
        Err(WolverineMySqlError::MalformedRow("nil-char36-uuid"))
    ));
    assert!(matches!(
        wolverine_mysql_parse_char36_uuid("not-a-valid-uuid-at-all-123456789012"),
        Err(WolverineMySqlError::MalformedRow("invalid-char36-uuid"))
    ));
}

#[test]
fn mysql_datetime6_utc_rounds_up_submicrosecond_deadlines() {
    // 123_456_700 ns must round up to 123_457_000 ns (123457 us) so deadlines never fire early.
    let rounded = wolverine_mysql_datetime6_utc(sample_utc()).unwrap();
    assert_eq!(rounded.nanosecond(), 123_457_000);

    // Exact microsecond boundary stays unchanged.
    let exact = DateTime::from_timestamp(1_796_826_605, 500_000_000).unwrap();
    assert_eq!(
        wolverine_mysql_datetime6_utc(exact).unwrap().nanosecond(),
        500_000_000
    );
}

#[test]
fn mysql_identifier_shortening_and_uris_match_wolverine_v6_62() {
    assert_eq!(
        wolverine_mysql_queue_table_name("orders").unwrap(),
        "wolverine_queue_orders"
    );
    assert_eq!(
        wolverine_mysql_scheduled_table_name("orders").unwrap(),
        "wolverine_queue_orders_scheduled"
    );

    let long_queue = "q".repeat(60);
    let ready = wolverine_mysql_queue_table_name(&long_queue).unwrap();
    let scheduled = wolverine_mysql_scheduled_table_name(&long_queue).unwrap();
    assert_eq!(ready.len(), WOLVERINE_MYSQL_MAX_IDENTIFIER_BYTES);
    assert_eq!(scheduled.len(), WOLVERINE_MYSQL_MAX_IDENTIFIER_BYTES);
    assert_ne!(ready, scheduled);
    assert_eq!(wolverine_mysql_shorten_identifier("orders"), "orders");

    assert_eq!(
        wolverine_mysql_queue_uri("orders", None)
            .unwrap()
            .to_string(),
        "mysql://orders"
    );
    assert_eq!(
        wolverine_mysql_queue_uri("orders", Some("wolverine_queues"))
            .unwrap()
            .to_string(),
        "mysql://orders/wolverine_queues"
    );

    let binding = wolverine_mysql_default_binding(Some("reply_")).unwrap();
    binding.validate_reply_uri("mysql://reply_orders").unwrap();
    assert_eq!(
        binding.validate_reply_uri("mysql://other_orders"),
        Err(WolverineError::UnallowlistedReplyUri)
    );
}

#[test]
fn mysql_binary_longblob_roundtrip_and_negative_controls() {
    let binding = wolverine_mysql_default_binding(None).unwrap();
    let id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    let reading = WolverineMySqlPutReading {
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: Some("München 🌐".to_owned()),
    };
    let envelope = Envelope::with_identity(id, sample_utc(), &reading).unwrap();
    let meta = WolverineMetadata {
        correlation_id: Some("phase2-mdb-q1-1".to_owned()),
        tenant_id: Some("untrusted-foreign-tenant".to_owned()),
        destination: Some("mysql://orders".to_owned()),
        ..WolverineMetadata::default()
    };

    let longblob = binding
        .encode_binary_single(&envelope, &meta, None)
        .unwrap();
    let decoded = binding.decode_binary_single(&longblob).unwrap();
    match decoded {
        WolverineDecoded::Message(wenv) => {
            assert_eq!(wenv.envelope.id(), id);
            assert_eq!(
                wenv.metadata.message_type.as_deref(),
                Some("interop.put-reading.V1")
            );
            let out: WolverineMySqlPutReading = wenv.envelope.decode().unwrap();
            assert_eq!(out, reading);
        }
        other => panic!("expected Message, got {other:?}"),
    }

    // Verify PutReadingAckOnly preserves optional UTF-8 note and defaults omitted note to None.
    let ack_only = WolverineMySqlPutReadingAckOnly {
        sensor: "sensor-7".to_owned(),
        sequence: 43,
        note: Some("München 🌐".to_owned()),
    };
    let ack_env = Envelope::with_identity(Uuid::new_v4(), sample_utc(), &ack_only).unwrap();
    let ack_bytes = binding
        .encode_binary_single(&ack_env, &WolverineMetadata::default(), None)
        .unwrap();
    match binding.decode_binary_single(&ack_bytes).unwrap() {
        WolverineDecoded::Message(wenv) => {
            assert_eq!(
                wenv.envelope
                    .decode::<WolverineMySqlPutReadingAckOnly>()
                    .unwrap(),
                ack_only
            );
        }
        other => panic!("expected Message, got {other:?}"),
    }
    let ack_default: WolverineMySqlPutReadingAckOnly =
        serde_json::from_str(r#"{"sensor":"sensor-7","sequence":44}"#).unwrap();
    assert_eq!(ack_default.note, None);

    // Truncated LONGBLOB must fail closed.
    assert_eq!(
        binding
            .decode_binary_single(&longblob[..longblob.len() - 3])
            .unwrap_err(),
        WolverineError::Malformed
    );
}
