//! Unit and contract tests for the opt-in PostgreSQL Wolverine
//! SQL-transport and durability-table interop adapter (`PG-Q1..Q4`, `PG-EXT1`).
#![cfg(feature = "wolverine-interop")]
#![allow(clippy::unwrap_used)]

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_postgres::Store;
use raddle_postgres::wolverine_interop::{
    WOLVERINE_PG_ENGINE_TAG, WOLVERINE_PG_MAX_IDENTIFIER_BYTES, WOLVERINE_PG_ORACLE_MYSQL_CREDIT,
    WOLVERINE_PG_WAKEUP_CHANNEL, WolverinePgConfig, WolverinePgError, WolverinePgExternalConfig,
    WolverinePgExternalTable, WolverinePgMalformedPolicy, WolverinePgPutReading,
    WolverinePgPutReadingAckOnly, WolverinePgPutReadingFail, WolverinePgQueue,
    WolverinePgReadingReceipt, WolverinePgTables, wolverine_pg_control_uri,
    wolverine_pg_default_binding, wolverine_pg_queue_table_name, wolverine_pg_queue_uri,
    wolverine_pg_scheduled_table_name, wolverine_pg_shorten_identifier,
    wolverine_pg_wakeup_payload,
};
use raddle_serialization::wolverine::{WolverineDecoded, WolverineError, WolverineMetadata};
use sqlx::PgPool;
use uuid::Uuid;

fn sample_utc() -> DateTime<Utc> {
    DateTime::from_timestamp(1_796_826_605, 123_456_700).unwrap()
}

fn config(name: &str) -> WolverinePgConfig {
    WolverinePgConfig::new(name, "wolverine-pg", "tenant-a", "interop.readings").with_schemas(
        "wolverine_app",
        "wolverine_queues",
        "public",
    )
}

fn paired(config: WolverinePgConfig) -> WolverinePgQueue {
    WolverinePgQueue::new(config, wolverine_pg_default_binding(None).unwrap()).unwrap()
}

fn reading(sequence: u32) -> Envelope {
    Envelope::encode(&WolverinePgPutReading {
        sensor: "sensor-7".to_owned(),
        sequence,
        note: None,
    })
    .unwrap()
}

async fn receive(queue: &WolverinePgQueue, pool: &PgPool) -> Vec<Uuid> {
    let report = queue
        .poll_into_raddle_inbox(
            &Store::new(pool.clone()),
            Utc::now(),
            10,
            WolverinePgMalformedPolicy::RollbackBatch,
        )
        .await
        .unwrap();
    assert_eq!(report.scanned, report.accepted.len());
    for item in &report.accepted {
        assert_eq!(item.row_id, item.envelope.id());
        assert_eq!(item.staged_job_ids.len(), 1);
        let stored: Uuid = sqlx::query_scalar(
            "SELECT message_id FROM raddle_jobs WHERE id=$1 AND tenant='tenant-a'
             AND source='wolverine-pg' AND destination='interop.readings'",
        )
        .bind(item.staged_job_ids[0])
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(stored, item.row_id);
    }
    report.accepted.iter().map(|item| item.row_id).collect()
}

async fn identities(pool: &PgPool, queue: &WolverinePgQueue) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT table_name::text FROM information_schema.columns
         WHERE table_schema='wolverine_queues' AND table_name IN ($1,$2)
           AND column_name='queue_order' AND identity_generation='ALWAYS' ORDER BY table_name",
    )
    .bind(queue.ready_table())
    .bind(queue.scheduled_table())
    .fetch_all(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn paired_fresh_ties_reach_inbox_in_identity_order_with_legacy_senders(pool: PgPool) {
    let queue = paired(config("orders"));
    queue.provision_transport_tables(&pool).await.unwrap();
    let legacy = paired(config("orders").with_deterministic_ordering(false));
    legacy.provision_transport_tables(&pool).await.unwrap();
    assert_eq!(identities(&pool, &queue).await.len(), 2);
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT indexname::text FROM pg_indexes WHERE schemaname='wolverine_queues'
         AND indexname LIKE 'idx_%' ORDER BY indexname",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        indexes,
        [
            "idx_wolverine_queue_orders_scheduled_execution_time",
            "idx_wolverine_queue_orders_scheduled_execution_time_queue_order",
            "idx_wolverine_queue_orders_timestamp",
            "idx_wolverine_queue_orders_timestamp_queue_order",
        ]
    );
    let meta = WolverineMetadata::default();
    let [a, b, c, d] = [1, 2, 3, 4].map(reading);
    for item in [&a, &b] {
        legacy.send(&pool, item, &meta, None).await.unwrap();
    }
    let due = Utc::now() - chrono::TimeDelta::minutes(1);
    for item in [&c, &d] {
        legacy
            .schedule(&pool, item, &meta, due, None)
            .await
            .unwrap();
    }
    // Force equal timestamps and reverse heap order for both physical tables.
    sqlx::raw_sql(
        "UPDATE wolverine_queues.wolverine_queue_orders SET timestamp=now();
         CREATE INDEX reversed_ready ON wolverine_queues.wolverine_queue_orders (queue_order DESC);
         CLUSTER wolverine_queues.wolverine_queue_orders USING reversed_ready;
         CREATE INDEX reversed_due ON wolverine_queues.wolverine_queue_orders_scheduled (queue_order DESC);
         CLUSTER wolverine_queues.wolverine_queue_orders_scheduled USING reversed_due;"
    ).execute(&pool).await.unwrap();
    // The paired application uses a separate pool for its local inbox.
    let inbox = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let reader = queue.clone();
    assert_eq!(receive(&reader, &inbox).await, [a.id(), b.id()]);
    assert_eq!(queue.promote_due_scheduled(&pool, 2).await.unwrap(), 2);
    assert_eq!(receive(&reader, &inbox).await, [c.id(), d.id()]);
    let last = reading(5);
    queue.send(&pool, &last, &meta, None).await.unwrap();
    assert_eq!(receive(&legacy, &inbox).await, [last.id()]);
    assert!(receive(&reader, &inbox).await.is_empty());
    inbox.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn paired_adoption_preserves_populated_tables_until_explicit_migration(pool: PgPool) {
    let old = paired(config("legacy").with_deterministic_ordering(false));
    old.provision_transport_tables(&pool).await.unwrap();
    let meta = WolverineMetadata::default();
    let [a, b] = [1, 2].map(reading);
    old.send(&pool, &a, &meta, None).await.unwrap();
    old.schedule(
        &pool,
        &b,
        &meta,
        Utc::now() - chrono::TimeDelta::minutes(1),
        None,
    )
    .await
    .unwrap();
    let snapshot = || {
        sqlx::query_scalar::<_, String>(
            "SELECT to_jsonb(r)::text AS row_data FROM wolverine_queues.wolverine_queue_legacy r
         UNION ALL SELECT to_jsonb(s)::text FROM wolverine_queues.wolverine_queue_legacy_scheduled s
         UNION ALL SELECT indexdef FROM pg_indexes WHERE schemaname='wolverine_queues'
           AND tablename IN ('wolverine_queue_legacy','wolverine_queue_legacy_scheduled')
         ORDER BY row_data",
        )
        .fetch_all(&pool)
    };
    let before = snapshot().await.unwrap();
    paired(config("fresh"))
        .provision_transport_tables(&pool)
        .await
        .unwrap();
    let reader = paired(config("legacy"));
    reader.provision_transport_tables(&pool).await.unwrap();
    let upgrade = paired(config("legacy").with_deterministic_ordering(true));
    upgrade.provision_transport_tables(&pool).await.unwrap();
    assert!(matches!(
        old.upgrade_transport_ordering(&pool).await,
        Err(WolverinePgError::Invalid(_))
    ));
    assert_eq!(snapshot().await.unwrap(), before);
    assert!(identities(&pool, &reader).await.is_empty());
    upgrade.upgrade_transport_ordering(&pool).await.unwrap();
    assert_eq!(identities(&pool, &upgrade).await.len(), 2);
    assert_eq!(receive(&old, &pool).await, [a.id()]);
    assert_eq!(upgrade.promote_due_scheduled(&pool, 1).await.unwrap(), 1);
    assert_eq!(receive(&upgrade, &pool).await, [b.id()]);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn paired_repair_keeps_either_legacy_partner_and_its_message(pool: PgPool) {
    for (name, drop_ready) in [("keep_due", true), ("keep_ready", false)] {
        let old = paired(config(name).with_deterministic_ordering(false));
        old.provision_transport_tables(&pool).await.unwrap();
        let meta = WolverineMetadata::default();
        let due = Utc::now() - chrono::TimeDelta::minutes(1);
        let kept = reading(1);
        let missing = if drop_ready {
            old.schedule(&pool, &kept, &meta, due, None).await.unwrap();
            old.ready_table()
        } else {
            old.send(&pool, &kept, &meta, None).await.unwrap();
            old.scheduled_table()
        };
        sqlx::query(&format!("DROP TABLE wolverine_queues.{missing}"))
            .execute(&pool)
            .await
            .unwrap();
        let queue = paired(config(name));
        queue.provision_transport_tables(&pool).await.unwrap();
        assert_eq!(identities(&pool, &queue).await, [missing]);
        if !drop_ready {
            assert_eq!(receive(&queue, &pool).await, [kept.id()]);
            queue
                .schedule(&pool, &reading(2), &meta, due, None)
                .await
                .unwrap();
        }
        assert_eq!(queue.promote_due_scheduled(&pool, 1).await.unwrap(), 1);
        let ids = receive(&queue, &pool).await;
        assert_eq!(ids.len(), 1);
        if drop_ready {
            assert_eq!(ids, [kept.id()]);
        }

        // This clone already knows the mixed pair. The explicit upgrade must
        // refresh it for both promotion and receive, without a new binding.
        let reader = queue.clone();
        queue.upgrade_transport_ordering(&pool).await.unwrap();
        assert_eq!(identities(&pool, &queue).await.len(), 2);
        let [first, second] = [3, 4].map(reading);
        for item in [&first, &second] {
            old.schedule(&pool, item, &meta, due, None).await.unwrap();
        }
        let scheduled = queue.scheduled_table();
        let ready = queue.ready_table();
        sqlx::raw_sql(&format!(
            "CREATE INDEX reverse_{name}_due ON wolverine_queues.{scheduled} (queue_order DESC);
             CLUSTER wolverine_queues.{scheduled} USING reverse_{name}_due;"
        ))
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(reader.promote_due_scheduled(&pool, 2).await.unwrap(), 2);
        let promoted: Vec<Uuid> = sqlx::query_scalar(&format!(
            "SELECT id FROM wolverine_queues.{ready} ORDER BY queue_order"
        ))
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(promoted, [first.id(), second.id()]);
        sqlx::raw_sql(&format!(
            "CREATE INDEX reverse_{name}_ready ON wolverine_queues.{ready} (queue_order DESC);
             CLUSTER wolverine_queues.{ready} USING reverse_{name}_ready;"
        ))
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(receive(&reader, &pool).await, [first.id(), second.id()]);
    }
}

#[test]
fn pg_config_preserves_literal_and_exhaustive_pattern() {
    let literal = WolverinePgConfig {
        storage_schema: "wolverine_app".to_owned(),
        transport_schema: "wolverine_queues".to_owned(),
        raddle_schema: "public".to_owned(),
        queue_name: "orders".to_owned(),
        deterministic_ordering: true,
        queue_notifications: true,
        trusted_source: "wolverine-pg".to_owned(),
        trusted_tenant: "tenant-a".to_owned(),
        trusted_destination: "interop.readings".to_owned(),
        batch_size: 50,
    };
    assert_eq!(literal, config("orders"));
    let WolverinePgConfig {
        storage_schema: _,
        transport_schema: _,
        raddle_schema: _,
        queue_name: _,
        deterministic_ordering,
        queue_notifications: _,
        trusted_source: _,
        trusted_tenant: _,
        trusted_destination: _,
        batch_size: _,
    } = literal.with_deterministic_ordering(false);
    assert!(!deterministic_ordering);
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
