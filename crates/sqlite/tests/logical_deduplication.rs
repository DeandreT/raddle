//! Opt-in handler-level logical identity in a reopened SQLite database file.
#![allow(clippy::unwrap_used)]

use std::{path::Path, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{
    Delivery, DeliveryKind, FailureDisposition, LogicalDeduplication, LogicalDeduplicationMode,
    Scope, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const ROUTE: &str = "record-payment";
const KEY: &str = "invoice-José";
const SHIPMENTS: &str = "shipments";
const INVOICES: &str = "invoices";
const WINDOW: Duration = Duration::from_secs(3600);

#[tokio::test]
async fn legacy_claim_upgrade_preserves_keys_and_fences_distinct_envelopes_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("claims.db");
    let path = file.as_path();
    let open = |mode| async move {
        Store::open(path)
            .await
            .unwrap()
            .with_logical_deduplication_mode(mode)
    };
    let now = Utc::now();
    let old = now - TimeDelta::hours(1);
    let live = now + TimeDelta::hours(1);
    for mode in [
        LogicalDeduplicationMode::CompareByHash,
        LogicalDeduplicationMode::CompareByString,
    ] {
        let store = open(mode).await;
        store.enable_logical_deduplication().await.unwrap();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        assert!(
            store
                .reserve_logical_claim("legacy", first, live)
                .await
                .unwrap()
        );
        assert!(
            !store
                .reserve_logical_claim("legacy", first, live)
                .await
                .unwrap()
        );
        assert!(
            !store
                .release_logical_claim("legacy", Some(first))
                .await
                .unwrap()
        );
        store.enable_logical_claim_recovery().await.unwrap();
        store.enable_logical_claim_recovery().await.unwrap();
        store.close().await;

        let left = open(mode).await;
        let right = open(mode).await;
        assert!(left.logical_claim_exists("legacy").await.unwrap());
        assert!(
            !right
                .reserve_logical_claim("legacy", first, live)
                .await
                .unwrap()
        );
        assert!(right.release_logical_claim("legacy", None).await.unwrap());
        let (a, b) = tokio::join!(
            left.reserve_logical_claim(KEY, first, old),
            right.reserve_logical_claim(KEY, second, old)
        );
        let (winner, loser) = match (a.unwrap(), b.unwrap()) {
            (true, false) => (first, second),
            (false, true) => (second, first),
            result => panic!("expected exactly one winning envelope: {result:?}"),
        };
        left.close().await;
        let left = open(mode).await;
        assert!(!left.reserve_logical_claim(KEY, loser, live).await.unwrap());
        assert!(left.reserve_logical_claim(KEY, winner, live).await.unwrap());
        assert_eq!(
            right.delete_expired_logical_claims(now, 1).await.unwrap(),
            0
        );
        assert!(right.logical_claim_exists(KEY).await.unwrap());
        assert!(!right.release_logical_claim(KEY, None).await.unwrap());
        assert!(!right.release_logical_claim(KEY, Some(loser)).await.unwrap());
        let variant = "invoice-jose";
        assert!(
            right
                .reserve_logical_claim(variant, loser, old)
                .await
                .unwrap()
        );
        assert!(
            right
                .release_logical_claim(variant, Some(loser))
                .await
                .unwrap()
        );
        assert!(right.logical_claim_exists(KEY).await.unwrap());
        assert!(left.release_logical_claim(KEY, Some(winner)).await.unwrap());
        assert!(right.reserve_logical_claim(KEY, loser, old).await.unwrap());
        assert_eq!(left.delete_expired_logical_claims(now, 1).await.unwrap(), 1);
        assert!(!left.logical_claim_exists(KEY).await.unwrap());
        left.close().await;
        right.close().await;
    }
}

#[derive(Deserialize, Serialize)]
struct Payment(String);

impl WireMessage for Payment {
    const NAME: &'static str = "test.logical-payment";
    const VERSION: u32 = 1;
}

fn worker(store: &Store, window: Duration) -> Worker {
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(20)).unwrap();
    worker
        .handle_deduplicated::<Payment, _>(ROUTE, Codecs::default(), window, |payment, scope| {
            Box::pin(async move {
                let tenant = scope.tenant().unwrap().to_owned();
                let envelope_id = scope.envelope().unwrap().unwrap().id().to_string();
                sqlx::query("INSERT INTO payment_effects VALUES (?, ?, ?)")
                    .bind(tenant)
                    .bind(envelope_id)
                    .bind(&payment.0)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                if payment.0 == "reject-after-write" {
                    return Err(FailureDisposition::Reject);
                }
                Ok(())
            })
        })
        .unwrap();
    worker
}

async fn send(
    store: &Store,
    worker: &Worker,
    tenant: &str,
    key: Option<&str>,
    data: &str,
    status: &str,
) -> Uuid {
    send_to(store, worker, ROUTE, tenant, key, data, status).await
}

async fn send_to(
    store: &Store,
    worker: &Worker,
    route: &str,
    tenant: &str,
    key: Option<&str>,
    data: &str,
    status: &str,
) -> Uuid {
    let mut envelope = Envelope::encode(&Payment(data.into())).unwrap();
    if let Some(key) = key {
        envelope = envelope
            .with_header("deduplication-id".into(), key.into())
            .unwrap();
    }
    let mut scope = store.begin().await.unwrap();
    let now = Utc::now();
    let jobs = scope
        .stage(
            "fixture",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, route, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    let job = jobs[0];
    assert_eq!(
        store.inspect(tenant, job).await.unwrap().unwrap().status,
        "ready"
    );
    assert!(worker.run_once().await.unwrap());
    assert_eq!(
        store.inspect(tenant, job).await.unwrap().unwrap().status,
        status
    );
    envelope.id()
}

async fn fresh_store(path: &Path, mode: LogicalDeduplicationMode) -> Store {
    let store = Store::open(path)
        .await
        .unwrap()
        .with_logical_deduplication_mode(mode);
    store.migrate().await.unwrap();
    store.enable_logical_deduplication().await.unwrap();
    let mut setup = store.begin().await.unwrap();
    sqlx::query("CREATE TABLE payment_effects (tenant TEXT, envelope_id TEXT, payment TEXT)")
        .execute(setup.connection())
        .await
        .unwrap();
    setup.commit(Utc::now()).await.unwrap();
    store
}

async fn logical_tables(store: &Store) -> Vec<String> {
    let mut scope = store.begin().await.unwrap();
    let rows = sqlx::query_scalar(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name IN
             ('raddle_logical_deduplication', 'raddle_logical_deduplication_hashed')
         ORDER BY name",
    )
    .fetch_all(scope.connection())
    .await
    .unwrap();
    scope.rollback().await.unwrap();
    rows
}

async fn record_chain(chain: &str, payment: Payment, scope: &mut Scope<'static>) {
    let tenant = scope.tenant().unwrap().to_owned();
    let id = scope.envelope().unwrap().unwrap().id().to_string();
    sqlx::query("INSERT INTO payment_effects VALUES (?, ?, ?)")
        .bind(tenant)
        .bind(id)
        .bind(format!("{chain}: {}", payment.0))
        .execute(scope.connection())
        .await
        .unwrap();
}

fn separated_worker(store: &Store) -> Worker {
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(20)).unwrap();
    worker
        .handle_deduplicated::<Payment, _>(
            SHIPMENTS,
            Codecs::default(),
            LogicalDeduplication::for_chain(WINDOW),
            |payment, scope| {
                Box::pin(async move {
                    record_chain(SHIPMENTS, payment, scope).await;
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
        .handle_deduplicated::<Payment, _>(
            INVOICES,
            Codecs::default(),
            LogicalDeduplication::for_chain(WINDOW),
            |payment, scope| {
                Box::pin(async move {
                    record_chain(INVOICES, payment, scope).await;
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
}

#[tokio::test]
async fn separated_chains_keep_their_own_claims_in_either_comparison_mode() {
    use LogicalDeduplicationMode::{CompareByHash, CompareByString};
    for (mode, table) in [
        (CompareByString, "raddle_logical_deduplication"),
        (CompareByHash, "raddle_logical_deduplication_hashed"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("chains.sqlite");
        let store = fresh_store(&path, mode).await;
        assert_eq!(logical_tables(&store).await, [table]);
        let worker = separated_worker(&store);
        let mut first = Vec::new();
        for route in [SHIPMENTS, INVOICES] {
            first.push(
                send_to(
                    &store,
                    &worker,
                    route,
                    "tenant-a",
                    Some(KEY),
                    "first",
                    "completed",
                )
                .await,
            );
        }
        assert_ne!(first[0], first[1]);
        let original_effects = [
            (
                "tenant-a".into(),
                first[0].to_string(),
                "shipments: first".into(),
            ),
            (
                "tenant-a".into(),
                first[1].to_string(),
                "invoices: first".into(),
            ),
        ];
        assert_eq!(effects(&store).await, original_effects);
        store.close().await;

        let store = Store::open(&path)
            .await
            .unwrap()
            .with_logical_deduplication_mode(mode);
        let worker = separated_worker(&store);
        for (index, route) in [SHIPMENTS, INVOICES].into_iter().enumerate() {
            let repeat = send_to(
                &store,
                &worker,
                route,
                "tenant-a",
                Some(KEY),
                "repeat",
                "completed",
            )
            .await;
            assert_ne!(repeat, first[index]);
        }
        send_to(
            &store,
            &worker,
            SHIPMENTS,
            "tenant-b",
            Some(KEY),
            "tenant repeat",
            "completed",
        )
        .await;
        assert_eq!(effects(&store).await, original_effects);
        for (variant, expected_work) in [("invoice-Jose", "accent"), ("invoice-josé", "case")] {
            let distinct = send_to(
                &store,
                &worker,
                SHIPMENTS,
                "tenant-a",
                Some(variant),
                expected_work,
                "completed",
            )
            .await;
            assert_eq!(
                effects(&store).await.last().unwrap(),
                &(
                    "tenant-a".into(),
                    distinct.to_string(),
                    format!("shipments: {expected_work}")
                ),
            );
        }
        assert_eq!(effects(&store).await.len(), 4);
        store.close().await;
        directory.close().unwrap();
    }
}

#[tokio::test]
async fn switching_modes_preserves_each_tables_unscoped_claims() {
    use LogicalDeduplicationMode::{CompareByHash, CompareByString};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("switch.sqlite");
    let hash_store = fresh_store(&path, CompareByHash).await;
    let hash_id = send(
        &hash_store,
        &worker(&hash_store, WINDOW),
        "tenant-a",
        Some(KEY),
        "hash",
        "completed",
    )
    .await;
    hash_store.close().await;

    let string_store = Store::open(&path)
        .await
        .unwrap()
        .with_logical_deduplication_mode(CompareByString);
    string_store.enable_logical_deduplication().await.unwrap();
    assert_eq!(
        logical_tables(&string_store).await,
        [
            "raddle_logical_deduplication",
            "raddle_logical_deduplication_hashed"
        ],
    );
    let string_id = send(
        &string_store,
        &worker(&string_store, WINDOW),
        "tenant-a",
        Some(KEY),
        "string",
        "completed",
    )
    .await;
    let mut probe = string_store.begin().await.unwrap();
    let shape: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT name,type,pk FROM pragma_table_info('raddle_logical_deduplication') ORDER BY cid",
    )
    .fetch_all(probe.connection())
    .await
    .unwrap();
    assert_eq!(
        shape,
        [
            ("logical_id".into(), "TEXT".into(), 1),
            ("expires_at".into(), "INTEGER".into(), 0)
        ]
    );
    let text_key: (String, String) =
        sqlx::query_as("SELECT logical_id,typeof(logical_id) FROM raddle_logical_deduplication")
            .fetch_one(probe.connection())
            .await
            .unwrap();
    assert_eq!(text_key, (KEY.into(), "text".into()));
    let hash_key: Vec<u8> =
        sqlx::query_scalar("SELECT id_hash FROM raddle_logical_deduplication_hashed")
            .fetch_one(probe.connection())
            .await
            .unwrap();
    assert_eq!(hash_key, Sha256::digest(KEY.as_bytes()).to_vec());
    probe.rollback().await.unwrap();
    string_store.close().await;

    for mode in [CompareByHash, CompareByString] {
        let store = Store::open(&path)
            .await
            .unwrap()
            .with_logical_deduplication_mode(mode);
        send(
            &store,
            &worker(&store, WINDOW),
            "tenant-a",
            Some(KEY),
            "repeat",
            "completed",
        )
        .await;
        assert_eq!(
            effects(&store).await,
            [
                ("tenant-a".into(), hash_id.to_string(), "hash".into()),
                ("tenant-a".into(), string_id.to_string(), "string".into())
            ],
        );
        store.close().await;
    }

    let string_store = Store::open(&path)
        .await
        .unwrap()
        .with_logical_deduplication_mode(CompareByString);
    assert_eq!(
        string_store
            .delete_expired_logical_claims(Utc::now() + TimeDelta::hours(2), 1)
            .await
            .unwrap(),
        1
    );
    string_store.close().await;
    let hash_store = Store::open(&path).await.unwrap();
    send(
        &hash_store,
        &worker(&hash_store, WINDOW),
        "tenant-a",
        Some(KEY),
        "hash still held",
        "completed",
    )
    .await;
    assert_eq!(effects(&hash_store).await.len(), 2);
    hash_store.close().await;
    directory.close().unwrap();
}

async fn effects(store: &Store) -> Vec<(String, String, String)> {
    let mut scope = store.begin().await.unwrap();
    let rows =
        sqlx::query_as("SELECT tenant, envelope_id, payment FROM payment_effects ORDER BY rowid")
            .fetch_all(scope.connection())
            .await
            .unwrap();
    scope.rollback().await.unwrap();
    rows
}

#[tokio::test]
async fn ordinary_handler_keeps_physical_admission_without_logical_opt_in() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("ordinary.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(20)).unwrap();
    worker
        .handle::<Payment, _>(ROUTE, Codecs::default(), |payment, scope| {
            Box::pin(async move {
                record_chain(ROUTE, payment, scope).await;
                Ok(())
            })
        })
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    sqlx::query("CREATE TABLE payment_effects (tenant TEXT, envelope_id TEXT, payment TEXT)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();

    let first = send(&store, &worker, "tenant-a", Some(KEY), "first", "completed").await;
    let second = send(
        &store,
        &worker,
        "tenant-a",
        Some(KEY),
        "second",
        "completed",
    )
    .await;
    assert_ne!(first, second);
    assert_eq!(
        effects(&store).await,
        [
            (
                "tenant-a".into(),
                first.to_string(),
                format!("{ROUTE}: first")
            ),
            (
                "tenant-a".into(),
                second.to_string(),
                format!("{ROUTE}: second")
            ),
        ]
    );
    assert!(logical_tables(&store).await.is_empty());
    store.close().await;
    directory.close().unwrap();
}

#[tokio::test]
async fn registered_handler_refuses_retained_logical_id_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("logical.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let mut setup = store.begin().await.unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_schema WHERE name='raddle_logical_deduplication_hashed'",
    )
    .fetch_one(setup.connection())
    .await
    .unwrap();
    assert_eq!(count, 0);
    sqlx::query("CREATE TABLE payment_effects (tenant TEXT, envelope_id TEXT, payment TEXT)")
        .execute(setup.connection())
        .await
        .unwrap();
    setup.commit(Utc::now()).await.unwrap();
    store.enable_logical_deduplication().await.unwrap();
    let first = send(
        &store,
        &worker(&store, Duration::from_micros(1)),
        "tenant-a",
        Some(KEY),
        "first",
        "completed",
    )
    .await;
    store.close().await;

    let store = Store::open(&path).await.unwrap();
    let worker = worker(&store, Duration::from_secs(3600));
    let mut probe = store.begin().await.unwrap();
    let (id, hash, kind, expiry): (String, Vec<u8>, String, i64) = sqlx::query_as(
        "SELECT logical_id,id_hash,typeof(id_hash),expires_at FROM raddle_logical_deduplication_hashed",
    )
    .fetch_one(probe.connection())
    .await
    .unwrap();
    probe.rollback().await.unwrap();
    assert_eq!(id, KEY);
    assert_eq!(kind, "blob");
    assert_eq!(hash, Sha256::digest(KEY.as_bytes()).to_vec());
    let expiry = DateTime::from_timestamp_micros(expiry).unwrap();
    assert!(Utc::now() >= expiry);

    let repeat = send(
        &store,
        &worker,
        "tenant-a",
        Some(KEY),
        "different delivery",
        "completed",
    )
    .await;
    assert_ne!(first, repeat);
    send(
        &store,
        &worker,
        "tenant-b",
        Some(KEY),
        "same store, other tenant",
        "completed",
    )
    .await;
    assert_eq!(
        effects(&store).await,
        [("tenant-a".into(), first.to_string(), "first".into())]
    );

    let accent = send(
        &store,
        &worker,
        "tenant-a",
        Some("invoice-Jose"),
        "accent differs",
        "completed",
    )
    .await;
    let case = send(
        &store,
        &worker,
        "tenant-a",
        Some("invoice-josé"),
        "case differs",
        "completed",
    )
    .await;
    assert_eq!(
        store
            .delete_expired_logical_claims(expiry, 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .delete_expired_logical_claims(expiry, 1)
            .await
            .unwrap(),
        0
    );
    let reclaimed = send(
        &store,
        &worker,
        "tenant-a",
        Some(KEY),
        "after reap",
        "completed",
    )
    .await;
    send(
        &store,
        &worker,
        "tenant-a",
        Some("invoice-Jose"),
        "live after reap",
        "completed",
    )
    .await;

    send(
        &store,
        &worker,
        "tenant-a",
        Some("rollback"),
        "reject-after-write",
        "dead",
    )
    .await;
    let after_reject = send(
        &store,
        &worker,
        "tenant-a",
        Some("rollback"),
        "after rollback",
        "completed",
    )
    .await;
    send(&store, &worker, "tenant-a", None, "no logical key", "dead").await;

    let expected = [
        (first, "first"),
        (accent, "accent differs"),
        (case, "case differs"),
        (reclaimed, "after reap"),
        (after_reject, "after rollback"),
    ]
    .map(|(id, label)| ("tenant-a".into(), id.to_string(), label.to_owned()));
    assert_eq!(effects(&store).await, expected);

    store.close().await;
    directory.close().unwrap();
}
