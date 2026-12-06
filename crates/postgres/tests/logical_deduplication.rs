//! Logical claims through registered workers on independent PostgreSQL sessions.
#![allow(clippy::unwrap_used)]

#[path = "logical_deduplication/worker_recovery.rs"]
mod worker_recovery;

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, HandlerFuture, JobStatus, LogicalDeduplicationMode,
    LogicalDeduplicationScope, RetryPolicy, Scope, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{sync::Notify, time};
use uuid::Uuid;

const KEY: &str = "invoice-José";
const ROUTE: &str = "record-payment";
const SECOND_WORKER: &str = "raddle-logical-second-worker";
const WAIT: Duration = Duration::from_secs(20);

#[derive(Deserialize, Serialize)]
struct Payment(String);

impl WireMessage for Payment {
    const NAME: &'static str = "test.logical-payment";
    const VERSION: u32 = 1;
}

async fn stage(store: &Store, tenant: &str, label: &str, key: Option<&str>) -> (Uuid, Uuid) {
    stage_to(store, tenant, ROUTE, label, key).await
}

async fn stage_to(
    store: &Store,
    tenant: &str,
    route: &str,
    label: &str,
    key: Option<&str>,
) -> (Uuid, Uuid) {
    let mut envelope = Envelope::encode(&Payment(label.into())).unwrap();
    if let Some(key) = key {
        envelope = envelope
            .with_header("deduplication-id".into(), key.into())
            .unwrap();
    }
    let mut scope = store.begin().await.unwrap();
    let now = Utc::now();
    let jobs = scope
        .stage(
            "test",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, route, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    (jobs[0], envelope.id())
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

fn worker(store: &Store, window: Duration, gate: Option<Arc<Gate>>) -> Worker {
    let mut worker = Worker::new(
        store.clone(),
        RetryPolicy::try_new(Duration::from_secs(1), Duration::from_secs(10), WAIT * 3).unwrap(),
    );
    worker
        .handle_deduplicated(ROUTE, Codecs::default(), window, record_effect(gate))
        .unwrap();
    worker
}

fn record_effect(
    gate: Option<Arc<Gate>>,
) -> impl for<'scope> Fn(Payment, &'scope mut Scope<'static>) -> HandlerFuture<'scope> {
    move |payment, scope| {
        let gate = gate.clone();
        Box::pin(async move {
            let envelope = scope.envelope().unwrap().unwrap();
            let tenant = scope.tenant().unwrap().to_owned();
            sqlx::query("INSERT INTO effects VALUES ($1,$2,$3)")
                .bind(&payment.0)
                .bind(envelope.id())
                .bind(tenant)
                .execute(scope.connection())
                .await
                .unwrap();
            if let Some(gate) = gate {
                gate.entered.notify_one();
                gate.release.notified().await;
            }
            if payment.0 == "reject" {
                return Err(HandlerFailure::Reject);
            }
            Ok(())
        })
    }
}

async fn create_effects_table(pool: &PgPool) {
    sqlx::query("CREATE TABLE effects (label text PRIMARY KEY, envelope_id uuid, tenant text)")
        .execute(pool)
        .await
        .unwrap();
}

async fn claim_tables(pool: &PgPool) -> (bool, bool) {
    sqlx::query_as(
        "SELECT to_regclass('raddle_logical_deduplication_hashed') IS NOT NULL,
                to_regclass('raddle_logical_deduplication') IS NOT NULL",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn waits_for_logical_claim(pool: &PgPool, table: &str) {
    time::timeout(WAIT, async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE application_name = $1 AND datname = current_database()
                       AND starts_with(query, $2)
                       AND cardinality(pg_blocking_pids(pid)) > 0
                 )",
            )
            .bind(SECOND_WORKER)
            .bind(format!("INSERT INTO {table} ("))
            .fetch_one(pool)
            .await
            .unwrap();
            if waiting {
                break;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn logical_claims_follow_the_registered_handlers_transaction(pool: PgPool) {
    check_global_claims(pool, LogicalDeduplicationMode::CompareByHash).await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn string_claims_follow_the_registered_handlers_transaction(pool: PgPool) {
    check_global_claims(pool, LogicalDeduplicationMode::CompareByString).await;
}

async fn check_global_claims(pool: PgPool, mode: LogicalDeduplicationMode) {
    let hash_mode = mode == LogicalDeduplicationMode::CompareByHash;
    let claim_table = if hash_mode {
        "raddle_logical_deduplication_hashed"
    } else {
        "raddle_logical_deduplication"
    };
    let store = Store::new(pool.clone()).with_logical_deduplication_mode(mode);
    let second_pool = PgPoolOptions::new()
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .application_name(SECOND_WORKER),
        )
        .await
        .unwrap();
    let second_store = Store::new(second_pool.clone()).with_logical_deduplication_mode(mode);
    let mut ordinary = Worker::new(store.clone(), RetryPolicy::default());
    ordinary
        .handle::<Payment, _>(ROUTE, Codecs::default(), |_, _| Box::pin(async { Ok(()) }))
        .unwrap();
    let (ordinary_job, _) = stage(&store, "a", "ordinary", Some(KEY)).await;
    assert_eq!(ordinary.run_once(1).await.unwrap(), 1);
    assert_eq!(claim_tables(&pool).await, (false, false));
    let old_job = || {
        sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT to_jsonb(j) FROM raddle_jobs j WHERE id=$1",
        )
        .bind(ordinary_job)
        .fetch_one(&pool)
    };
    let before_enrollment = old_job().await.unwrap();

    store.enable_logical_deduplication().await.unwrap();
    // Ordinary migrations still validate their original checksums after enrollment.
    store.migrate().await.unwrap();
    assert_eq!(claim_tables(&pool).await, (hash_mode, !hash_mode));
    if !hash_mode {
        let (column_type, collation): (String, String) = sqlx::query_as(
            "SELECT format_type(a.atttypid, a.atttypmod), c.collname::text
             FROM pg_attribute a JOIN pg_collation c ON c.oid = a.attcollation
             WHERE a.attrelid = 'raddle_logical_deduplication'::regclass AND a.attname='logical_id'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(column_type, "character varying(250)");
        assert_eq!(collation, "default");
    }
    create_effects_table(&pool).await;

    let gate = Arc::new(Gate::default());
    let first = worker(&store, Duration::from_secs(1), Some(Arc::clone(&gate)));
    let second = worker(&second_store, Duration::from_secs(3600), None);
    let (winner_job, winner_id) = stage(&store, "a", "winner", Some(KEY)).await;
    let (repeat_job, repeat_id) = stage(&second_store, "b", "repeat", Some(KEY)).await;
    assert_ne!(winner_id, repeat_id);
    let (first_result, second_result, ()) = tokio::join!(
        first.run_once(1),
        async {
            time::timeout(WAIT, gate.entered.notified()).await.unwrap();
            second.run_once(1).await
        },
        async {
            waits_for_logical_claim(&pool, claim_table).await;
            let effects: i64 = sqlx::query_scalar("SELECT count(*) FROM effects")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(effects, 0, "the winner has not committed its effect");
            gate.release.notify_one();
        }
    );
    assert_eq!(first_result.unwrap(), 1);
    assert_eq!(second_result.unwrap(), 1);

    let (accent_job, accent_id) = stage(&store, "a", "accent", Some("invoice-Jose")).await;
    let (case_job, case_id) = stage(&store, "a", "case", Some("invoice-josé")).await;
    assert_eq!(second.run_once(2).await.unwrap(), 2);
    let (rejected_job, _) = stage(&store, "a", "reject", Some("retry-key")).await;
    assert_eq!(second.run_once(1).await.unwrap(), 1);
    assert_eq!(
        store
            .inspect("a", rejected_job)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    let retained: bool = sqlx::query_scalar(&format!(
        "SELECT EXISTS (SELECT 1 FROM {claim_table} WHERE logical_id=$1)"
    ))
    .bind("retry-key")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!retained);
    let (recovered_job, recovered_id) = stage(&store, "a", "recovered", Some("retry-key")).await;
    assert_eq!(second.run_once(1).await.unwrap(), 1);
    let (missing_job, _) = stage(&store, "a", "missing", None).await;
    assert_eq!(second.run_once(1).await.unwrap(), 1);
    assert_eq!(
        store
            .inspect("a", missing_job)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    if !hash_mode {
        let overlong = "a".repeat(251);
        let (overlong_job, _) = stage(&store, "a", "overlong", Some(&overlong)).await;
        assert_eq!(second.run_once(1).await.unwrap(), 1);
        assert_eq!(
            store
                .inspect("a", overlong_job)
                .await
                .unwrap()
                .unwrap()
                .status,
            JobStatus::Dead
        );
    }

    for (tenant, job) in [
        ("a", ordinary_job),
        ("a", winner_job),
        ("b", repeat_job),
        ("a", accent_job),
        ("a", case_job),
        ("a", recovered_job),
    ] {
        let job = store.inspect(tenant, job).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Completed, 1));
    }
    let rows: Vec<(String, Uuid, String)> =
        sqlx::query_as("SELECT label,envelope_id,tenant FROM effects ORDER BY label")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        rows,
        [
            ("accent".into(), accent_id, "a".into()),
            ("case".into(), case_id, "a".into()),
            ("recovered".into(), recovered_id, "a".into()),
            ("winner".into(), winner_id, "a".into()),
        ]
    );
    let expires: DateTime<Utc> = if hash_mode {
        let (id, expires): (String, DateTime<Utc>) = sqlx::query_as(
            "SELECT logical_id,expires_at FROM raddle_logical_deduplication_hashed WHERE id_hash=$1",
        )
        .bind(&Sha256::digest(KEY.as_bytes())[..])
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(id, KEY);
        expires
    } else {
        sqlx::query_scalar(
            "SELECT expires_at FROM raddle_logical_deduplication WHERE chain='' AND logical_id=$1",
        )
        .bind(KEY)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    assert_eq!(
        store
            .delete_expired_logical_claims(expires, 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .delete_expired_logical_claims(expires, 1)
            .await
            .unwrap(),
        0
    );
    let (after_cleanup, _) = stage(&store, "a", "after-cleanup", Some(KEY)).await;
    assert_eq!(second.run_once(1).await.unwrap(), 1);
    assert_eq!(
        store
            .inspect("a", after_cleanup)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM effects WHERE label='after-cleanup')"
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    );
    assert_eq!(old_job().await.unwrap(), before_enrollment);
    second_pool.close().await;
    eprintln!(
        "{mode:?}: separate PostgreSQL sessions contended on one claim; both jobs completed with one committed effect; case/accent controls, reject rollback, and explicit cleanup passed"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn separate_chains_claim_independently_in_both_modes(pool: PgPool) {
    const OTHER_ROUTE: &str = "reconcile-payment";
    let window = Duration::from_secs(3600);
    create_effects_table(&pool).await;
    for (mode, labels) in [
        (
            LogicalDeduplicationMode::CompareByHash,
            ["hash first", "hash repeat", "hash other", "hash global"],
        ),
        (
            LogicalDeduplicationMode::CompareByString,
            [
                "string first",
                "string repeat",
                "string other",
                "string global",
            ],
        ),
    ] {
        let store = Store::new(pool.clone()).with_logical_deduplication_mode(mode);
        store.enable_logical_deduplication().await.unwrap();
        let mut chain_a = Worker::new(store.clone(), RetryPolicy::default());
        let mut chain_b = Worker::new(store.clone(), RetryPolicy::default());
        for (worker, route) in [(&mut chain_a, ROUTE), (&mut chain_b, OTHER_ROUTE)] {
            worker
                .handle_deduplicated_in_scope(
                    route,
                    Codecs::default(),
                    window,
                    LogicalDeduplicationScope::HandlerChain,
                    record_effect(None),
                )
                .unwrap();
        }
        let [first, repeat, other, global] = labels;
        let (first_job, first_id) = stage_to(&store, "a", ROUTE, first, Some(KEY)).await;
        assert_eq!(chain_a.run_once(1).await.unwrap(), 1);
        let (repeat_job, repeat_id) = stage_to(&store, "b", ROUTE, repeat, Some(KEY)).await;
        let (other_job, other_id) = stage_to(&store, "a", OTHER_ROUTE, other, Some(KEY)).await;
        assert_ne!(first_id, repeat_id);
        assert_eq!(chain_a.run_once(1).await.unwrap(), 1);
        assert_eq!(chain_b.run_once(1).await.unwrap(), 1);
        let (global_job, global_id) = stage(&store, "a", global, Some(KEY)).await;
        assert_eq!(worker(&store, window, None).run_once(1).await.unwrap(), 1);
        for (tenant, job) in [
            ("a", first_job),
            ("b", repeat_job),
            ("a", other_job),
            ("a", global_job),
        ] {
            assert_eq!(
                store.inspect(tenant, job).await.unwrap().unwrap().status,
                JobStatus::Completed
            );
        }
        let effects: Vec<Uuid> = sqlx::query_scalar(
            "SELECT envelope_id FROM effects WHERE label = ANY($1) ORDER BY label",
        )
        .bind(&labels[..])
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(effects, [first_id, global_id, other_id]);
        eprintln!(
            "{mode:?}: both chains and the global registration committed independently; same-chain cross-tenant repeat completed without an effect"
        );
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn changing_comparison_preserves_but_does_not_share_claims(pool: PgPool) {
    let window = Duration::from_secs(3600);
    let hash = Store::new(pool.clone());
    let string = Store::new(pool.clone())
        .with_logical_deduplication_mode(LogicalDeduplicationMode::CompareByString);
    create_effects_table(&pool).await;
    hash.enable_logical_deduplication().await.unwrap();
    stage(&hash, "a", "hash-original", Some(KEY)).await;
    assert_eq!(worker(&hash, window, None).run_once(1).await.unwrap(), 1);
    let hash_row = || {
        sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT to_jsonb(h) FROM raddle_logical_deduplication_hashed h WHERE id_hash=$1",
        )
        .bind(Sha256::digest(KEY.as_bytes()).to_vec())
        .fetch_one(&pool)
    };
    let before_switch = hash_row().await.unwrap();

    string.enable_logical_deduplication().await.unwrap();
    assert_eq!(claim_tables(&pool).await, (true, true));
    let (string_job, string_id) = stage(&string, "a", "string-first", Some(KEY)).await;
    assert_eq!(worker(&string, window, None).run_once(1).await.unwrap(), 1);
    assert_eq!(hash_row().await.unwrap(), before_switch);

    hash.enable_logical_deduplication().await.unwrap();
    let (hash_job, _) = stage(&hash, "a", "hash-return", Some(KEY)).await;
    assert_eq!(worker(&hash, window, None).run_once(1).await.unwrap(), 1);
    assert_eq!(hash_row().await.unwrap(), before_switch);

    let (string_repeat, _) = stage(&string, "a", "string-return", Some(KEY)).await;
    assert_eq!(worker(&string, window, None).run_once(1).await.unwrap(), 1);
    for job in [string_job, hash_job, string_repeat] {
        assert_eq!(
            hash.inspect("a", job).await.unwrap().unwrap().status,
            JobStatus::Completed
        );
    }
    let effects: Vec<String> = sqlx::query_scalar("SELECT label FROM effects ORDER BY label")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, ["hash-original", "string-first"]);
    assert_eq!(
        sqlx::query_scalar::<_, Uuid>("SELECT envelope_id FROM effects WHERE label='string-first'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        string_id
    );
    eprintln!(
        "hash row unchanged across switch; same ID ran in string mode; returning to each mode suppressed its retained repeat"
    );
}
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a disposable PostgreSQL fixture"]
async fn store_claims_recover_exact_envelope_after_explicit_legacy_upgrade(pool: PgPool) {
    use raddle_postgres::LogicalDeduplicationMode::{CompareByHash, CompareByString};

    for (mode, other_table) in [
        (CompareByHash, "raddle_logical_deduplication"),
        (CompareByString, "raddle_logical_deduplication_hashed"),
    ] {
        let store = Store::new(pool.clone()).with_logical_deduplication_mode(mode);
        store.enable_logical_deduplication().await.unwrap();
        let owner = Uuid::new_v4();
        let competitor = Uuid::new_v4();
        let now = Utc::now();
        let early = now - chrono::TimeDelta::hours(1);
        let later = now + chrono::TimeDelta::hours(1);
        assert!(!store.logical_claim_exists("legacy").await.unwrap());
        assert!(
            store
                .reserve_logical_claim("legacy", owner, later)
                .await
                .unwrap()
        );
        assert!(
            !store
                .reserve_logical_claim("legacy", owner, later)
                .await
                .unwrap()
        );
        assert!(
            !store
                .release_logical_claim("legacy", Some(owner))
                .await
                .unwrap()
        );

        store.enable_logical_claim_recovery().await.unwrap();
        store.enable_logical_claim_recovery().await.unwrap();
        let registered: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_attribute
             WHERE attrelid=pg_catalog.to_regclass($1) AND attname='envelope_id' AND NOT attisdropped)",
        ).bind(other_table).fetch_one(&pool).await.unwrap();
        assert_eq!(registered, mode == CompareByString);
        let fresh = Store::new(pool.clone()).with_logical_deduplication_mode(mode);
        assert!(fresh.logical_claim_exists("legacy").await.unwrap());
        assert!(
            !fresh
                .reserve_logical_claim("legacy", owner, later)
                .await
                .unwrap()
        );
        assert!(fresh.release_logical_claim("legacy", None).await.unwrap());

        let (a, b) = tokio::join!(
            fresh.reserve_logical_claim("José", owner, early),
            fresh.reserve_logical_claim("José", competitor, early)
        );
        let (winner, loser) = match (a.unwrap(), b.unwrap()) {
            (true, false) => (owner, competitor),
            (false, true) => (competitor, owner),
            outcome => panic!("expected one claim owner: {outcome:?}"),
        };
        assert!(
            fresh
                .reserve_logical_claim("José", winner, later)
                .await
                .unwrap()
        );
        assert!(
            !fresh
                .reserve_logical_claim("José", loser, later)
                .await
                .unwrap()
        );
        assert!(!fresh.release_logical_claim("José", None).await.unwrap());
        assert!(
            !fresh
                .release_logical_claim("José", Some(loser))
                .await
                .unwrap()
        );
        assert_eq!(
            fresh.delete_expired_logical_claims(now, 4).await.unwrap(),
            0
        );
        assert!(fresh.logical_claim_exists("José").await.unwrap());
        assert!(
            fresh
                .reserve_logical_claim("jose", loser, early)
                .await
                .unwrap()
        );
        assert!(
            fresh
                .release_logical_claim("jose", Some(loser))
                .await
                .unwrap()
        );
        assert!(fresh.logical_claim_exists("José").await.unwrap());
        assert!(
            fresh
                .release_logical_claim("José", Some(winner))
                .await
                .unwrap()
        );
        assert!(
            fresh
                .reserve_logical_claim("José", loser, early)
                .await
                .unwrap()
        );
        assert_eq!(
            fresh.delete_expired_logical_claims(now, 4).await.unwrap(),
            1
        );
        assert!(!fresh.logical_claim_exists("José").await.unwrap());
    }
}
