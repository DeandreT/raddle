//! Native equivalent of the V6.62.0 scheduled promotion contracts.
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterOptions, LEADER_AGENT};
use raddle_postgres::{
    AttemptDue, Delivery, DeliveryKind, Error, HandlerFailure, JobStatus,
    PREVIOUS_ATTEMPT_ACTIVITY_ID, RetryPolicy, ScheduledMessageQuery, Store, Worker,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

const SOURCE: &str = "scheduled-integration";
const LEASE: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize)]
struct Message(u32);

impl WireMessage for Message {
    const NAME: &'static str = "test.scheduled-promotion";
    const VERSION: u32 = 1;
}

fn envelope() -> Envelope {
    Envelope::encode(&Message(42))
        .unwrap()
        .correlated(Uuid::new_v4(), Uuid::new_v4())
        .unwrap()
        .with_header("saga-id".into(), "order-42".into())
        .unwrap()
        .with_header("tenant".into(), "not-authoritative".into())
        .unwrap()
}

fn local(destination: &str, due: DateTime<Utc>) -> Delivery {
    Delivery::new(DeliveryKind::Local, destination, due)
}

async fn book(store: &Store, tenant: &str, wire: &Envelope, deliveries: &[Delivery]) -> Vec<Uuid> {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage_scheduled(SOURCE, tenant, wire, deliveries)
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    ids
}

async fn row(pool: &PgPool, id: Uuid) -> Value {
    sqlx::query_scalar("SELECT to_jsonb(j) FROM raddle_jobs j WHERE id=$1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

fn custody(mut record: Value) -> Value {
    let record_object = record.as_object_mut().unwrap();
    for field in [
        "status",
        "owner",
        "lease_until",
        "generation",
        "attempts",
        "available_at",
        "completed_at",
        "last_error",
    ] {
        record_object.remove(field);
    }
    record
}

async fn wait_until(due: DateTime<Utc>) {
    // Observe the real time gate without changing any persisted due timestamp.
    let wait = (due - Utc::now()).to_std().unwrap_or_default();
    tokio::time::sleep(wait + Duration::from_millis(10)).await;
}

async fn prepare_effects(pool: &PgPool) {
    sqlx::query(
        "CREATE TABLE applied_attempt(
            job_id uuid PRIMARY KEY, message_id uuid NOT NULL, destination text NOT NULL,
            generation bigint NOT NULL, amount bigint NOT NULL)",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn apply_order(connection: &mut sqlx::PgConnection, id: Uuid, amount: u32) {
    let inserted = sqlx::query(
        "INSERT INTO applied_attempt
         SELECT id,message_id,destination,generation,$2 FROM raddle_jobs
         WHERE id=$1 AND source=$3 AND tenant='shop' AND status='active' AND owner IS NOT NULL",
    )
    .bind(id)
    .bind(i64::from(amount))
    .bind(SOURCE)
    .execute(connection)
    .await
    .unwrap();
    assert_eq!(inserted.rows_affected(), 1);
}

async fn effects(pool: &PgPool) -> Vec<(Uuid, Uuid, String, i64, i64)> {
    sqlx::query_as(
        "SELECT job_id,message_id,destination,generation,amount FROM applied_attempt ORDER BY destination",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn booked_and_released_attempts_reach_handlers_without_rewriting_the_original(pool: PgPool) {
    const ACTIVITY: i64 = 20261212020000;
    let mut predecessor = sqlx::migrate!();
    predecessor.migrations = std::borrow::Cow::Owned(
        predecessor
            .iter()
            .filter(|m| m.version < ACTIVITY)
            .cloned()
            .collect(),
    );
    predecessor.run(&pool).await.unwrap();
    let options = ClusterOptions::new(
        "attempt-upgrade",
        &["worker"],
        vec![AgentSpec::leader("worker").unwrap()],
    )
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let member = cluster.register("owner", &["worker"]).await.unwrap();
    let leader = cluster.acquire_leadership(&member).await.unwrap().unwrap();
    let authority = || {
        sqlx::query_scalar::<_, Value>(
            "SELECT to_jsonb(a) FROM raddle_cluster_agent_authority a
         WHERE namespace='attempt-upgrade' AND name=$1 AND owner=$2",
        )
        .bind(LEADER_AGENT)
        .bind(member.instance())
        .fetch_one(&pool)
    };
    let fence = authority().await.unwrap();
    let store = Store::new(pool.clone());
    let wire = envelope();
    let at = Utc::now();
    // The predecessor has no ordered-copy quota columns. These are ordinary
    // deliveries: the legacy digest has no scheduled-booking suffix.
    use sha2::{Digest, Sha256};
    let bytes = wire.to_vec().unwrap();
    let mut legacy = Sha256::new();
    legacy.update(&bytes);
    legacy.update(serde_json::to_vec(&(at, (), (), 5)).unwrap());
    let fingerprint = legacy.finalize().to_vec();
    let mut scope = store.begin().await.unwrap();
    let deliveries = ["retry", "schedule", "neighbor"].map(|name| local(name, at));
    let mut ids = Vec::new();
    for delivery in &deliveries {
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO raddle_jobs
             (id,source,tenant,destination,kind,message_id,envelope,fingerprint,available_at,max_attempts)
             VALUES ($1,$2,'shop',$3,'local',$4,$5,$6,$7,5)",
        )
        .bind(id)
        .bind(SOURCE)
        .bind(&delivery.destination)
        .bind(wire.id())
        .bind(&bytes)
        .bind(&fingerprint)
        .bind(at)
        .execute(scope.connection())
        .await
        .unwrap();
        ids.push(id);
    }
    scope.commit(at).await.unwrap();
    let mut held = Vec::new();
    for address in ["retry", "schedule"] {
        held.push(
            store
                .claim_for(DeliveryKind::Local, address, 1, LEASE, Utc::now())
                .await
                .unwrap()
                .remove(0),
        );
    }
    // Exercise the upgrade with live claims and an independent ready sibling.
    let journal = "SELECT version,checksum FROM _sqlx_migrations WHERE success ORDER BY version";
    let mut expected: Vec<(i64, Vec<u8>)> = sqlx::query_as(journal).fetch_all(&pool).await.unwrap();
    assert_eq!(
        expected,
        predecessor
            .iter()
            .filter(|m| m.migration_type.is_up_migration())
            .map(|m| (m.version, m.checksum.to_vec()))
            .collect::<Vec<_>>()
    );
    assert!(expected.iter().any(|(v, _)| *v == 20261212010000));
    let before: Vec<Value> =
        sqlx::query_scalar("SELECT to_jsonb(j) FROM raddle_jobs j ORDER BY sequence")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(before.len(), 3);
    assert_eq!(ids.len(), before.len());
    store.migrate().await.unwrap();
    expected.extend(
        Store::migration_catalog()
            .iter()
            .filter(|m| m.version >= ACTIVITY && m.migration_type.is_up_migration())
            .map(|m| (m.version, m.checksum.to_vec())),
    );
    let applied: Vec<(i64, Vec<u8>)> = sqlx::query_as(journal).fetch_all(&pool).await.unwrap();
    assert_eq!(applied, expected);
    assert!(applied.iter().any(|(v, _)| *v == ACTIVITY));
    assert_eq!(authority().await.unwrap(), fence);
    Cluster::connect(pool.clone(), options)
        .await
        .unwrap()
        .renew(&leader)
        .await
        .unwrap();
    for (id, original) in ids.iter().zip(before) {
        let mut upgraded = row(&pool, *id).await;
        let fields = upgraded.as_object_mut().unwrap();
        assert_eq!(
            fields.remove("previous_attempt_activity_id"),
            Some(Value::Null)
        );
        assert_eq!(fields.remove("activity_generation"), Some(Value::Null));
        assert_eq!(fields.remove("unknown_json"), Some(Value::Null));
        assert_eq!(fields.remove("scheduled_group"), Some(Value::Null));
        assert_eq!(fields.remove("ordered_sequence"), Some(Value::Null));
        assert_eq!(fields.remove("ordered_position"), Some(Value::Null));
        assert_eq!(fields.remove("ordered_handler"), Some(Value::Null));
        assert_eq!(fields.remove("ordered_copies"), Some(Value::Null));
        assert_eq!(upgraded, original);
    }
    let mut replay = store.begin().await.unwrap();
    assert_eq!(
        replay
            .stage(SOURCE, "shop", &wire, &deliveries)
            .await
            .unwrap(),
        ids
    );
    replay.commit(Utc::now()).await.unwrap();
    let untouched = row(&pool, ids[2]).await;
    prepare_effects(&pool).await;
    let due = Utc::now() + TimeDelta::seconds(3);
    let booking = local("insert", due);
    let inserted = store
        .book_inbox_attempt(SOURCE, "shop", &wire, &booking, "00-insert")
        .await
        .unwrap();
    let delay = Duration::from_secs(3);
    let policy = RetryPolicy::try_new(delay, delay, Duration::from_secs(1)).unwrap();
    store
        .reschedule_inbox_attempt(&held[0], AttemptDue::Retry(policy), "00-retry")
        .await
        .unwrap();
    store
        .reschedule_inbox_attempt(&held[1], AttemptDue::At(due), "00-schedule")
        .await
        .unwrap();
    let mut last_due = due;
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    let calls = Arc::new(Mutex::new(Vec::new()));
    for (address, id, activity, attempts) in [
        ("insert", inserted, "00-insert", 0),
        ("retry", ids[0], "00-retry", 1),
        ("schedule", ids[1], "00-schedule", 1),
    ] {
        let booked = row(&pool, id).await;
        assert_eq!(booked["status"], "ready");
        assert_eq!(booked["attempts"], attempts);
        assert_eq!(booked["previous_attempt_activity_id"], activity);
        assert!(booked["owner"].is_null() && booked["lease_until"].is_null());
        let available: DateTime<Utc> =
            sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id=$1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(available >= due - TimeDelta::microseconds(1));
        last_due = last_due.max(available);
        let original = wire.clone();
        let recorded = calls.clone();
        worker
            .handle::<Message, _>(address, Codecs::default(), move |message, scope| {
                let expected = original.clone();
                let recorded = recorded.clone();
                Box::pin(async move {
                    assert_eq!(message.0, 42);
                    assert_eq!(scope.tenant(), Some("shop"));
                    assert_eq!(
                        scope.envelope().unwrap().unwrap().to_vec().unwrap(),
                        expected.to_vec().unwrap()
                    );
                    let actual = scope.attempt_envelope().await.unwrap().unwrap();
                    let enriched = expected
                        .with_header(PREVIOUS_ATTEMPT_ACTIVITY_ID.into(), activity.into())
                        .unwrap();
                    assert_eq!(actual.to_vec().unwrap(), enriched.to_vec().unwrap());
                    apply_order(scope.connection(), id, message.0).await;
                    recorded.lock().unwrap().push(address);
                    Ok(())
                })
            })
            .unwrap();
    }
    assert_eq!(worker.run_once(3).await.unwrap(), 0);
    assert!(effects(&pool).await.is_empty());
    wait_until(last_due).await;
    // A due booking still needs promotion. Released claims are already inbox work.
    assert_eq!(
        store.ready_inbox("shop", "insert", 1).await.unwrap().total,
        0
    );
    for (address, id) in [("retry", ids[0]), ("schedule", ids[1])] {
        assert_eq!(
            store.ready_inbox("shop", address, 1).await.unwrap().ids,
            [id]
        );
    }
    assert_eq!(worker.run_once(3).await.unwrap(), 3);
    let mut observed = calls.lock().unwrap().clone();
    observed.sort_unstable();
    assert_eq!(observed, ["insert", "retry", "schedule"]);
    assert_eq!(
        effects(&pool).await,
        [
            (inserted, wire.id(), "insert".into(), 1, 42),
            (ids[0], wire.id(), "retry".into(), 2, 42),
            (ids[1], wire.id(), "schedule".into(), 2, 42),
        ]
    );
    for (id, attempts) in [(inserted, 1), (ids[0], 2), (ids[1], 2)] {
        let completed = row(&pool, id).await;
        assert_eq!(completed["status"], "completed");
        assert_eq!(completed["attempts"], attempts);
        let bytes: Vec<u8> = sqlx::query_scalar("SELECT envelope FROM raddle_jobs WHERE id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(bytes, wire.to_vec().unwrap());
    }
    let terminal = row(&pool, ids[0]).await;
    assert!(matches!(
        store
            .reschedule_inbox_attempt(
                &held[0],
                AttemptDue::At(Utc::now() + TimeDelta::hours(1)),
                "late"
            )
            .await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        store
            .book_inbox_attempt(
                SOURCE,
                "shop",
                &wire,
                &local("retry", Utc::now() + TimeDelta::hours(1)),
                "late"
            )
            .await,
        Err(Error::IdentityConflict)
    ));
    assert_eq!(row(&pool, ids[0]).await, terminal);
    assert_eq!(row(&pool, ids[2]).await, untouched);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn reclaimed_retry_does_not_promote_an_original_header_to_attempt_activity(pool: PgPool) {
    let store = Store::new(pool.clone());
    prepare_effects(&pool).await;
    let wire = envelope()
        .with_header(PREVIOUS_ATTEMPT_ACTIVITY_ID.into(), "producer".into())
        .unwrap();
    let due = Utc::now() + TimeDelta::seconds(1);
    let id = store
        .book_inbox_attempt(SOURCE, "shop", &wire, &local("work", due), "booked")
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    let original = wire.to_vec().unwrap();
    worker
        .handle::<Message, _>("work", Codecs::default(), move |message, scope| {
            let original = original.clone();
            Box::pin(async move {
                assert_eq!(
                    scope.envelope().unwrap().unwrap().to_vec().unwrap(),
                    original
                );
                let generation: i64 =
                    sqlx::query_scalar("SELECT generation FROM raddle_jobs WHERE id=$1")
                        .bind(id)
                        .fetch_one(scope.connection())
                        .await
                        .unwrap();
                let view = scope.attempt_envelope().await.unwrap();
                // The first insert must roll back before the same job can commit again.
                apply_order(scope.connection(), id, message.0).await;
                if generation == 1 {
                    assert_eq!(
                        view.unwrap().headers()[PREVIOUS_ATTEMPT_ACTIVITY_ID],
                        "booked"
                    );
                    return Err(HandlerFailure::Retry);
                }
                assert_eq!(generation, 3);
                assert!(view.is_none());
                Ok(())
            })
        })
        .unwrap();
    wait_until(due).await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert!(effects(&pool).await.is_empty());
    let retry_at: DateTime<Utc> = sqlx::query_scalar(
        "SELECT available_at FROM raddle_jobs WHERE id=$1 AND status='ready' AND attempts=1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    wait_until(retry_at).await;
    let lost = store
        .claim_for(
            DeliveryKind::Local,
            "work",
            1,
            Duration::from_secs(1),
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0].id(), id);
    drop(lost);
    let deadline: DateTime<Utc> = sqlx::query_scalar(
        "SELECT lease_until FROM raddle_jobs WHERE id=$1 AND status='active' AND generation=2",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    wait_until(deadline).await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(
        effects(&pool).await,
        [(id, wire.id(), "work".into(), 3, 42)]
    );
    let bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT envelope FROM raddle_jobs WHERE id=$1 AND status='completed' AND attempts=3",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(bytes, wire.to_vec().unwrap());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn rejected_attempt_writes_preserve_the_live_owner_and_roll_back_new_custody(pool: PgPool) {
    let store = Store::new(pool.clone());
    let wire = envelope();
    let at = Utc::now() - TimeDelta::minutes(1);
    let mut scope = store.begin().await.unwrap();
    let id = scope
        .stage(SOURCE, "shop", &wire, &[local("work", at)])
        .await
        .unwrap()[0];
    scope.commit(at).await.unwrap();
    let stale = store
        .claim_for(DeliveryKind::Local, "work", 1, LEASE, at)
        .await
        .unwrap()
        .remove(0);
    let live = store
        .claim_for(DeliveryKind::Local, "work", 1, LEASE, Utc::now())
        .await
        .unwrap()
        .remove(0);
    let active = row(&pool, id).await;
    let due = Utc::now() + TimeDelta::minutes(1);
    assert!(matches!(
        store
            .reschedule_inbox_attempt(&stale, AttemptDue::At(due), "stale")
            .await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        store
            .reschedule_inbox_attempt(&live, AttemptDue::At(at), "past")
            .await,
        Err(Error::Invalid(_))
    ));
    // Inject a storage refusal after the ordinary staging insert, not a mock failure.
    sqlx::query("ALTER TABLE raddle_jobs ADD CONSTRAINT refuse_activity CHECK (previous_attempt_activity_id <> 'refused')")
        .execute(&pool).await.unwrap();
    assert!(matches!(
        store
            .book_inbox_attempt(SOURCE, "shop", &wire, &local("new", due), "refused")
            .await,
        Err(Error::Database(_))
    ));
    assert!(matches!(
        store
            .reschedule_inbox_attempt(&live, AttemptDue::At(due), "refused")
            .await,
        Err(Error::Database(_))
    ));
    assert_eq!(row(&pool, id).await, active);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    store
        .reschedule_inbox_attempt(&live, AttemptDue::At(due), "accepted")
        .await
        .unwrap();
    assert_eq!(
        row(&pool, id).await["previous_attempt_activity_id"],
        "accepted"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn first_due_claim_preserves_origin_and_leaves_same_id_siblings_untouched(pool: PgPool) {
    let store = Store::new(pool.clone());
    sqlx::query("CREATE SCHEMA alternate_store")
        .execute(&pool)
        .await
        .unwrap();
    let other_pool = PgPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET search_path TO alternate_store")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let alternate = Store::new(other_pool.clone());
    alternate.migrate().await.unwrap();
    let wire = envelope();
    let foreign = book(
        &alternate,
        "shop",
        &wire,
        &[local("due", Utc::now() + TimeDelta::minutes(10))],
    )
    .await[0];
    let foreign_before = row(&other_pool, foreign).await;
    let origin_schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&pool)
        .await
        .unwrap();

    let mut scope = store.begin().await.unwrap();
    let ordinary = scope
        .stage(SOURCE, "shop", &wire, &[local("ordinary", Utc::now())])
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    let ordinary_claim = store
        .claim_for(DeliveryKind::Local, "ordinary", 1, LEASE, Utc::now())
        .await
        .unwrap()
        .pop()
        .unwrap();
    let ordinary_before = row(&pool, ordinary).await;
    assert_eq!(ordinary_before["status"], "active");
    assert!(ordinary_before["owner"].is_string());

    let due = DateTime::from_timestamp(Utc::now().timestamp() + 5, 0).unwrap();
    let booked = book(
        &store,
        "shop",
        &wire,
        &[
            local("due", due),
            local("later", due + TimeDelta::minutes(10)),
        ],
    )
    .await;
    let first = booked[0];
    let sibling = booked[1];
    let before = row(&pool, first).await;
    let sibling_before = row(&pool, sibling).await;
    assert_eq!(before["status"], "ready");
    assert_eq!(before["scheduled_contract"], Message::NAME);
    assert!(before["owner"].is_null() && before["lease_until"].is_null());
    assert!(
        store
            .claim(DeliveryKind::Local, 10, LEASE, Utc::now())
            .await
            .unwrap()
            .is_empty()
    );
    wait_until(due).await;

    // Time alone does not promote or own the row. The claim does both.
    assert_eq!(row(&pool, first).await, before);
    assert_eq!(
        store
            .scheduled_messages("shop", &ScheduledMessageQuery::default())
            .await
            .unwrap()
            .total_count,
        2
    );
    let claims = store
        .claim(DeliveryKind::Local, 10, LEASE, Utc::now())
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    let claim = &claims[0];
    assert_eq!(
        (
            claim.id(),
            claim.tenant(),
            claim.source(),
            claim.destination()
        ),
        (first, "shop", SOURCE, "due")
    );
    assert_eq!(
        claim.envelope().unwrap().to_vec().unwrap(),
        wire.to_vec().unwrap()
    );
    let active = row(&pool, first).await;
    assert_eq!(active["status"], "active");
    assert_eq!(active["attempts"], 1);
    assert_eq!(active["generation"], 1);
    assert!(active["owner"].is_string() && active["lease_until"].is_string());
    assert_eq!(active["available_at"], before["available_at"]);
    assert_eq!(custody(active), custody(before));
    let remaining = store
        .scheduled_messages("shop", &ScheduledMessageQuery::default())
        .await
        .unwrap();
    assert_eq!(remaining.total_count, 1);
    assert_eq!(remaining.items[0].id, sibling);
    assert!(matches!(
        alternate.execution(claim, Utc::now()).await,
        Err(Error::StaleClaim)
    ));
    let mut execution = store.execution(claim, Utc::now()).await.unwrap();
    let active_schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(execution.connection())
        .await
        .unwrap();
    assert_eq!(active_schema, origin_schema);
    assert_eq!(
        execution.envelope().unwrap().unwrap().to_vec().unwrap(),
        wire.to_vec().unwrap()
    );
    execution.commit(Utc::now()).await.unwrap();
    assert_eq!(
        store.inspect("shop", first).await.unwrap().unwrap().status,
        JobStatus::Completed
    );
    assert_eq!(row(&pool, ordinary).await, ordinary_before);
    assert_eq!(row(&pool, sibling).await, sibling_before);
    assert_eq!(row(&other_pool, foreign).await, foreign_before);
    store
        .execution(&ordinary_claim, Utc::now())
        .await
        .unwrap()
        .rollback()
        .await
        .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn promoted_bookings_run_and_retry_in_the_normal_worker(pool: PgPool) {
    let store = Store::new(pool.clone());
    sqlx::query("CREATE TABLE applied_promotion(tenant text PRIMARY KEY, job_id uuid NOT NULL, attempt integer NOT NULL)")
        .execute(&pool).await.unwrap();
    let wire = envelope();
    let due = DateTime::from_timestamp(Utc::now().timestamp() + 5, 0).unwrap();
    let shop = book(&store, "shop", &wire, &[local("work", due)]).await[0];
    let neighbor = book(&store, "neighbor", &wire, &[local("work", due)]).await[0];
    let before = row(&pool, shop).await;
    let neighbor_before = row(&pool, neighbor).await;
    let wire_bytes = wire.to_vec().unwrap();
    let observations = Arc::new(Mutex::new(Vec::new()));
    let received = observations.clone();
    let retry_delay = Duration::from_secs(1);
    let policy = RetryPolicy::try_new(retry_delay, retry_delay, Duration::from_secs(5)).unwrap();
    let mut worker = Worker::new(store.clone(), policy);
    worker
        .handle::<Message, _>("work", Codecs::default(), move |message, scope| {
            let observations = received.clone();
            let expected = wire_bytes.clone();
            Box::pin(async move {
                assert_eq!(message.0, 42);
                let tenant = scope.tenant().unwrap().to_owned();
                let id = match tenant.as_str() {
                    "shop" => shop,
                    "neighbor" => neighbor,
                    _ => panic!("unexpected custody tenant: {tenant}"),
                };
                assert_eq!(
                    scope.envelope().unwrap().unwrap().to_vec().unwrap(),
                    expected
                );
                let (source, route, attempt): (String, String, i32) = sqlx::query_as(
                    "SELECT source,destination,attempts FROM raddle_jobs
                 WHERE id=$1 AND tenant=$2 AND status='active' AND owner IS NOT NULL",
                )
                .bind(id)
                .bind(&tenant)
                .fetch_one(scope.connection())
                .await
                .unwrap();
                assert_eq!((source.as_str(), route.as_str()), (SOURCE, "work"));
                observations
                    .lock()
                    .unwrap()
                    .push((tenant.clone(), id, attempt));
                sqlx::query("INSERT INTO applied_promotion VALUES($1,$2,$3)")
                    .bind(&tenant)
                    .bind(id)
                    .bind(attempt)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                if tenant == "shop" && attempt == 1 {
                    Err(HandlerFailure::Retry)
                } else {
                    Ok(())
                }
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(10).await.unwrap(), 0);
    wait_until(due).await;
    assert_eq!(worker.run_once(10).await.unwrap(), 2);
    let retry = store.inspect("shop", shop).await.unwrap().unwrap();
    assert_eq!(
        (retry.status, retry.attempts, retry.last_error.as_deref()),
        (JobStatus::Ready, 1, Some("retry"))
    );
    assert_eq!(
        store
            .inspect("neighbor", neighbor)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert_eq!(
        store
            .scheduled_messages("shop", &ScheduledMessageQuery::default())
            .await
            .unwrap()
            .total_count,
        0
    );
    let committed: Vec<String> = sqlx::query_scalar("SELECT tenant FROM applied_promotion")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(committed, ["neighbor"]);

    let retry_at: DateTime<Utc> =
        sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id=$1")
            .bind(shop)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(retry_at > due);
    wait_until(retry_at).await;
    assert_eq!(worker.run_once(10).await.unwrap(), 1);
    assert_eq!(worker.run_once(10).await.unwrap(), 0);
    let mut dispatched = observations.lock().unwrap().clone();
    dispatched.sort();
    assert_eq!(
        dispatched,
        [
            ("neighbor".into(), neighbor, 1),
            ("shop".into(), shop, 1),
            ("shop".into(), shop, 2)
        ]
    );
    let committed: Vec<(String, Uuid, i32)> =
        sqlx::query_as("SELECT tenant,job_id,attempt FROM applied_promotion ORDER BY tenant")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        committed,
        [("neighbor".into(), neighbor, 1), ("shop".into(), shop, 2)]
    );
    let finished = store.inspect("shop", shop).await.unwrap().unwrap();
    assert_eq!(
        (finished.status, finished.attempts, finished.message_id),
        (JobStatus::Completed, 2, wire.id())
    );
    assert_eq!(custody(row(&pool, shop).await), custody(before));
    assert_eq!(
        custody(row(&pool, neighbor).await),
        custody(neighbor_before)
    );
}
