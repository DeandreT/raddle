//! Normal inbox maintenance on disposable PostgreSQL.
#![allow(clippy::unwrap_used)]

use std::{borrow::Cow, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::grouping::{Grouping, Mode};
use raddle_postgres::{
    Delivery, DeliveryKind, Error, FailureDisposition, JobStatus, RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

const RECOVERY_MIGRATION: i64 = 20261208180000;

#[derive(Deserialize, Serialize)]
struct Work;

impl WireMessage for Work {
    const NAME: &'static str = "recovery.work";
    const VERSION: u32 = 1;
}

async fn stage(store: &Store, tenant: &str, route: Delivery) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let now = route.available_at;
    let id = scope
        .stage(
            "source",
            tenant,
            &Envelope::encode(&Work).unwrap(),
            &[route],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    id
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn database_lease_sweep_ignores_three_hour_claim_clock_skew(pool: PgPool) {
    let store = Store::new(pool.clone());
    for (destination, hours) in [("behind", -3), ("ahead", 3)] {
        let db: DateTime<Utc> = sqlx::query_scalar("SELECT statement_timestamp()")
            .fetch_one(&pool)
            .await
            .unwrap();
        let client = db + TimeDelta::hours(hours);
        let route = || Delivery::new(DeliveryKind::Local, destination, db - TimeDelta::hours(4));
        let stale = stage(&store, "north", route()).await;
        let fresh = stage(&store, "north", route()).await;
        let peer = stage(&store, "south", route()).await;
        let claims = store
            .claim_for(
                DeliveryKind::Local,
                destination,
                3,
                Duration::from_secs(60),
                client,
            )
            .await
            .unwrap();
        assert_eq!(claims.len(), 3);
        // Hold the stored lease ages constant while varying the actual claim clock.
        sqlx::query(
            "UPDATE raddle_jobs SET lease_until=statement_timestamp() +
             CASE WHEN id=$1 THEN interval '15 minutes' ELSE interval '-15 minutes' END
             WHERE destination=$2",
        )
        .bind(fresh)
        .bind(destination)
        .execute(&pool)
        .await
        .unwrap();
        let held = "SELECT to_jsonb(j) FROM raddle_jobs j WHERE id IN ($1,$2) ORDER BY sequence";
        let before = sqlx::query_scalar::<_, serde_json::Value>(held)
            .bind(fresh)
            .bind(peer)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(before.len(), 2);
        assert!(before.iter().all(|row| row["owner"].is_string()));
        let page = store
            .recover_stale_inbox("north", destination, None, 3)
            .await
            .unwrap();
        assert_eq!(
            (page.examined, page.released, page.dead_lettered),
            (1, 1, 0)
        );
        assert_eq!(
            store
                .ready_inbox("north", destination, 3)
                .await
                .unwrap()
                .ids,
            [stale]
        );
        assert_eq!(
            sqlx::query_scalar::<_, serde_json::Value>(held)
                .bind(fresh)
                .bind(peer)
                .fetch_all(&pool)
                .await
                .unwrap(),
            before
        );
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn database_age_protects_fresh_and_live_records_and_absolute_equality(pool: PgPool) {
    let store = Store::new(pool.clone());
    let at: DateTime<Utc> = sqlx::query_scalar("SELECT statement_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let old = at - TimeDelta::hours(2);
    let route = || Delivery::new(DeliveryKind::Local, "orders", old);
    let stale = stage(&store, "north", route()).await;
    let fresh = stage(&store, "north", route()).await;
    let peer = stage(&store, "south", route()).await;
    let claims = store
        .claim(DeliveryKind::Local, 3, Duration::from_secs(60), old)
        .await
        .unwrap();
    assert_eq!(claims.len(), 3);
    for claim in claims {
        store.complete(&claim, old).await.unwrap();
    }
    sqlx::query("UPDATE raddle_jobs SET completed_at=statement_timestamp() WHERE id=$1")
        .bind(fresh)
        .execute(&pool)
        .await
        .unwrap();
    let live = stage(&store, "north", route()).await;
    sqlx::query(
        "INSERT INTO raddle_idempotency(tenant,source,key,request_hash,message_id,created_at)
         SELECT tenant,'source',id::text,''::bytea,message_id,COALESCE(completed_at,$1)
         FROM raddle_jobs",
    )
    .bind(old)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(store.prune_completed("north", old, 10).await.unwrap(), 0);
    assert_eq!(store.prune_idempotency("north", old, 10).await.unwrap(), 0);
    let age = Duration::from_secs(3600);
    let mut scope = store.begin().await.unwrap();
    assert_eq!(
        scope
            .prune_idempotency_older_than("north", age, 10)
            .await
            .unwrap(),
        1
    );
    scope.rollback().await.unwrap();
    assert!(
        store
            .prune_completed_older_than("north", Duration::ZERO, 10)
            .await
            .is_err()
    );
    assert!(
        store
            .prune_idempotency_older_than("north", Duration::from_nanos(1), 10)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .prune_completed_older_than("north", age, 10)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .prune_idempotency_older_than("north", age, 10)
            .await
            .unwrap(),
        1
    );
    assert!(store.inspect("north", stale).await.unwrap().is_none());
    for (tenant, id) in [("north", fresh), ("north", live), ("south", peer)] {
        assert!(store.inspect(tenant, id).await.unwrap().is_some());
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM raddle_idempotency WHERE tenant=$1 AND key=$2)",
            )
            .bind(tenant)
            .bind(id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap()
        );
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn ready_inbox_counts_only_unowned_incoming_at_the_requested_address(pool: PgPool) {
    let store = Store::new(pool.clone());
    let at: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let orders = || Delivery::new(DeliveryKind::Local, "orders", at);
    for _ in 0..2 {
        stage(&store, "north", orders()).await;
    }
    let held = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            2,
            Duration::from_secs(60),
            at,
        )
        .await
        .unwrap();
    assert_eq!(held.len(), 2);
    store
        .execution(&held[0], at)
        .await
        .unwrap()
        .commit(at)
        .await
        .unwrap();
    let first = stage(&store, "north", orders()).await;
    stage(
        &store,
        "north",
        Delivery::new(DeliveryKind::Remote, "orders", at),
    )
    .await;
    stage(
        &store,
        "north",
        Delivery::new(DeliveryKind::Local, "audit", at),
    )
    .await;
    let other = stage(&store, "south", orders()).await;
    stage(
        &store,
        "north",
        Delivery::new(DeliveryKind::Local, "orders", at + TimeDelta::hours(1)),
    )
    .await;
    let second = stage(&store, "north", orders()).await;
    let third = stage(&store, "north", orders()).await;
    let snapshot = "SELECT to_jsonb(j) FROM raddle_jobs j ORDER BY sequence";
    let before = sqlx::query_scalar::<_, serde_json::Value>(snapshot)
        .fetch_all(&pool)
        .await
        .unwrap();
    let page = store.ready_inbox("north", "orders", 2).await.unwrap();
    assert_eq!(page.total, 3);
    assert_eq!(page.ids, [first, second]);
    assert_eq!(
        store.ready_inbox("north", "orders", 256).await.unwrap().ids,
        [first, second, third]
    );
    assert_eq!(
        store.ready_inbox("south", "orders", 1).await.unwrap().ids,
        [other]
    );
    assert_eq!(
        store
            .ready_inbox("north", "missing", 1)
            .await
            .unwrap()
            .total,
        0
    );
    for limit in [0, 257] {
        assert!(matches!(
            store.ready_inbox("north", "orders", limit).await,
            Err(Error::Invalid(_))
        ));
    }
    assert_eq!(
        sqlx::query_scalar::<_, serde_json::Value>(snapshot)
            .fetch_all(&pool)
            .await
            .unwrap(),
        before
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn ready_inbox_includes_replayed_bookings_but_not_due_unclaimed_bookings(pool: PgPool) {
    let store = Store::new(pool.clone());
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let due = now + TimeDelta::seconds(2);
    let mut scope = store.begin().await.unwrap();
    let mut ids = Vec::new();
    for _ in 0..2 {
        let booked = scope
            .stage_scheduled(
                "source",
                "north",
                &Envelope::encode(&Work).unwrap(),
                &[Delivery::new(DeliveryKind::Local, "orders", due)],
            )
            .await
            .unwrap();
        ids.extend(booked);
    }
    scope.commit(now).await.unwrap();

    sqlx::query("SELECT pg_sleep_until($1)")
        .bind(due)
        .execute(&pool)
        .await
        .unwrap();
    let claims = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            1,
            Duration::from_secs(60),
            due,
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].id(), ids[0]);
    store
        .fail(
            &claims[0],
            FailureDisposition::Reject,
            RetryPolicy::default(),
            "rejected",
            due,
        )
        .await
        .unwrap();
    let dead = store.inspect("north", ids[0]).await.unwrap().unwrap();
    assert_eq!(dead.status, JobStatus::Dead);
    assert!(
        store
            .replay("north", ids[0], "operator", "retry", due)
            .await
            .unwrap()
    );
    let replayed = store.inspect("north", ids[0]).await.unwrap().unwrap();
    assert_eq!((replayed.status, replayed.attempts), (JobStatus::Ready, 0));
    let unclaimed: bool = sqlx::query_scalar(
        "SELECT scheduled_contract IS NOT NULL AND available_at<=statement_timestamp()
                AND status='ready' AND generation=0 AND attempts=0
         FROM raddle_jobs WHERE id=$1",
    )
    .bind(ids[1])
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(unclaimed);
    let page = store.ready_inbox("north", "orders", 2).await.unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.ids, [ids[0]]);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn recovery_bounds_pages_and_releases_healthy_work_past_a_locked_claim(pool: PgPool) {
    let mut predecessor = sqlx::migrate!();
    let recovery_checksum = predecessor
        .iter()
        .find(|migration| {
            migration.version == RECOVERY_MIGRATION && migration.migration_type.is_up_migration()
        })
        .unwrap()
        .checksum
        .to_vec();
    predecessor.migrations = Cow::Owned(
        predecessor
            .iter()
            .filter(|migration| migration.version != RECOVERY_MIGRATION)
            .cloned()
            .collect(),
    );
    predecessor.run(&pool).await.unwrap();
    let applied = "SELECT version,checksum FROM _sqlx_migrations WHERE success ORDER BY version";
    let before: Vec<(i64, Vec<u8>)> = sqlx::query_as(applied).fetch_all(&pool).await.unwrap();
    let expected_predecessor: Vec<_> = predecessor
        .iter()
        .filter(|migration| migration.migration_type.is_up_migration())
        .map(|migration| (migration.version, migration.checksum.to_vec()))
        .collect();
    assert_eq!(before, expected_predecessor);
    let store = Store::new(pool.clone());
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let old = now - TimeDelta::minutes(10);
    let local = |destination, at| Delivery::new(DeliveryKind::Local, destination, at);
    let lease = Duration::from_secs(120);
    let live = stage(&store, "tenant-a", local("orders", now)).await;
    let live_claim = store
        .claim_for(DeliveryKind::Local, "orders", 1, lease, now)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(live_claim.id(), live);

    let locked = stage(&store, "tenant-a", local("orders", old)).await;
    let healthy = stage(&store, "tenant-a", local("orders", old)).await;
    let mut expired_route = local("orders", old);
    expired_route.expires_at = Some(old + TimeDelta::minutes(5));
    let expired = stage(&store, "tenant-a", expired_route).await;
    let mut exhausted_route = local("orders", old);
    exhausted_route.max_attempts = 1;
    let exhausted = stage(&store, "tenant-a", exhausted_route).await;
    let scheduled = stage(
        &store,
        "tenant-a",
        local("orders", now + TimeDelta::hours(1)),
    )
    .await;
    let other_tenant = stage(&store, "tenant-b", local("orders", old)).await;
    let other_route = stage(&store, "tenant-a", local("shipping", old)).await;
    let claims = store
        .claim_for(DeliveryKind::Local, "orders", 10, lease, old)
        .await
        .unwrap();
    assert_eq!(claims.len(), 5);
    let claim = |id| claims.iter().find(|claim| claim.id() == id).unwrap();
    assert_eq!(
        store
            .claim_for(DeliveryKind::Local, "shipping", 1, lease, old)
            .await
            .unwrap()[0]
            .id(),
        other_route
    );

    store.migrate().await.unwrap();
    let after: Vec<(i64, Vec<u8>)> = sqlx::query_as(applied).fetch_all(&pool).await.unwrap();
    let mut expected_after = before;
    expected_after.push((RECOVERY_MIGRATION, recovery_checksum));
    expected_after.sort_unstable_by_key(|(version, _)| *version);
    assert_eq!(after, expected_after);
    let held_execution = store.execution(claim(locked), old).await.unwrap();

    let page = store
        .recover_stale_inbox("tenant-a", "orders", None, 1)
        .await
        .unwrap();
    assert_eq!(
        (page.examined, page.released, page.dead_lettered),
        (1, 0, 0)
    );
    let page = store
        .recover_stale_inbox("tenant-a", "orders", page.next, 1)
        .await
        .unwrap();
    assert_eq!(
        (page.examined, page.released, page.dead_lettered),
        (1, 1, 0)
    );
    let page = store
        .recover_stale_inbox("tenant-a", "orders", page.next, 2)
        .await
        .unwrap();
    assert_eq!(
        (page.examined, page.released, page.dead_lettered),
        (2, 0, 2)
    );
    assert!(page.next.is_none());
    for (tenant, job, status, attempts) in [
        ("tenant-a", locked, JobStatus::Active, 1),
        ("tenant-a", healthy, JobStatus::Ready, 1),
        ("tenant-a", expired, JobStatus::Dead, 1),
        ("tenant-a", exhausted, JobStatus::Dead, 1),
        ("tenant-a", live, JobStatus::Active, 1),
        ("tenant-a", scheduled, JobStatus::Ready, 0),
        ("tenant-b", other_tenant, JobStatus::Active, 1),
        ("tenant-a", other_route, JobStatus::Active, 1),
    ] {
        let state = store.inspect(tenant, job).await.unwrap().unwrap();
        assert_eq!((state.status, state.attempts), (status, attempts));
    }
    for (id, expected) in [(expired, "expired"), (exhausted, "attempts-exhausted")] {
        let state = store.inspect("tenant-a", id).await.unwrap().unwrap();
        assert_eq!(state.last_error.as_deref(), Some(expected));
    }

    // Two scoped passes can proceed while tenant A still holds its execution lock.
    let (one, two) = tokio::join!(
        store.recover_stale_inbox("tenant-b", "orders", None, 1),
        store.recover_stale_inbox("tenant-b", "orders", None, 1),
    );
    assert_eq!(one.unwrap().released + two.unwrap().released, 1);
    assert_eq!(
        store
            .recover_stale_inbox("tenant-a", "shipping", None, 1)
            .await
            .unwrap()
            .released,
        1
    );
    assert!(matches!(
        store.complete(claim(healthy), old).await,
        Err(Error::StaleClaim)
    ));

    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Work, _>("orders", Codecs::default(), |_, _| {
            Box::pin(async { Ok(()) })
        })
        .unwrap();
    assert_eq!(worker.run_once(10).await.unwrap(), 2);
    assert_eq!(
        store
            .inspect("tenant-a", healthy)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert_eq!(
        store
            .inspect("tenant-b", other_tenant)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    held_execution.rollback().await.unwrap();
    let page = store
        .recover_stale_inbox("tenant-a", "orders", None, 1)
        .await
        .unwrap();
    assert_eq!((page.examined, page.released), (1, 1));
    assert!(page.next.is_none());
    assert!(matches!(
        store.complete(claim(locked), old).await,
        Err(Error::StaleClaim)
    ));
    assert_eq!(worker.run_once(10).await.unwrap(), 1);
    let recovered = store.inspect("tenant-a", locked).await.unwrap().unwrap();
    assert_eq!(
        (recovered.status, recovered.attempts),
        (JobStatus::Completed, 2)
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn recovery_leaves_grouped_policy_batch_and_outbox_custody_to_their_workers(pool: PgPool) {
    let store = Store::new(pool.clone());
    let past = Utc::now() - TimeDelta::minutes(5);
    let inbox = stage(
        &store,
        "tenant",
        Delivery::new(DeliveryKind::Local, "policy", past),
    )
    .await;
    let outbox = stage(
        &store,
        "tenant",
        Delivery::new(DeliveryKind::Remote, "policy", past),
    )
    .await;
    let batched = stage(
        &store,
        "tenant",
        Delivery::new(DeliveryKind::Local, "batch", past),
    )
    .await;
    let lease = Duration::from_secs(60);
    let claim = store
        .claim_policy_for("policy", 1, lease, past)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(claim.id(), inbox);
    assert_eq!(
        store
            .begin_policy_attempt(&claim, lease, past)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .claim_for(DeliveryKind::Remote, "policy", 1, lease, past)
            .await
            .unwrap()[0]
            .id(),
        outbox
    );
    // Give an otherwise stale fixture job batch membership so this check
    // exercises the exclusion even when the legacy ownership fields are set.
    assert_eq!(
        store
            .claim_for(DeliveryKind::Local, "batch", 1, lease, past)
            .await
            .unwrap()[0]
            .id(),
        batched
    );
    let batch = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO raddle_batches(id,tenant,destination,created_at,status,available_at)
         VALUES($1,'tenant','batch',$2,'ready',$2)",
    )
    .bind(batch)
    .bind(past)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO raddle_batch_members(job_id,batch_id,ordinal) VALUES($1,$2,0)")
        .bind(batched)
        .bind(batch)
        .execute(&pool)
        .await
        .unwrap();

    let grouped_destination = "grouped";
    let grouping = Grouping::new(grouped_destination, 1, Mode::Direct).unwrap();
    let original = Envelope::encode(&Work).unwrap();
    let dispatched = original
        .clone()
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("group")), None))
        .unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, grouped_destination, past);
    let mut scope = store.begin().await.unwrap();
    let grouped = scope
        .stage_grouped(
            "source",
            &original,
            &[],
            grouping
                .prepare("tenant", &dispatched, &delivery, false)
                .unwrap(),
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let grouped_claims = store
        .claim_grouped_for(grouped_destination, &grouping, 1, Duration::from_millis(10))
        .await
        .unwrap();
    assert_eq!(grouped_claims[0].id(), grouped);
    drop(grouped_claims);
    sqlx::query("SELECT pg_sleep(0.02)")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT lease_until<=clock_timestamp() FROM raddle_jobs WHERE id=$1",
        )
        .bind(grouped)
        .fetch_one(&pool)
        .await
        .unwrap()
    );

    let page = store
        .recover_stale_inbox("tenant", "policy", None, 10)
        .await
        .unwrap();
    assert_eq!(
        (page.examined, page.released, page.dead_lettered),
        (0, 0, 0)
    );
    let batch_page = store
        .recover_stale_inbox("tenant", "batch", None, 10)
        .await
        .unwrap();
    assert_eq!(
        (
            batch_page.examined,
            batch_page.released,
            batch_page.dead_lettered
        ),
        (0, 0, 0)
    );
    let grouped_page = store
        .recover_stale_inbox("tenant", grouped_destination, None, 10)
        .await
        .unwrap();
    assert_eq!(
        (
            grouped_page.examined,
            grouped_page.released,
            grouped_page.dead_lettered
        ),
        (0, 0, 0)
    );
    for id in [inbox, outbox, batched, grouped] {
        assert_eq!(
            store.inspect("tenant", id).await.unwrap().unwrap().status,
            JobStatus::Active
        );
    }
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT uncertain FROM raddle_policy_attempts WHERE job_id=$1"
        )
        .bind(inbox)
        .fetch_one(&pool)
        .await
        .unwrap()
    );
}
