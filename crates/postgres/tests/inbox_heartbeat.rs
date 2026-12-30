//! Explicit renewal and settlement through ordinary PostgreSQL claims.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::grouping::{Grouping, Mode};
use raddle_postgres::{Delivery, DeliveryKind, Error, JobStatus, Store};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Work;

impl WireMessage for Work {
    const NAME: &'static str = "heartbeat.work";
    const VERSION: u32 = 1;
}

async fn database_now(pool: &PgPool) -> DateTime<Utc> {
    sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn stage(
    store: &Store,
    tenant: &str,
    kind: DeliveryKind,
    destination: &str,
    due: DateTime<Utc>,
) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage(
            "fixture",
            tenant,
            &Envelope::encode(&Work).unwrap(),
            &[Delivery::new(kind, destination, due)],
        )
        .await
        .unwrap();
    scope.commit(due).await.unwrap();
    ids[0]
}

async fn snapshot(pool: &PgPool, id: Uuid) -> (DateTime<Utc>, serde_json::Value) {
    sqlx::query_as("SELECT lease_until, to_jsonb(j) - 'lease_until' FROM raddle_jobs j WHERE id=$1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn jobs(pool: &PgPool) -> Vec<serde_json::Value> {
    sqlx::query_scalar("SELECT to_jsonb(j) FROM raddle_jobs j ORDER BY sequence")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn scoped_inbox_fences_selection_expiry_and_both_late_settlements(pool: PgPool) {
    use raddle_postgres::{FailureDisposition, RetryPolicy};
    let store = Store::new(pool.clone());
    let now = database_now(&pool).await;
    let lease = Duration::from_secs(60);
    let id = stage(&store, "north", DeliveryKind::Local, "orders", now).await;
    stage(&store, "north", DeliveryKind::Remote, "orders", now).await;
    let before = jobs(&pool).await;
    for (tenant, source, queue) in [
        ("south", "fixture", "orders"),
        ("north", "other", "orders"),
        ("north", "fixture", "audit"),
    ] {
        assert!(
            store
                .claim_scoped_inbox(tenant, source, queue, lease)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(before, jobs(&pool).await);
    let take = || store.claim_scoped_inbox("north", "fixture", "orders", lease);
    let old = take().await.unwrap().unwrap();
    assert_eq!(old.id(), id);
    assert!(take().await.unwrap().is_none());
    sqlx::query(
        "UPDATE raddle_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    let policy = RetryPolicy::default();
    assert!(matches!(
        store
            .settle_failed_inbox(&old, FailureDisposition::Retry, policy, "retry")
            .await,
        Err(Error::StaleClaim)
    ));
    let current = take().await.unwrap().unwrap();
    assert_eq!(current.id(), id);
    assert_eq!(
        current.envelope().unwrap().id(),
        old.envelope().unwrap().id()
    );
    let active = snapshot(&pool, id).await;
    assert!(matches!(
        store.settle_handled_inbox(&[&old]).await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        store
            .settle_failed_inbox(&old, FailureDisposition::Reject, policy, "late")
            .await,
        Err(Error::StaleClaim)
    ));
    assert_eq!(snapshot(&pool, id).await, active);
    sqlx::query("INSERT INTO raddle_policy_attempts(job_id) VALUES($1)")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        store
            .settle_failed_inbox(&current, FailureDisposition::Retry, policy, "retry")
            .await,
        Err(Error::StaleClaim)
    ));
    sqlx::query("DELETE FROM raddle_policy_attempts WHERE job_id=$1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        store
            .settle_failed_inbox(&current, FailureDisposition::Retry, policy, "retry")
            .await
            .unwrap(),
        JobStatus::Ready
    );
    sqlx::query(
        "UPDATE raddle_jobs SET available_at=clock_timestamp(),max_attempts=attempts+1 WHERE id=$1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO raddle_endpoint_policy_pauses VALUES('orders',clock_timestamp()+interval '1 hour')")
        .execute(&pool).await.unwrap();
    assert!(take().await.unwrap().is_none());
    sqlx::query("DELETE FROM raddle_endpoint_policy_pauses WHERE destination='orders'")
        .execute(&pool)
        .await
        .unwrap();
    let last = take().await.unwrap().unwrap();
    assert_eq!(
        store
            .settle_failed_inbox(&last, FailureDisposition::Retry, policy, "retry")
            .await
            .unwrap(),
        JobStatus::Dead
    );
    assert!(take().await.unwrap().is_none());
    assert_eq!(
        store.inspect("north", id).await.unwrap().unwrap().attempts,
        3
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn settling_four_held_deliveries_leaves_the_same_message_at_another_address(pool: PgPool) {
    let store = Store::new(pool.clone());
    let at = database_now(&pool).await;
    let wire = Envelope::encode(&Work).unwrap();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage(
            "fixture",
            "north",
            &wire,
            &[
                Delivery::new(DeliveryKind::Local, "audit", at),
                Delivery::new(DeliveryKind::Local, "orders", at),
            ],
        )
        .await
        .unwrap();
    scope.commit(at).await.unwrap();
    for _ in 0..3 {
        stage(&store, "north", DeliveryKind::Local, "orders", at).await;
    }
    let claims = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            4,
            Duration::from_secs(60),
            at,
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), 4);
    let page: Vec<_> = claims.iter().collect();
    let inbox = store
        .inbox(
            "fixture",
            "north",
            raddle_postgres::inbox_admission::Identity::IdAndDestination,
        )
        .unwrap();
    assert!(
        !inbox
            .lookup(wire.id(), "orders")
            .await
            .unwrap()
            .unwrap()
            .handled
    );
    let before = jobs(&pool).await;
    assert_eq!(before.len(), 5);
    assert_eq!(before[0]["message_id"], before[1]["message_id"]);
    assert_eq!(before[0]["status"], "ready");
    let running = store.execution(page[1], at).await.unwrap();
    assert!(matches!(
        store.settle_handled_inbox(&page).await,
        Err(Error::StaleClaim)
    ));
    running.rollback().await.unwrap();
    assert_eq!(jobs(&pool).await, before);
    store.settle_handled_inbox(&page).await.unwrap();
    assert!(
        inbox
            .lookup(wire.id(), "orders")
            .await
            .unwrap()
            .unwrap()
            .handled
    );
    assert!(
        !inbox
            .lookup(wire.id(), "audit")
            .await
            .unwrap()
            .unwrap()
            .handled
    );
    let after = jobs(&pool).await;
    assert_eq!(after.len(), 5);
    assert_eq!(after[0], before[0]);
    for (old, new) in before[1..].iter().zip(&after[1..]) {
        assert_eq!(old["status"], "active");
        assert!(old["owner"].is_string() && old["lease_until"].is_string());
        assert_eq!(new["status"], "completed");
        assert!(new["completed_at"].is_string());
        assert!(new["owner"].is_null() && new["lease_until"].is_null());
        for field in ["id", "message_id", "envelope", "attempts", "generation"] {
            assert_eq!(new[field], old[field]);
        }
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn an_expired_or_reassigned_member_refuses_the_whole_settlement(pool: PgPool) {
    let store = Store::new(pool.clone());
    let at = database_now(&pool).await - TimeDelta::minutes(1);
    let local = DeliveryKind::Local;
    let remote = DeliveryKind::Remote;
    let long = Duration::from_secs(180);
    for (tenant, kind, address) in [
        ("north", local, "orders"),
        ("north", local, "late"),
        ("south", local, "other"),
        ("north", remote, "send"),
    ] {
        stage(&store, tenant, kind, address, at).await;
    }
    let claim = |kind, address, lease| store.claim_for(kind, address, 1, lease, at);
    let live = claim(local, "orders", long).await.unwrap().remove(0);
    let late = claim(local, "late", Duration::from_secs(1))
        .await
        .unwrap()
        .remove(0);
    let other = claim(local, "other", long).await.unwrap().remove(0);
    let send = claim(remote, "send", long).await.unwrap().remove(0);
    let before = jobs(&pool).await;
    for invalid in [&other, &send] {
        assert!(matches!(
            store.settle_handled_inbox(&[&live, invalid]).await,
            Err(Error::Invalid(_))
        ));
    }
    for stale in [&late, &live] {
        assert!(matches!(
            store.settle_handled_inbox(&[&live, stale]).await,
            Err(Error::StaleClaim)
        ));
    }
    assert_eq!(jobs(&pool).await, before);
    let replacement = store
        .claim_for(local, "late", 1, long, database_now(&pool).await)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(replacement.id(), late.id());
    let reassigned = jobs(&pool).await;
    assert!(matches!(
        store.settle_handled_inbox(&[&live, &late]).await,
        Err(Error::StaleClaim)
    ));
    assert_eq!(jobs(&pool).await, reassigned);
    store
        .settle_handled_inbox(&[&live, &replacement])
        .await
        .unwrap();
}

async fn expire(pool: &PgPool, ids: &[Uuid]) {
    assert_eq!(
        sqlx::query(
            "UPDATE raddle_jobs SET lease_until=clock_timestamp()-interval '1 second'
             WHERE id=ANY($1)",
        )
        .bind(ids)
        .execute(pool)
        .await
        .unwrap()
        .rows_affected(),
        ids.len() as u64
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn inbox_heartbeat_renews_a_selected_owner_set_and_fences_reassigned_claims(pool: PgPool) {
    let peer = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let a = Store::new(pool.clone());
    let b = Store::new(peer.clone());
    let now = database_now(&pool).await;
    for _ in 0..6 {
        stage(&a, "tenant-a", DeliveryKind::Local, "orders", now).await;
    }
    let initial_lease = Duration::from_secs(120);
    let claims_a = a
        .claim_for(DeliveryKind::Local, "orders", 6, initial_lease, now)
        .await
        .unwrap();
    let [
        first,
        second,
        locked,
        omitted,
        wrong_generation,
        grouped_row,
    ] = claims_a.as_slice()
    else {
        panic!("expected one six-row claim page");
    };
    let id_b = stage(&b, "tenant-b", DeliveryKind::Local, "orders", now).await;
    let claims_b = b
        .claim_for(DeliveryKind::Local, "orders", 1, initial_lease, now)
        .await
        .unwrap();
    let foreign = &claims_b[0];
    assert_eq!(foreign.id(), id_b);

    let grouping = Grouping::new("orders-group", 1, Mode::Direct).unwrap();
    let original = Envelope::encode(&Work).unwrap();
    let grouped = original
        .clone()
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("order")), None))
        .unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "grouped-orders", now);
    let mut scope = a.begin().await.unwrap();
    let grouped_id = scope
        .stage_grouped(
            "fixture",
            &original,
            &[],
            grouping
                .prepare("tenant-a", &grouped, &delivery, false)
                .unwrap(),
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    let grouped_claim = a
        .claim_grouped_for("grouped-orders", &grouping, 1, initial_lease)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(grouped_claim.id(), grouped_id);
    let grouped_before = snapshot(&peer, grouped_id).await;
    assert!(matches!(
        a.heartbeat_inbox(&grouped_claim, &[&grouped_claim], initial_lease)
            .await,
        Err(Error::Invalid(_))
    ));
    drop(grouped_claim);

    // Exercise database generation and grouping guards with the same page-owner
    // tokens, independently of the in-memory ordinary-claim check.
    assert_eq!(
        sqlx::query("UPDATE raddle_jobs SET generation=generation+1 WHERE id=$1")
            .bind(wrong_generation.id())
            .execute(&peer)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(
            "UPDATE raddle_jobs AS target
             SET destination=source.destination, grouping_domain=source.grouping_domain,
                 grouping_slots=source.grouping_slots, grouping_slot=source.grouping_slot,
                 grouping_group=source.grouping_group
             FROM raddle_jobs AS source WHERE target.id=$1 AND source.id=$2",
        )
        .bind(grouped_row.id())
        .bind(grouped_id)
        .execute(&peer)
        .await
        .unwrap()
        .rows_affected(),
        1
    );
    let grouped_row_before = snapshot(&peer, grouped_row.id()).await;
    let wrong_generation_before = snapshot(&peer, wrong_generation.id()).await;
    let before = snapshot(&peer, first.id()).await;
    let sibling_before = snapshot(&peer, second.id()).await;
    let locked_before = snapshot(&peer, locked.id()).await;
    let omitted_before = snapshot(&peer, omitted.id()).await;
    let foreign_before = snapshot(&peer, foreign.id()).await;
    let running = a.execution(locked, now).await.unwrap();
    let before_heartbeat = database_now(&peer).await;
    let mut renewed = a
        .heartbeat_inbox(
            first,
            &[
                first,
                second,
                second,
                locked,
                foreign,
                wrong_generation,
                grouped_row,
            ],
            Duration::from_secs(600),
        )
        .await
        .unwrap();
    let after_heartbeat = database_now(&peer).await;
    renewed.sort_unstable();
    let mut expected = [first.id(), second.id()];
    expected.sort_unstable();
    assert_eq!(renewed, expected);
    for (claim, prior) in [(first, before), (second, sibling_before)] {
        let after = snapshot(&peer, claim.id()).await;
        assert!(after.0 > prior.0);
        assert!(after.0 >= before_heartbeat + TimeDelta::minutes(10));
        assert!(after.0 <= after_heartbeat + TimeDelta::minutes(10));
        assert_eq!(after.1, prior.1);
    }
    assert_eq!(snapshot(&peer, locked.id()).await, locked_before);
    assert_eq!(snapshot(&peer, omitted.id()).await, omitted_before);
    assert_eq!(snapshot(&peer, foreign.id()).await, foreign_before);
    assert_eq!(snapshot(&peer, grouped_id).await, grouped_before);
    assert_eq!(snapshot(&peer, grouped_row.id()).await, grouped_row_before);
    assert_eq!(
        snapshot(&peer, wrong_generation.id()).await,
        wrong_generation_before
    );
    running.rollback().await.unwrap();

    let long_lease = snapshot(&peer, first.id()).await;
    assert_eq!(
        a.heartbeat_inbox(first, &[first], Duration::from_millis(1))
            .await
            .unwrap(),
        [first.id()]
    );
    assert_eq!(snapshot(&peer, first.id()).await, long_lease);

    // Expire the unrenewed neighbors on the database clock. The ordinary
    // claim path can reclaim them but cannot take either renewed row.
    expire(&peer, &[omitted.id(), foreign.id()]).await;
    let reclaimed = b
        .claim_for(
            DeliveryKind::Local,
            "orders",
            4,
            initial_lease,
            database_now(&peer).await,
        )
        .await
        .unwrap();
    let mut reclaimed: Vec<_> = reclaimed.iter().map(|claim| claim.id()).collect();
    reclaimed.sort_unstable();
    let mut expected = [omitted.id(), foreign.id()];
    expected.sort_unstable();
    assert_eq!(reclaimed, expected);
    assert_eq!(snapshot(&peer, first.id()).await, long_lease);

    expire(&peer, &[first.id()]).await;
    assert!(
        a.heartbeat_inbox(first, &[first], initial_lease)
            .await
            .unwrap()
            .is_empty()
    );
    let after_expiry = database_now(&peer).await;
    let reassigned = b
        .claim_for(
            DeliveryKind::Local,
            "orders",
            1,
            initial_lease,
            after_expiry,
        )
        .await
        .unwrap()
        .remove(0);
    assert_eq!(reassigned.id(), first.id());
    assert_eq!(
        reassigned.envelope().unwrap().to_vec().unwrap(),
        first.envelope().unwrap().to_vec().unwrap()
    );
    let successor = snapshot(&peer, reassigned.id()).await;
    assert_ne!(successor.1["owner"], long_lease.1["owner"]);
    assert_eq!(
        successor.1["generation"].as_i64().unwrap(),
        long_lease.1["generation"].as_i64().unwrap() + 1
    );
    assert!(
        a.heartbeat_inbox(first, &[first, &reassigned], initial_lease)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        a.complete(first, now).await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        a.execution(first, now).await,
        Err(Error::StaleClaim)
    ));
    assert_eq!(snapshot(&peer, reassigned.id()).await, successor);
    let execution = b.execution(&reassigned, after_expiry).await.unwrap();
    execution.commit(after_expiry).await.unwrap();
    let completed = b.inspect("tenant-a", first.id()).await.unwrap().unwrap();
    assert_eq!(
        (completed.status, completed.attempts),
        (JobStatus::Completed, 2)
    );
    peer.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn inbox_heartbeat_refuses_nonordinary_claims_and_enforces_bounds(pool: PgPool) {
    let store = Store::new(pool.clone());
    let now = database_now(&pool).await;
    let lease = Duration::from_secs(120);
    stage(&store, "tenant-a", DeliveryKind::Local, "ordinary", now).await;
    stage(&store, "tenant-a", DeliveryKind::Local, "policy", now).await;
    stage(&store, "tenant-a", DeliveryKind::Remote, "remote", now).await;
    let ordinary = store
        .claim_for(DeliveryKind::Local, "ordinary", 1, lease, now)
        .await
        .unwrap()
        .remove(0);
    let policy = store
        .claim_policy_for("policy", 1, lease, now)
        .await
        .unwrap()
        .remove(0);
    let remote = store
        .claim_for(DeliveryKind::Remote, "remote", 1, lease, now)
        .await
        .unwrap()
        .remove(0);
    for claim in [&policy, &remote] {
        let before = snapshot(&pool, claim.id()).await;
        assert!(matches!(
            store.heartbeat_inbox(claim, &[claim], lease).await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(snapshot(&pool, claim.id()).await, before);
    }
    assert!(
        store
            .heartbeat_inbox(&ordinary, &[], lease)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        store
            .heartbeat_inbox(&ordinary, &[&ordinary; 257], lease)
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store
            .heartbeat_inbox(&ordinary, &[&ordinary], Duration::ZERO)
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store
            .heartbeat_inbox(&ordinary, &[&ordinary], Duration::from_micros(1500))
            .await,
        Err(Error::Invalid(_))
    ));

    let expiry: DateTime<Utc> = sqlx::query_scalar(
        "UPDATE raddle_jobs SET expires_at=clock_timestamp()+interval '5 minutes'
         WHERE id=$1 RETURNING expires_at",
    )
    .bind(ordinary.id())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        store
            .heartbeat_inbox(&ordinary, &[&ordinary], Duration::from_secs(600))
            .await
            .unwrap(),
        [ordinary.id()]
    );
    assert_eq!(snapshot(&pool, ordinary.id()).await.0, expiry);
    sqlx::query(
        "UPDATE raddle_jobs SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1",
    )
    .bind(ordinary.id())
    .execute(&pool)
    .await
    .unwrap();
    let expired = snapshot(&pool, ordinary.id()).await;
    assert!(
        store
            .heartbeat_inbox(&ordinary, &[&ordinary], lease)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(snapshot(&pool, ordinary.id()).await, expired);
}
