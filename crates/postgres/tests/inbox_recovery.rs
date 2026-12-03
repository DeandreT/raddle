//! Normal inbox maintenance on disposable PostgreSQL.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind, Error, JobStatus, RetryPolicy, Store, Worker};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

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
async fn recovery_bounds_pages_and_releases_healthy_work_past_a_locked_claim(pool: PgPool) {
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
    let held_execution = store.execution(claim(locked), old).await.unwrap();
    assert_eq!(
        store
            .claim_for(DeliveryKind::Local, "shipping", 1, lease, old)
            .await
            .unwrap()[0]
            .id(),
        other_route
    );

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
async fn recovery_leaves_policy_batch_and_outbox_custody_to_their_workers(pool: PgPool) {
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
    for id in [inbox, outbox, batched] {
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
