//! Ordinary custody observed from a second pool, without modifying stored jobs.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{
    Claim, Delivery, DeliveryKind, Error, FailureDisposition, RetryPolicy, Store,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

const LEASE: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "ordinary.order";
    const VERSION: u32 = 1;
}

async fn peer(pool: &PgPool) -> PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

async fn now(pool: &PgPool) -> DateTime<Utc> {
    sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[derive(Debug, Eq, PartialEq, sqlx::FromRow)]
struct Job {
    message_id: Uuid,
    envelope: Vec<u8>,
    destination: String,
    kind: String,
    status: String,
    attempts: i32,
    generation: i64,
    owner: Option<Uuid>,
    lease_until: Option<DateTime<Utc>>,
    available_at: DateTime<Utc>,
    scheduled_contract: Option<String>,
}

async fn read(pool: &PgPool, id: Uuid) -> Job {
    sqlx::query_as(
        "SELECT message_id,envelope,destination,kind,status,attempts,generation,owner,
                lease_until,available_at,scheduled_contract
         FROM raddle_jobs WHERE id=$1 AND source='shop' AND tenant='north'",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap()
}

impl Job {
    fn original(&self, wire: &Envelope) {
        assert_eq!(self.message_id, wire.id());
        assert_eq!(self.envelope, wire.to_vec().unwrap());
    }

    fn unowned(&self, status: &str) {
        assert_eq!(self.status, status);
        assert_eq!((self.owner, self.lease_until), (None, None));
    }
}

async fn count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn committed_delivery_ids_identify_each_original_across_scope_sizes(pool: PgPool) {
    let observer = peer(&pool).await;
    let store = Store::new(pool.clone());
    let at = now(&pool).await;
    let empty = Envelope::encode(&Order(0)).unwrap();
    let mut scope = store.begin().await.unwrap();
    assert!(
        scope
            .stage("shop", "north", &empty, &[])
            .await
            .unwrap()
            .is_empty()
    );
    scope.commit(at).await.unwrap();
    assert_eq!(count(&observer).await, 0);

    let mut total = 0;
    for size in [1, 3] {
        let mut scope = store.begin().await.unwrap();
        let mut staged = Vec::new();
        for number in 0..size {
            let wire = Envelope::encode(&Order(number)).unwrap();
            let ids = scope
                .stage(
                    "shop",
                    "north",
                    &wire,
                    &[
                        Delivery::new(DeliveryKind::Local, "orders", at),
                        Delivery::new(DeliveryKind::Remote, "publish", at),
                    ],
                )
                .await
                .unwrap();
            assert_eq!(ids.len(), 2);
            staged.push((wire, ids));
        }
        assert_eq!(count(&observer).await, total);
        scope.commit(at).await.unwrap();
        total += 2 * i64::from(size);
        assert_eq!(count(&observer).await, total);
        for (wire, ids) in staged {
            for (id, kind, destination) in
                [(ids[0], "local", "orders"), (ids[1], "remote", "publish")]
            {
                let job = read(&observer, id).await;
                job.original(&wire);
                job.unowned("ready");
                assert_eq!(
                    (job.kind.as_str(), job.destination.as_str()),
                    (kind, destination)
                );
            }
        }
    }
    observer.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn each_execution_releases_only_its_committed_owner_and_keeps_the_sibling(pool: PgPool) {
    let observer = peer(&pool).await;
    let store = Store::new(pool.clone());
    let at = now(&pool).await;
    let mut scope = store.begin().await.unwrap();
    let mut originals = Vec::new();
    for number in 1..=4 {
        let wire = Envelope::encode(&Order(number)).unwrap();
        let mut routes = vec![Delivery::new(DeliveryKind::Local, "orders", at)];
        if number == 1 {
            routes.push(Delivery::new(DeliveryKind::Local, "audit", at));
        }
        let ids = scope.stage("shop", "north", &wire, &routes).await.unwrap();
        originals.push((wire, ids));
    }
    scope.commit(at).await.unwrap();
    let sibling_id = originals[0].1[1];
    let sibling = read(&observer, sibling_id).await;
    sibling.original(&originals[0].0);
    sibling.unowned("ready");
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
    // One bounded claim page, but ordinary execution commits per delivery.
    for (wire, ids) in originals {
        let claim = claims.iter().find(|claim| claim.id() == ids[0]).unwrap();
        let active = read(&observer, ids[0]).await;
        active.original(&wire);
        assert_eq!(active.status, "active");
        assert!(active.owner.is_some() && active.lease_until.is_some());
        let effect = Delivery::new(DeliveryKind::Remote, "receipt", at);
        let mut execution = store.execution(claim, at).await.unwrap();
        execution
            .stage("shop", "north", &wire, std::slice::from_ref(&effect))
            .await
            .unwrap();
        let before = count(&observer).await;
        execution.rollback().await.unwrap();
        assert_eq!(count(&observer).await, before);
        assert_eq!(read(&observer, ids[0]).await, active);
        let mut execution = store.execution(claim, at).await.unwrap();
        let receipt = execution
            .stage("shop", "north", &wire, &[effect])
            .await
            .unwrap()[0];
        assert_eq!(read(&observer, ids[0]).await, active);
        execution.commit(now(&observer).await).await.unwrap();
        let completed = read(&observer, ids[0]).await;
        completed.original(&wire);
        completed.unowned("completed");
        assert_eq!(count(&observer).await, before + 1);
        read(&observer, receipt).await.original(&wire);
        assert_eq!(read(&observer, sibling_id).await, sibling);
        assert!(matches!(
            store.execution(claim, at).await,
            Err(Error::StaleClaim)
        ));
    }
    observer.close().await;
}

async fn sweep(store: &Store, expected: u32) {
    let page = store
        .recover_stale_inbox("north", "orders", None, 1)
        .await
        .unwrap();
    assert_eq!(
        (page.examined, page.released, page.dead_lettered),
        (expected, expected, 0)
    );
    assert!(page.next.is_none());
}

async fn past(pool: &PgPool, deadline: DateTime<Utc>) {
    let delay = (deadline - now(pool).await).to_std().unwrap_or_default();
    assert!(delay < Duration::from_secs(20));
    tokio::time::sleep(delay + Duration::from_millis(20)).await;
    assert!(now(pool).await > deadline);
}

async fn take(pool: &PgPool, store: &Store, id: Uuid, wire: &Envelope) -> (Claim, Job) {
    let before = read(pool, id).await;
    before.unowned("ready");
    let at = now(pool).await;
    let claim = store
        .claim_for(DeliveryKind::Local, "orders", 1, LEASE, at)
        .await
        .unwrap()
        .remove(0);
    let job = read(pool, id).await;
    assert_eq!(claim.id(), id);
    assert_eq!(
        claim.envelope().unwrap().to_vec().unwrap(),
        wire.to_vec().unwrap()
    );
    job.original(wire);
    assert_eq!(job.status, "active");
    assert!(job.owner.is_some());
    assert_eq!(
        job.lease_until,
        Some(at + TimeDelta::from_std(LEASE).unwrap())
    );
    assert_eq!(job.generation, before.generation + 1);
    assert_eq!(job.attempts, before.attempts + 1);
    assert_eq!(job.available_at, before.available_at);
    assert_eq!(job.scheduled_contract, before.scheduled_contract);
    (claim, job)
}

async fn protected(pool: &PgPool, other: &Store, id: Uuid, job: &Job) {
    sweep(other, 0).await;
    assert!(
        other
            .claim_for(DeliveryKind::Local, "orders", 1, LEASE, now(pool).await)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(read(pool, id).await, *job);
    assert!(now(pool).await < job.lease_until.unwrap());
}

async fn expire(pool: &PgPool, other: &Store, id: Uuid, job: &Job) {
    protected(pool, other, id, job).await;
    past(pool, job.lease_until.unwrap()).await;
    assert_eq!(read(pool, id).await, *job);
    sweep(other, 1).await;
    let released = read(pool, id).await;
    released.unowned("ready");
    assert_eq!(
        (released.generation, released.attempts),
        (job.generation, job.attempts)
    );
    assert_eq!(released.envelope, job.envelope);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn recovered_inbox_claim_gets_a_fresh_stale_window(pool: PgPool) {
    let observer = peer(&pool).await;
    let first = Store::new(pool.clone());
    let second = Store::new(observer.clone());
    let wire = Envelope::encode(&Order(1)).unwrap();
    let at = now(&pool).await;
    let mut scope = first.begin().await.unwrap();
    let id = scope
        .stage(
            "shop",
            "north",
            &wire,
            &[Delivery::new(DeliveryKind::Local, "orders", at)],
        )
        .await
        .unwrap()[0];
    scope.commit(at).await.unwrap();
    let (old, initial) = take(&observer, &first, id, &wire).await;
    expire(&observer, &second, id, &initial).await;
    let (_, recovered) = take(&pool, &second, id, &wire).await;
    assert_ne!(initial.owner, recovered.owner);
    assert!(recovered.lease_until > initial.lease_until);
    assert!(matches!(
        first.execution(&old, now(&pool).await).await,
        Err(Error::StaleClaim)
    ));
    expire(&pool, &first, id, &recovered).await;
    let (_, final_claim) = take(&observer, &first, id, &wire).await;
    assert_eq!(final_claim.generation, initial.generation + 2);
    observer.close().await;
}

async fn wait_for_promotion(pool: &PgPool, store: &Store, id: Uuid, job: &Job) {
    job.unowned("ready");
    assert!(now(pool).await < job.available_at);
    sweep(store, 0).await;
    assert!(
        store
            .claim_for(DeliveryKind::Local, "orders", 1, LEASE, now(pool).await)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(read(pool, id).await, *job);
    past(pool, job.available_at).await;
    sweep(store, 0).await;
    assert_eq!(read(pool, id).await, *job);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn due_booking_and_scheduled_retry_get_fresh_stale_windows(pool: PgPool) {
    let observer = peer(&pool).await;
    let first = Store::new(pool.clone());
    let second = Store::new(observer.clone());
    let wire = Envelope::encode(&Order(2)).unwrap();
    let at = now(&pool).await;
    let due = at + TimeDelta::seconds(7);
    let mut scope = first.begin().await.unwrap();
    let id = scope
        .stage_scheduled(
            "shop",
            "north",
            &wire,
            &[Delivery::new(DeliveryKind::Local, "orders", due)],
        )
        .await
        .unwrap()[0];
    scope.commit(at).await.unwrap();
    let booked = read(&observer, id).await;
    booked.original(&wire);
    assert_eq!(booked.scheduled_contract.as_deref(), Some(Order::NAME));
    assert_eq!(booked.available_at, due);
    wait_for_promotion(&observer, &second, id, &booked).await;
    let (promoted, active) = take(&observer, &first, id, &wire).await;
    assert!(active.lease_until.unwrap() > due + TimeDelta::from_std(LEASE).unwrap());
    protected(&observer, &second, id, &active).await;
    let delay = Duration::from_secs(3);
    let policy = RetryPolicy::try_new(delay, delay, Duration::from_secs(1)).unwrap();
    first
        .fail(
            &promoted,
            FailureDisposition::Retry,
            policy,
            "retry",
            now(&pool).await,
        )
        .await
        .unwrap();
    let retry = read(&observer, id).await;
    retry.original(&wire);
    assert_eq!(
        (retry.generation, retry.attempts),
        (active.generation, active.attempts)
    );
    wait_for_promotion(&observer, &second, id, &retry).await;
    let (_, next) = take(&pool, &second, id, &wire).await;
    assert_ne!(active.owner, next.owner);
    assert!(next.lease_until > active.lease_until);
    assert!(matches!(
        first.execution(&promoted, now(&pool).await).await,
        Err(Error::StaleClaim)
    ));
    expire(&pool, &first, id, &next).await;
    observer.close().await;
}
