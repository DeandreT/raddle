//! PostgreSQL migration and cross-process grouped execution recovery.
#![allow(clippy::unwrap_used)]

use std::process::Stdio;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::grouping::{Grouping, Mode};
use raddle_postgres::{Delivery, DeliveryKind, Store};
use serde::{Deserialize, Serialize};
use sqlx::{ConnectOptions, PgPool};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Message(i32);
impl WireMessage for Message {
    const NAME: &'static str = "test.grouped-custody";
    const VERSION: u32 = 1;
}

async fn stage(store: &Store, value: i32, grouping: &Grouping) -> Uuid {
    let original = Envelope::encode(&Message(value)).unwrap();
    let final_envelope = original
        .clone()
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("")), None))
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "orders", Utc::now());
    let id = scope
        .stage_grouped(
            "source",
            &original,
            &[],
            grouping
                .prepare("tenant", &final_envelope, &delivery, false)
                .unwrap(),
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    id
}

#[tokio::test]
async fn grouped_subprocess_custody_probe() {
    let Ok(database_url) = std::env::var("RADDLE_GROUPED_PROCESS_TEST_URL") else {
        return;
    };
    let pool = PgPool::connect(&database_url).await.unwrap();
    let store = Store::new(pool);
    let grouped = Grouping::new("orders", 1, Mode::Direct).unwrap();
    let mut claims = store
        .claim_grouped_for("orders", &grouped, 1, Duration::from_secs(2))
        .await
        .unwrap();
    let claim = claims.pop().unwrap();
    let mut scope = store.execution(&claim, Utc::now()).await.unwrap();
    sqlx::query("INSERT INTO business VALUES (1)")
        .execute(scope.connection())
        .await
        .unwrap();
    println!("GROUPED_FIXTURE_HANDLER_ENTERED");
    // The parent kills this process after checking the independent claimant.
    std::future::pending::<()>().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn expired_owner_cannot_overlap_and_process_death_allows_real_takeover(pool: PgPool) {
    let store = Store::new(pool.clone());
    let group = Grouping::new("orders", 1, Mode::Direct).unwrap();
    sqlx::query("CREATE TABLE business(id integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let first = stage(&store, 1, &group).await;
    let next = stage(&store, 2, &group).await;
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "grouped_subprocess_custody_probe", "--nocapture"])
        .env(
            "RADDLE_GROUPED_PROCESS_TEST_URL",
            pool.connect_options().to_url_lossy().as_str(),
        )
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let line = output.next_line().await.unwrap().unwrap();
            if line.contains("GROUPED_FIXTURE_HANDLER_ENTERED") {
                break;
            }
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        store
            .claim_grouped_for("orders", &group, 2, Duration::from_secs(10))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .inspect("tenant", next)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        0
    );
    child.kill().await.unwrap();
    let claims = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let claims = store
                .claim_grouped_for("orders", &group, 2, Duration::from_secs(10))
                .await
                .unwrap();
            if !claims.is_empty() {
                break claims;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].id(), first);
    assert_eq!(
        store
            .inspect("tenant", first)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        2
    );
    let mut scope = store.execution(&claims[0], Utc::now()).await.unwrap();
    sqlx::query("INSERT INTO business VALUES (1)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM business")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn grouping_migration_keeps_legacy_bytes_and_refuses_lossy_downgrade(pool: PgPool) {
    static MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!();
    let mut baseline = sqlx::migrate::Migrator::DEFAULT;
    baseline.migrations = MIGRATIONS
        .iter()
        .filter(|migration| migration.version < 20261203040000)
        .cloned()
        .collect::<Vec<_>>()
        .into();
    baseline.run(&pool).await.unwrap();
    let envelope = Envelope::encode(&Message(1)).unwrap().to_vec().unwrap();
    let id = Uuid::new_v4();
    sqlx::query("INSERT INTO raddle_jobs (id,source,tenant,destination,kind,message_id,envelope,fingerprint,available_at,max_attempts) \
                VALUES ($1,'legacy','tenant','legacy','local',$1,$2,$3,clock_timestamp(),5)")
        .bind(id).bind(&envelope).bind(&[42_u8; 32][..]).execute(&pool).await.unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    MIGRATIONS.undo(&pool, 202611080011).await.unwrap();
    store.migrate().await.unwrap();
    let (wire, fingerprint, domain): (Vec<u8>, Vec<u8>, Option<String>) =
        sqlx::query_as("SELECT envelope,fingerprint,grouping_domain FROM raddle_jobs WHERE id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(wire, envelope);
    assert_eq!(fingerprint, [42; 32]);
    assert!(domain.is_none());
    let grouped = stage(
        &store,
        2,
        &Grouping::new("orders", 1, Mode::Direct).unwrap(),
    )
    .await;
    assert!(MIGRATIONS.undo(&pool, 202611080011).await.is_err());
    store.migrate().await.unwrap();
    assert!(store.inspect("tenant", grouped).await.unwrap().is_some());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn grouped_policy_uses_database_time_for_begin_execution_and_recovery(pool: PgPool) {
    let store = Store::new(pool.clone());
    let grouping = Grouping::new("orders", 1, Mode::Policy).unwrap();
    let first = stage(&store, 1, &grouping).await;
    let second = stage(&store, 2, &grouping).await;
    let behind = Utc::now() - TimeDelta::days(7);
    let ahead = Utc::now() + TimeDelta::days(7);
    let lease = Duration::from_secs(15);
    let claim = store
        .claim_grouped_for("orders", &grouping, 1, lease)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.id(), first);
    assert_eq!(
        store
            .begin_policy_attempt(&claim, lease, ahead)
            .await
            .unwrap(),
        1
    );
    let live: bool = sqlx::query_scalar(
        "SELECT lease_until > clock_timestamp() AND lease_until < clock_timestamp()+interval '1 minute' FROM raddle_jobs WHERE id=$1",
    ).bind(first).fetch_one(&pool).await.unwrap();
    assert!(live);
    store
        .policy_execution(&claim, ahead)
        .await
        .unwrap()
        .rollback()
        .await
        .unwrap();

    sqlx::query(
        "UPDATE raddle_jobs SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1",
    )
    .bind(first)
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        store.policy_execution(&claim, behind).await,
        Err(raddle_postgres::Error::StaleClaim)
    ));
    sqlx::query("UPDATE raddle_jobs SET expires_at=NULL WHERE id=$1")
        .bind(first)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        !store
            .recover_policy_uncertain(
                "tenant",
                first,
                raddle_postgres::endpoint_policies::PolicyRecovery::RolledBack,
                "tester",
                "confirmed",
                ahead,
            )
            .await
            .unwrap()
    );
    store
        .settle_policy(
            &claim,
            raddle_postgres::endpoint_policies::PolicySettlement::Discard,
            ahead,
        )
        .await
        .unwrap();
    drop(claim);

    let next = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if let Some(claim) = store
                .claim_grouped_for("orders", &grouping, 1, lease)
                .await
                .unwrap()
                .pop()
            {
                break claim;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(next.id(), second);
    sqlx::query(
        "UPDATE raddle_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1",
    )
    .bind(second)
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        store.begin_policy_attempt(&next, lease, behind).await,
        Err(raddle_postgres::Error::StaleClaim)
    ));
    assert_eq!(
        store
            .inspect("tenant", second)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        0
    );
}
