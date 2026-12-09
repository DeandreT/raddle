//! Native ingress metadata must survive a populated PostgreSQL upgrade.
#![allow(clippy::unwrap_used)]

use std::borrow::Cow;
use std::time::Duration;

use chrono::Utc;
use raddle::KafkaRecordCoordinates;
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind, Store};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgPool, migrate::Migrator};
use uuid::Uuid;

const COORDINATES_MIGRATION: i64 = 202612030001;
const DESTINATION: &str = "orders";

#[derive(Deserialize, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "orders.kafka";
    const VERSION: u32 = 1;
}

async fn journal(pool: &PgPool) -> Vec<(i64, bool, Vec<u8>)> {
    sqlx::query_as("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn populated_upgrade_preserves_custody_and_first_native_coordinates(pool: PgPool) {
    let migrations = sqlx::migrate!();
    let predecessor = Migrator {
        migrations: Cow::Owned(
            migrations
                .iter()
                .filter(|migration| migration.version != COORDINATES_MIGRATION)
                .cloned()
                .collect(),
        ),
        ..Migrator::DEFAULT
    };
    predecessor.run(&pool).await.unwrap();

    let now = Utc::now();
    let legacy = Envelope::encode(&Order(1)).unwrap();
    let legacy_id = Uuid::new_v4();
    let before_row: Value = sqlx::query_scalar(
        "INSERT INTO raddle_jobs
            (id,source,tenant,destination,kind,message_id,envelope,fingerprint,available_at,max_attempts)
         VALUES ($1,'broker','tenant',$2,'local',$3,$4,$5,$6,3)
         RETURNING to_jsonb(raddle_jobs)",
    )
    .bind(legacy_id)
    .bind(DESTINATION)
    .bind(legacy.id())
    .bind(legacy.to_vec().unwrap())
    .bind(vec![0_u8; 32])
    .bind(now)
    .fetch_one(&pool)
    .await
    .unwrap();
    let before = journal(&pool).await;
    assert!(
        before
            .iter()
            .any(|(version, _, _)| *version == 20261207100000)
    );
    assert!(
        before
            .iter()
            .map(|(id, success, checksum)| {
                assert!(*success);
                (*id, checksum.as_slice())
            })
            .eq(predecessor
                .iter()
                .filter(|migration| !migration.migration_type.is_down_migration())
                .map(|migration| (migration.version, migration.checksum.as_ref())))
    );

    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let after = journal(&pool).await;
    let incoming = migrations
        .iter()
        .find(|migration| migration.version == COORDINATES_MIGRATION)
        .unwrap();
    let mut expected = before;
    expected.push((COORDINATES_MIGRATION, true, incoming.checksum.to_vec()));
    expected.sort_unstable_by_key(|(id, _, _)| *id);
    assert_eq!(after, expected);

    let after_row: Value = sqlx::query_scalar(
        "SELECT to_jsonb(job) - 'kafka_topic' - 'kafka_partition' - 'kafka_offset'
         FROM raddle_jobs job WHERE id=$1",
    )
    .bind(legacy_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(after_row, before_row);
    store.migrate().await.unwrap();
    assert_eq!(journal(&pool).await, after);

    let envelope = Envelope::encode(&Order(2)).unwrap();
    let delivery = [Delivery::new(DeliveryKind::Local, DESTINATION, now)];
    let first = KafkaRecordCoordinates::try_new("orders", 1, 4).unwrap();
    let duplicate = KafkaRecordCoordinates::try_new("orders", 1, 5).unwrap();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage_received_kafka("broker", "tenant", &envelope, &delivery, &duplicate)
        .await
        .unwrap();
    scope.rollback().await.unwrap();

    let mut scope = store.begin().await.unwrap();
    let jobs = scope
        .stage_received_kafka("broker", "tenant", &envelope, &delivery, &first)
        .await
        .unwrap();
    scope.commit(now).await.unwrap();

    let reopened_store = Store::new(pool);
    let mut scope = reopened_store.begin().await.unwrap();
    let repeated = scope
        .stage_received_kafka("broker", "tenant", &envelope, &delivery, &duplicate)
        .await
        .unwrap();
    assert_eq!(repeated, jobs);
    scope.commit(now).await.unwrap();

    let claims = reopened_store
        .claim_for(
            DeliveryKind::Local,
            DESTINATION,
            3,
            Duration::from_secs(10),
            now,
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), 2);
    let old = claims.iter().find(|claim| claim.id() == legacy_id).unwrap();
    assert_eq!(old.kafka_coordinates(), None);
    assert_eq!(
        old.envelope().unwrap().to_vec().unwrap(),
        legacy.to_vec().unwrap()
    );
    let new = claims.iter().find(|claim| claim.id() == jobs[0]).unwrap();
    assert_eq!(new.tenant(), "tenant");
    assert_eq!(new.source(), "broker");
    assert_eq!(new.kafka_coordinates(), Some(&first));
    assert_eq!(
        new.envelope().unwrap().to_vec().unwrap(),
        envelope.to_vec().unwrap()
    );
}
