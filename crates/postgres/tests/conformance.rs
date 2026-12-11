//! Shared custody invariants against a real, isolated PostgreSQL database.
#![allow(clippy::unwrap_used)]

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind, Error, Store};
use raddle_testkit::conformance::{self, CustodyProbe, CustodyResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

struct Probe(Store);
impl CustodyProbe for Probe {
    type Error = Error;
    async fn stage(&self, tenant: &str, envelope: &Envelope) -> Result<CustodyResult, Error> {
        let mut scope = self.0.begin().await?;
        match scope
            .stage(
                "conformance",
                tenant,
                envelope,
                &[Delivery::new(
                    DeliveryKind::Local,
                    "test",
                    envelope.created_at(),
                )],
            )
            .await
        {
            Ok(ids) => {
                scope.commit(Utc::now()).await?;
                Ok(CustodyResult::Accepted(ids[0]))
            }
            Err(Error::IdentityConflict) => {
                scope.rollback().await?;
                Ok(CustodyResult::Conflict)
            }
            Err(error) => Err(error),
        }
    }
}
#[derive(Serialize, Deserialize)]
struct Message(u32);
impl WireMessage for Message {
    const NAME: &'static str = "test.conformance";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn shared_custody_contract(pool: PgPool) {
    let original = Envelope::encode(&Message(1)).unwrap();
    let changed =
        Envelope::with_identity(original.id(), original.created_at(), &Message(2)).unwrap();
    conformance::verify_custody(&Probe(Store::new(pool)), &original, &changed)
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn upgrade_from_initial_schema_preserves_queued_work(pool: PgPool) {
    let mut initial = sqlx::migrate!();
    initial.migrations = std::borrow::Cow::Owned(initial.iter().take(1).cloned().collect());
    initial.run(&pool).await.unwrap();

    // Seed the first schema directly: current admission needs grouping tables
    // that are only available after the upgrade.
    let job_id = Uuid::new_v4();
    let original = Envelope::encode(&Message(42)).unwrap();
    let wire = original.to_vec().unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "test", original.created_at());
    let mut fingerprint = Sha256::new();
    fingerprint.update(&wire);
    fingerprint.update(
        serde_json::to_vec(&(
            delivery.available_at,
            delivery.expires_at,
            &delivery.partition_key,
            delivery.max_attempts,
        ))
        .unwrap(),
    );
    sqlx::query(
        "INSERT INTO raddle_jobs
         (id, source, tenant, destination, kind, message_id, envelope, fingerprint,
          partition_key, available_at, expires_at, max_attempts)
         VALUES ($1, 'conformance', 'conformance-a', $2, 'local', $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(job_id)
    .bind(&delivery.destination)
    .bind(original.id())
    .bind(&wire)
    .bind(fingerprint.finalize().to_vec())
    .bind(&delivery.partition_key)
    .bind(delivery.available_at)
    .bind(delivery.expires_at)
    .bind(delivery.max_attempts as i32)
    .execute(&pool)
    .await
    .unwrap();

    let store = Store::new(pool);
    store.migrate().await.unwrap();
    let claims = store
        .claim(
            DeliveryKind::Local,
            1,
            std::time::Duration::from_secs(30),
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    let claim = &claims[0];
    assert_eq!(claim.id(), job_id);
    assert_eq!(claim.source(), "conformance");
    assert_eq!(claim.tenant(), "conformance-a");
    assert_eq!(claim.destination(), delivery.destination);
    let claimed = claim.envelope().unwrap();
    assert_eq!(claimed.id(), original.id());
    assert_eq!(claimed.to_vec().unwrap(), wire);
    assert_eq!(claimed.decode::<Message>().unwrap().0, 42);
    let debug = format!("{claim:?}");
    assert!(!debug.contains("envelope"));
    assert!(!debug.contains("tenant"));
    store.migrate().await.unwrap();
}
