//! Migration compatibility with already persisted legacy job states.
#![allow(clippy::unwrap_used)]

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    DeadLetterQuery, Delivery, DeliveryKind, Error, HandlerFailure, JobStatus, RetryPolicy, Store,
    Worker,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Failed {
    private: String,
}

impl WireMessage for Failed {
    const NAME: &'static str = "migration.legacy";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn migration_upgrades_populated_four_state_schema_without_reclassifying_success(
    pool: PgPool,
) {
    let mut initial = sqlx::migrate!();
    initial.migrations = std::borrow::Cow::Owned(initial.iter().take(1).cloned().collect());
    initial.run(&pool).await.unwrap();
    let mut ids = Vec::new();
    for status in ["ready", "active", "completed", "dead"] {
        let id = Uuid::new_v4();
        let envelope = Envelope::encode(&Failed {
            private: format!("legacy-{status}"),
        })
        .unwrap();
        sqlx::query("INSERT INTO raddle_jobs(id,source,tenant,destination,kind,message_id,envelope,fingerprint,status,available_at,max_attempts) VALUES($1,'legacy','tenant','legacy','local',$2,$3,$4,$5,clock_timestamp(),5)")
            .bind(id).bind(envelope.id()).bind(envelope.to_vec().unwrap()).bind(vec![0u8;32]).bind(status)
            .execute(&pool).await.unwrap();
        ids.push(id);
    }
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    for (id, expected) in ids.iter().zip([
        JobStatus::Ready,
        JobStatus::Active,
        JobStatus::Completed,
        JobStatus::Dead,
    ]) {
        assert_eq!(
            store.inspect("tenant", *id).await.unwrap().unwrap().status,
            expected
        );
    }
    assert!(
        store
            .discard_dead_letter(
                "tenant",
                ids[3],
                "operator",
                "retire legacy dead delivery",
                Utc::now()
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .inspect("tenant", ids[3])
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Discarded
    );
    assert_eq!(store.statistics("tenant").await.unwrap().completed, 1);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn edited_replay_uses_corrected_body_without_changing_admission_identity(pool: PgPool) {
    let store = Store::new(pool.clone());
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    sqlx::query("CREATE TABLE corrected_effects(body text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    worker
        .handle::<Failed, _>("orders", Codecs::default(), |message, scope| {
            Box::pin(async move {
                if message.private == "bad" {
                    return Err(HandlerFailure::Reject);
                }
                sqlx::query("INSERT INTO corrected_effects VALUES($1)")
                    .bind(message.private)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Reject)?;
                Ok(())
            })
        })
        .unwrap();

    let original = Envelope::encode(&Failed {
        private: "bad".into(),
    })
    .unwrap()
    .with_header("key".into(), "retained".into())
    .unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "orders", Utc::now());
    let deliveries = std::slice::from_ref(&delivery);
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage("upstream", "tenant", &original, deliveries)
        .await
        .unwrap();
    let id = ids[0];
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let find_dead = || async {
        store
            .search_dead_letters(
                "tenant",
                &DeadLetterQuery {
                    limit: 1,
                    after: 0,
                    destination: Some("orders".into()),
                    contract: Some(Failed::NAME.into()),
                    error_code: None,
                },
            )
            .await
            .unwrap()
            .items
    };
    assert_eq!(
        find_dead().await[0].envelope.to_vec().unwrap(),
        original.to_vec().unwrap()
    );

    let edit = |tenant| {
        store.edit_and_replay_dead_letter(
            tenant,
            id,
            json!({"private":"corrected"}),
            "operator",
            "correct bad input",
            Utc::now(),
        )
    };
    assert!(!edit("other-tenant").await.unwrap());
    sqlx::query("ALTER TABLE raddle_replay_audit ADD CONSTRAINT fixture_block_audit CHECK (false)")
        .execute(&pool)
        .await
        .unwrap();
    assert!(edit("tenant").await.is_err());
    assert_eq!(
        find_dead().await[0].envelope.to_vec().unwrap(),
        original.to_vec().unwrap()
    );
    sqlx::query("ALTER TABLE raddle_replay_audit DROP CONSTRAINT fixture_block_audit")
        .execute(&pool)
        .await
        .unwrap();

    let (first, second) = tokio::join!(edit("tenant"), edit("tenant"));
    assert_ne!(first.unwrap(), second.unwrap());
    assert!(find_dead().await.is_empty());
    let mut scope = store.begin().await.unwrap();
    assert_eq!(
        scope
            .stage("upstream", "tenant", &original, deliveries)
            .await
            .unwrap(),
        ids
    );
    assert_eq!(
        scope
            .stage_received("upstream", "tenant", &original, deliveries)
            .await
            .unwrap(),
        ids
    );
    scope.commit(Utc::now()).await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let changed = Envelope::from_parts(
        original.metadata(),
        json!({"private":"corrected"}),
        Default::default(),
    )
    .unwrap();
    assert!(matches!(
        scope
            .stage_received("upstream", "tenant", &changed, deliveries)
            .await,
        Err(Error::IdentityConflict)
    ));
    scope.rollback().await.unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let job = store.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!(job.message_id, original.id());
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.attempts, 1);
    let effect: Vec<String> = sqlx::query_scalar("SELECT body FROM corrected_effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effect, ["corrected"]);
    let audit: Vec<(String, String)> =
        sqlx::query_as("SELECT actor,reason FROM raddle_replay_audit WHERE job_id=$1")
            .bind(id)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(audit, [("operator".into(), "correct bad input".into())]);
    let stored: Vec<u8> = sqlx::query_scalar("SELECT envelope FROM raddle_jobs WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, changed.to_vec().unwrap());
}
