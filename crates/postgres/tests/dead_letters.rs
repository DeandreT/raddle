//! Migration compatibility with already persisted legacy job states.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{
    DeadLetterHistoryQuery, Delivery, DeliveryKind, Error, FailureDisposition, JobStatus,
    RetryPolicy, Store,
};
use serde::{Deserialize, Serialize};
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
    let history = store
        .dead_letter_history(
            "tenant",
            &DeadLetterHistoryQuery {
                after: 0,
                limit: 1,
                job_id: Some(ids[3]),
                failure_group: None,
            },
        )
        .await
        .unwrap();
    assert!(
        history.items.is_empty(),
        "legacy failure time was not recorded"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn normal_failure_and_replay_retain_each_terminal_episode_without_crossing_tenants(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    let now = Utc::now();
    let envelope = Envelope::encode(&Failed {
        private: "payload is never in history".into(),
    })
    .unwrap();
    let mut scope = store.begin().await.unwrap();
    let stage = |destination| Delivery::new(DeliveryKind::Local, destination, now);
    let first = scope
        .stage("source", "tenant", &envelope, &[stage("inbox")])
        .await
        .unwrap()[0];
    let neighbor = scope
        .stage("source", "other", &envelope, &[stage("neighbor")])
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    let at = now + TimeDelta::seconds(1);
    let claim = async |name, at| {
        store
            .claim_for(DeliveryKind::Local, name, 1, Duration::from_secs(30), at)
            .await
            .unwrap()
            .pop()
            .unwrap()
    };
    let first_claim = claim("inbox", at).await;
    // The trigger shares the status transaction. A rollback must not record a
    // terminal episode or defeat the original claim.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("UPDATE raddle_jobs SET status='dead',last_error='rolled-back' WHERE id=$1")
        .bind(first)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    let failure = async |claim, at| {
        store
            .fail(
                &claim,
                FailureDisposition::Reject,
                RetryPolicy::default(),
                "bad-message",
                at,
            )
            .await
            .unwrap();
    };
    failure(first_claim.clone(), at).await;
    assert!(matches!(
        store
            .fail(
                &first_claim,
                FailureDisposition::Reject,
                RetryPolicy::default(),
                "bad-message",
                at
            )
            .await,
        Err(Error::StaleClaim),
    ));
    // A same-state write is not a new terminal transition, even below the
    // claim API. The page below must still contain exactly two episodes.
    sqlx::query("UPDATE raddle_jobs SET status='dead' WHERE id=$1")
        .bind(first)
        .execute(&pool)
        .await
        .unwrap();
    failure(claim("neighbor", at).await, at).await;
    assert!(
        !store
            .replay_dead_letter_bounded("other", first, "operator", "corrected", at)
            .await
            .unwrap()
    );
    assert!(
        store
            .replay_dead_letter_bounded("tenant", first, "operator", "corrected", at)
            .await
            .unwrap()
    );
    failure(claim("inbox", at).await, at).await;
    store
        .discard_dead_letter("tenant", first, "operator", "keep custody audit", at)
        .await
        .unwrap();

    let mut query = DeadLetterHistoryQuery {
        after: 0,
        limit: 1,
        job_id: Some(first),
        failure_group: Some("bad-message"),
    };
    let page = store.dead_letter_history("other", &query).await.unwrap();
    assert!(page.items.is_empty() && page.next_after.is_none());
    let page = store.dead_letter_history("tenant", &query).await.unwrap();
    assert_eq!(page.items.len(), 1);
    let entry = &page.items[0];
    assert_eq!(entry.message_id, envelope.id());
    assert_eq!(entry.job_id, first);
    assert_eq!(entry.failure_group, "bad-message");
    assert_eq!(entry.attempts, 1);
    query.after = page.next_after.unwrap();
    let next = store.dead_letter_history("tenant", &query).await.unwrap();
    assert_eq!(next.items.len(), 1);
    assert_eq!(next.items[0].job_id, first);
    assert!(next.items[0].sequence > entry.sequence && next.items[0].failed_at >= entry.failed_at);
    assert!(next.next_after.is_none());
    query.after = 0;
    query.job_id = None;
    let other = store.dead_letter_history("other", &query).await.unwrap();
    assert_eq!(other.items[0].job_id, neighbor);
    assert!(other.next_after.is_none());

    query.failure_group = Some("rolled-back");
    assert!(
        store
            .dead_letter_history("tenant", &query)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    query.failure_group = Some("bad-message");
    query.limit = 101;
    assert!(store.dead_letter_history("tenant", &query).await.is_err());
    assert!(sqlx::migrate!().undo(&pool, 202611080011).await.is_err());
}
