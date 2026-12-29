//! Dead-letter selection, migration compatibility and replay.
#![allow(clippy::unwrap_used)]

use std::{borrow::Cow, collections::BTreeMap};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    DeadLetterSelection, Delivery, DeliveryKind, Error, HandlerFailure, JobStatus, RetryPolicy,
    Store, Worker,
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

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn edited_replay_preserves_ordinary_and_recovered_admission(pool: PgPool) {
    const EDIT_MIGRATION: i64 = 20261203202000;
    let mut predecessor = sqlx::migrate!();
    let incoming = predecessor
        .iter()
        .find(|migration| migration.version == EDIT_MIGRATION)
        .unwrap()
        .checksum
        .to_vec();
    predecessor.migrations = Cow::Owned(
        predecessor
            .iter()
            .filter(|migration| migration.version != EDIT_MIGRATION)
            .cloned()
            .collect(),
    );
    predecessor.run(&pool).await.unwrap();
    let mut expected = migration_checksums(&pool).await;
    assert!(
        !expected
            .iter()
            .any(|(version, _)| *version == EDIT_MIGRATION)
    );

    let store = Store::new(pool.clone());
    sqlx::query("CREATE TABLE corrected_effects(body text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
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
    let original = || {
        Envelope::encode(&Failed {
            private: "bad".into(),
        })
        .unwrap()
        .with_header("key".into(), "retained".into())
        .unwrap()
    };
    let ordinary = original();
    let recovered = original();
    let delivery = Delivery::new(DeliveryKind::Local, "orders", Utc::now());
    let deliveries = std::slice::from_ref(&delivery);
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage("upstream", "tenant", &ordinary, deliveries)
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let diagnostics = BTreeMap::from([("native-reason".into(), "rejected".into())]);
    let recovered_id = store
        .recover_dead_letter("native-error", "tenant", "orders", &recovered, &diagnostics)
        .await
        .unwrap();
    let fingerprint = || async {
        sqlx::query_scalar::<_, Vec<u8>>("SELECT fingerprint FROM raddle_jobs WHERE id=$1")
            .bind(recovered_id)
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let original_fingerprint = fingerprint().await;
    assert!(
        store
            .replay(
                "tenant",
                recovered_id,
                "operator",
                "try original",
                Utc::now()
            )
            .await
            .unwrap()
    );
    assert_eq!(worker.run_once(1).await.unwrap(), 1);

    store.migrate().await.unwrap();
    expected.push((EDIT_MIGRATION, incoming));
    expected.sort_by_key(|(version, _)| *version);
    assert_eq!(migration_checksums(&pool).await, expected);
    eprintln!(
        "retained {} installed SQLx versions and checksums; added only {EDIT_MIGRATION}",
        expected.len() - 1
    );

    let edit = |tenant, id, value| {
        store.edit_and_replay_dead_letter(
            tenant,
            id,
            json!({ "private": value }),
            "operator",
            "correct bad input",
            Utc::now(),
        )
    };
    assert!(
        !edit("other-tenant", recovered_id, "wrong tenant")
            .await
            .unwrap()
    );
    sqlx::query("ALTER TABLE raddle_replay_audit ADD CONSTRAINT fixture_reject_new_audit CHECK (false) NOT VALID")
        .execute(&pool)
        .await
        .unwrap();
    assert!(edit("tenant", recovered_id, "rolled back").await.is_err());
    let failed_edit: (String, Vec<u8>, Option<Vec<u8>>) =
        sqlx::query_as("SELECT status,envelope,admitted_envelope FROM raddle_jobs WHERE id=$1")
            .bind(recovered_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        failed_edit,
        ("dead".into(), recovered.to_vec().unwrap(), None)
    );
    sqlx::query("ALTER TABLE raddle_replay_audit DROP CONSTRAINT fixture_reject_new_audit")
        .execute(&pool)
        .await
        .unwrap();
    let (first, second) = tokio::join!(
        edit("tenant", ids[0], "ordinary corrected"),
        edit("tenant", ids[0], "ordinary corrected")
    );
    assert_ne!(first.unwrap(), second.unwrap());
    assert!(
        edit("tenant", recovered_id, "recovered corrected")
            .await
            .unwrap()
    );

    let mut scope = store.begin().await.unwrap();
    assert_eq!(
        scope
            .stage("upstream", "tenant", &ordinary, deliveries)
            .await
            .unwrap(),
        ids
    );
    assert_eq!(
        scope
            .stage_received("upstream", "tenant", &ordinary, deliveries)
            .await
            .unwrap(),
        ids
    );
    scope.commit(Utc::now()).await.unwrap();
    let corrected_recovered = Envelope::from_parts(
        recovered.metadata(),
        json!({"private":"recovered corrected"}),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        store
            .recover_dead_letter("native-error", "tenant", "orders", &recovered, &diagnostics)
            .await
            .unwrap(),
        recovered_id
    );
    assert!(matches!(
        store
            .recover_dead_letter(
                "native-error",
                "tenant",
                "orders",
                &corrected_recovered,
                &diagnostics
            )
            .await,
        Err(Error::IdentityConflict)
    ));
    assert!(matches!(
        store
            .recover_dead_letter(
                "native-error",
                "tenant",
                "orders",
                &recovered,
                &BTreeMap::new()
            )
            .await,
        Err(Error::IdentityConflict)
    ));
    assert_eq!(worker.run_once(2).await.unwrap(), 2);
    assert_eq!(worker.run_once(2).await.unwrap(), 0);
    assert_eq!(
        store
            .recover_dead_letter("native-error", "tenant", "orders", &recovered, &diagnostics)
            .await
            .unwrap(),
        recovered_id
    );

    let effects: Vec<String> =
        sqlx::query_scalar("SELECT body FROM corrected_effects ORDER BY body")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, ["ordinary corrected", "recovered corrected"]);
    let stored: (Vec<u8>, Vec<u8>) =
        sqlx::query_as("SELECT envelope,admitted_envelope FROM raddle_jobs WHERE id=$1")
            .bind(recovered_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        stored,
        (
            corrected_recovered.to_vec().unwrap(),
            recovered.to_vec().unwrap()
        )
    );
    assert_eq!(fingerprint().await, original_fingerprint);
    assert_eq!(
        store
            .recovered_dead_letter_diagnostics("tenant", recovered_id)
            .await
            .unwrap(),
        Some(diagnostics)
    );
    assert!(
        store
            .recovered_dead_letter_diagnostics("other-tenant", recovered_id)
            .await
            .unwrap()
            .is_none()
    );
    let audit: Vec<String> = sqlx::query_scalar(
        "SELECT reason FROM raddle_replay_audit WHERE job_id=$1 ORDER BY replayed_at",
    )
    .bind(recovered_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(audit, ["try original", "correct bad input"]);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn header_totals_follow_the_candidate_cursor_through_empty_pages(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let diagnostics = BTreeMap::new();
    let mut messages = Vec::new();
    let mut jobs = Vec::new();
    for value in ["red", "blue", "red", "Red", "red", "red"] {
        let envelope = Envelope::encode(&Failed {
            private: "bad".into(),
        })
        .unwrap()
        .with_header("color".into(), value.into())
        .unwrap();
        let recover =
            |tenant| store.recover_dead_letter("source", tenant, "orders", &envelope, &diagnostics);
        messages.push(envelope.id());
        jobs.push(recover("north").await.unwrap());
        if jobs.len() == 1 {
            recover("south").await.unwrap();
        }
    }
    sqlx::query("UPDATE raddle_jobs SET envelope=$1 WHERE id=$2")
        .bind(b"unreadable".as_slice())
        .bind(jobs[2])
        .execute(&pool)
        .await
        .unwrap();

    let mut selection = DeadLetterSelection {
        limit: 2,
        message_ids: &messages[..5],
        failure_group: Some("native-dead-letter"),
        header: Some(("color", "red")),
        ..Default::default()
    };
    // Each page is a live read. Only a missing cursor ends the scan.
    let mut pages = Vec::new();
    let mut selected = Vec::new();
    let mut total = 0_u64;
    loop {
        let page = store
            .summarize_dead_letters("north", &selection)
            .await
            .unwrap();
        pages.push((page.matched, page.unreadable));
        selected.extend(page.job_ids());
        total += u64::from(page.matched);
        assert_eq!(page.groups.len(), page.matched as usize);
        for group in page.groups {
            assert_eq!(group.failure_group, "native-dead-letter");
            assert_eq!(group.count, 1);
        }
        let Some(next) = page.next_after else { break };
        assert!(next > selection.after);
        selection.after = next;
    }
    assert_eq!(pages, [(1, 0), (0, 1), (1, 0)]);
    assert_eq!(total, 2);
    assert_eq!(selected, [jobs[0], jobs[4]]);
    selection.after = 0;
    selection.failure_group = Some("other");
    assert_eq!(
        store
            .summarize_dead_letters("north", &selection)
            .await
            .unwrap()
            .matched,
        0
    );
    let custody: (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE status='dead'), (SELECT count(*) FROM raddle_replay_audit) FROM raddle_jobs",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(custody, (7, 0));
}

async fn migration_checksums(pool: &PgPool) -> Vec<(i64, Vec<u8>)> {
    sqlx::query_as("SELECT version,checksum FROM _sqlx_migrations ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}
