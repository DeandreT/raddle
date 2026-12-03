//! Archive lifecycle through the normal PostgreSQL store.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{
    DeadLetterAction, DeadLetterArchiveFilter, DeadLetterHistoryQuery, DeadLetterQuery,
    DeadLetterSelection, Delivery, DeliveryKind, FailureDisposition, JobStatus, RetryPolicy, Store,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Deserialize, Serialize)]
struct Failed(u32);

impl WireMessage for Failed {
    const NAME: &'static str = "archive.failed";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn archive_hides_custody_until_restore_and_retention_targets_only_old_archives(pool: PgPool) {
    // Populate the previous schema before applying the archive migration.
    let mut previous = sqlx::migrate!();
    previous.migrations = std::borrow::Cow::Owned(
        previous
            .iter()
            .filter(|migration| migration.version < 20261203075000)
            .cloned()
            .collect(),
    );
    previous.run(&pool).await.unwrap();
    let store = Store::new(pool.clone());
    let now = Utc::now();
    let route = Delivery::new(DeliveryKind::Local, "orders", now);
    let mut scope = store.begin().await.unwrap();
    let mut jobs = Vec::new();
    for (number, tenant) in [(1, "a"), (2, "a"), (3, "a"), (4, "a"), (5, "b")] {
        let message = Envelope::encode(&Failed(number)).unwrap();
        let id = scope
            .stage_received("source", tenant, &message, std::slice::from_ref(&route))
            .await
            .unwrap()[0];
        jobs.push((id, message));
    }
    scope.commit(now).await.unwrap();
    let claims = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            5,
            Duration::from_secs(30),
            now,
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), jobs.len());
    for (index, claim) in claims.iter().enumerate() {
        let group = if index == 3 { "class-b" } else { "class-a" };
        store
            .fail(
                claim,
                FailureDisposition::Reject,
                RetryPolicy::default(),
                group,
                now,
            )
            .await
            .unwrap();
    }
    store.migrate().await.unwrap();

    let filter = DeadLetterSelection {
        failure_group: Some("class-a"),
        ..DeadLetterSelection::default()
    };
    let initial = store.summarize_dead_letters("a", &filter).await.unwrap();
    assert_eq!(initial.matched, 3);
    let apply = async |page: &raddle_postgres::DeadLetterSummaryPage, action| {
        page.apply("a", action, "operator", "fixture", now)
            .await
            .unwrap()
    };
    assert_eq!(apply(&initial, DeadLetterAction::Archive).await.changed, 3);
    assert_eq!(apply(&initial, DeadLetterAction::Archive).await.changed, 0);
    assert_eq!(store.statistics("a").await.unwrap().dead, 1);
    assert_eq!(store.statistics("b").await.unwrap().dead, 1);
    let search = store
        .search_dead_letters(
            "a",
            &DeadLetterQuery {
                limit: 10,
                after: 0,
                destination: None,
                contract: None,
                error_code: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        search.items.iter().map(|job| job.id).collect::<Vec<_>>(),
        [jobs[3].0]
    );
    assert_eq!(
        store
            .summarize_dead_letters("a", &filter)
            .await
            .unwrap()
            .matched,
        0
    );
    assert!(
        !store
            .replay("a", jobs[0].0, "operator", "blocked", now)
            .await
            .unwrap()
    );
    let archives = store
        .summarize_dead_letters_in(
            "a",
            &DeadLetterSelection {
                replayable: Some(false),
                ..filter
            },
            DeadLetterArchiveFilter::Archived,
        )
        .await
        .unwrap();
    assert_eq!(archives.matched, 3);
    assert_eq!(archives.archived_jobs().count(), 3);
    assert_eq!(apply(&archives, DeadLetterAction::Replay).await.changed, 0);
    let any = store
        .summarize_dead_letters_in(
            "a",
            &DeadLetterSelection::default(),
            DeadLetterArchiveFilter::Any,
        )
        .await
        .unwrap();
    assert_eq!((any.matched, any.archived_jobs().count()), (4, 3));

    let message_ids = [jobs[0].1.id()];
    let chosen = DeadLetterSelection {
        message_ids: &message_ids,
        ..filter
    };
    let restore = store
        .summarize_dead_letters_in("a", &chosen, DeadLetterArchiveFilter::Archived)
        .await
        .unwrap();
    assert_eq!(apply(&restore, DeadLetterAction::Restore).await.changed, 1);
    assert_eq!(apply(&restore, DeadLetterAction::Restore).await.changed, 0);
    for action in [DeadLetterAction::Replay, DeadLetterAction::Discard] {
        assert_eq!(
            apply(&initial, action).await.changed,
            0,
            "old preview survives archive/restore"
        );
    }
    let restored = store.summarize_dead_letters("a", &chosen).await.unwrap();
    assert_eq!((restored.matched, restored.archived_jobs().count()), (1, 0));
    assert_eq!(apply(&restored, DeadLetterAction::Replay).await.changed, 1);
    assert!(
        store
            .discard_dead_letter("a", jobs[1].0, "operator", "direct discard", now)
            .await
            .unwrap()
    );

    let (remaining, archived_at) = archives
        .archived_jobs()
        .find(|(id, _)| *id == jobs[2].0)
        .unwrap();
    let expire = async |tenant, cutoff| {
        store
            .expire_archived_dead_letters(tenant, cutoff, 1, "operator", "retention")
            .await
    };
    assert_eq!(expire("a", archived_at).await.unwrap(), 0);
    assert_eq!(
        expire("b", archived_at + TimeDelta::days(1)).await.unwrap(),
        0
    );

    // A refused audit rolls back retirement; the old archive remains retryable.
    sqlx::raw_sql(
        "CREATE FUNCTION deny_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RETURN NULL; END $$;
         CREATE TRIGGER deny_expiry BEFORE INSERT ON raddle_dead_letter_archive_audit
         FOR EACH ROW WHEN (NEW.action='expire') EXECUTE FUNCTION deny_expiry();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let cutoff = archived_at + TimeDelta::days(1);
    assert!(expire("a", cutoff).await.is_err());
    assert_eq!(
        store.inspect("a", remaining).await.unwrap().unwrap().status,
        JobStatus::Dead
    );
    sqlx::query("DROP TRIGGER deny_expiry ON raddle_dead_letter_archive_audit")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(expire("a", cutoff).await.unwrap(), 1);
    assert_eq!(expire("a", cutoff).await.unwrap(), 0);
    assert_eq!(
        store.inspect("a", remaining).await.unwrap().unwrap().status,
        JobStatus::Discarded
    );
    assert_eq!(
        store.inspect("a", jobs[3].0).await.unwrap().unwrap().status,
        JobStatus::Dead
    );
    assert_eq!(
        store.inspect("b", jobs[4].0).await.unwrap().unwrap().status,
        JobStatus::Dead
    );
    let mut scope = store.begin().await.unwrap();
    assert_eq!(
        scope
            .stage_received("source", "a", &jobs[2].1, &[route])
            .await
            .unwrap(),
        [remaining]
    );
    scope.commit(now).await.unwrap();
    let history = store
        .dead_letter_history(
            "a",
            &DeadLetterHistoryQuery {
                after: 0,
                limit: 10,
                job_id: Some(remaining),
                failure_group: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(history.items.len(), 1);
    let counts: Vec<(String, i64)> = sqlx::query_as(
        "SELECT action,count(*) FROM raddle_dead_letter_archive_audit GROUP BY action ORDER BY action",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(
        counts,
        [
            ("archive".into(), 3),
            ("expire".into(), 1),
            ("restore".into(), 1)
        ]
    );
}
