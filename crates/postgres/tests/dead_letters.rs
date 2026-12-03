//! Migration compatibility with already persisted legacy job states.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{
    DeadLetterAction, DeadLetterHistoryQuery, DeadLetterSelection, DeadLetterTime, Delivery,
    DeliveryKind, Error, FailureDisposition, JobStatus, RetryPolicy, Store,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Failed {
    private: String,
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn selection_rechecks_explicit_replayability_at_confirmation(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    store.set_capacity("tenant", 1).await.unwrap();
    let envelope = Envelope::encode(&Failed {
        private: "secret".into(),
    })
    .unwrap();
    let mut scope = store.begin().await.unwrap();
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let expires = now + TimeDelta::seconds(5);
    let mut route = Delivery::new(DeliveryKind::Local, "orders", now);
    route.expires_at = Some(expires);
    let id = scope
        .stage("source", "tenant", &envelope, &[route])
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    let claim = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            1,
            Duration::from_secs(30),
            now,
        )
        .await
        .unwrap()
        .remove(0);
    store
        .fail(
            &claim,
            FailureDisposition::Reject,
            RetryPolicy::default(),
            "class-a",
            now,
        )
        .await
        .unwrap();
    let filter = DeadLetterSelection {
        destination: Some("orders"),
        replayable: Some(true),
        ..DeadLetterSelection::default()
    };
    let preview = store
        .summarize_dead_letters("tenant", &filter)
        .await
        .unwrap();
    assert_eq!(preview.job_ids().collect::<Vec<_>>(), [id]);

    // Let the persisted expiry pass on the database clock; no row changes.
    sqlx::query("SELECT pg_sleep_until($1)")
        .bind(expires)
        .execute(&pool)
        .await
        .unwrap();
    for action in [DeadLetterAction::Replay, DeadLetterAction::Discard] {
        let result = preview
            .apply("tenant", action, "operator", "previously replayable", now)
            .await
            .unwrap();
        assert_eq!((result.changed, result.unchanged), (0, 1));
    }
    let stats = store.statistics("tenant").await.unwrap();
    assert_eq!((stats.dead, stats.ready, stats.active), (1, 0, 0));
    let audits: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM raddle_replay_audit), (SELECT count(*) FROM raddle_discard_audit)",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(audits, (0, 0));

    let expired = store
        .summarize_dead_letters(
            "tenant",
            &DeadLetterSelection {
                replayable: Some(false),
                ..filter
            },
        )
        .await
        .unwrap();
    assert_eq!(expired.job_ids().collect::<Vec<_>>(), [id]);
    let current = store
        .summarize_dead_letters(
            "tenant",
            &DeadLetterSelection {
                replayable: None,
                ..filter
            },
        )
        .await
        .unwrap();
    let result = current
        .apply(
            "tenant",
            DeadLetterAction::Discard,
            "operator",
            "expired",
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!((result.changed, result.unchanged), (1, 0));
    assert_eq!(
        store.inspect("tenant", id).await.unwrap().unwrap().status,
        JobStatus::Discarded
    );
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_discard_audit")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(audits, 1);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn selected_summaries_and_actions_use_exact_tenant_filters_and_failure_episodes(
    pool: PgPool,
) {
    let mut legacy = sqlx::migrate!();
    legacy.migrations = std::borrow::Cow::Owned(
        legacy
            .iter()
            .filter(|migration| migration.version < 20261203070000)
            .cloned()
            .collect(),
    );
    legacy.run(&pool).await.unwrap();
    let store = Store::new(pool.clone());
    let start = Utc::now() - TimeDelta::days(1);
    let current = Utc::now();
    let make = |tag: &str| {
        Envelope::with_identity(
            Uuid::new_v4(),
            start,
            &Failed {
                private: "secret".into(),
            },
        )
        .unwrap()
        .with_header("region".into(), tag.into())
        .unwrap()
    };
    let legacy_message = make("west");
    let a = make("west");
    let b = make("east");
    let c = make("west");
    let mut scope = store.begin().await.unwrap();
    let route = Delivery::new(DeliveryKind::Local, "orders", start);
    let old_id = scope
        .stage(
            "source",
            "tenant",
            &legacy_message,
            std::slice::from_ref(&route),
        )
        .await
        .unwrap()[0];
    scope.commit(start).await.unwrap();
    sqlx::query("UPDATE raddle_jobs SET status='dead',last_error='class-a' WHERE id=$1")
        .bind(old_id)
        .execute(&pool)
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let mut ids = Vec::new();
    for (tenant, message) in [
        ("tenant", &a),
        ("tenant", &b),
        ("tenant", &c),
        ("other", &a),
    ] {
        ids.push(
            scope
                .stage("source", tenant, message, std::slice::from_ref(&route))
                .await
                .unwrap()[0],
        );
    }
    scope.commit(start).await.unwrap();
    let fail_all = async |limit, at| {
        for claim in store
            .claim_for(
                DeliveryKind::Local,
                "orders",
                limit,
                Duration::from_secs(60),
                at,
            )
            .await
            .unwrap()
        {
            assert!(["tenant", "other"].contains(&claim.tenant()));
            store
                .fail(
                    &claim,
                    FailureDisposition::Reject,
                    RetryPolicy::default(),
                    "class-a",
                    at,
                )
                .await
                .unwrap();
        }
    };
    fail_all(10, current).await;
    let all = store
        .summarize_dead_letters("tenant", &DeadLetterSelection::default())
        .await
        .unwrap();
    assert_eq!(all.matched, 4);
    assert_eq!(all.groups.len(), 1);
    assert_eq!(all.groups[0].count, 4);
    assert_eq!(all.groups[0].failure_group, "class-a");
    assert_eq!(all.groups[0].contract.as_deref(), Some(Failed::NAME));
    assert!(
        all.apply(
            "tenant",
            DeadLetterAction::Discard,
            "operator",
            "no filter",
            current
        )
        .await
        .is_err()
    );

    let ids_filter = [legacy_message.id(), a.id(), b.id(), c.id()];
    let mut filter = DeadLetterSelection {
        limit: 1,
        destination: Some("orders"),
        contract: Some(Failed::NAME),
        failure_group: Some("class-a"),
        header: Some(("region", "west")),
        message_ids: &ids_filter,
        replayable: Some(true),
        from: Some(current - TimeDelta::minutes(1)),
        ..DeadLetterSelection::default()
    };
    let old = store
        .summarize_dead_letters("tenant", &filter)
        .await
        .unwrap();
    assert_eq!(old.matched, 0);
    filter.after = old.next_after.unwrap();
    let selected = store
        .summarize_dead_letters("tenant", &filter)
        .await
        .unwrap();
    assert_eq!(selected.job_ids().collect::<Vec<_>>(), [ids[0]]);
    filter.after = selected.next_after.unwrap();
    let wrong_header = store
        .summarize_dead_letters("tenant", &filter)
        .await
        .unwrap();
    assert_eq!(wrong_header.matched, 0);
    let empty = wrong_header
        .apply(
            "tenant",
            DeadLetterAction::Discard,
            "operator",
            "nothing matched",
            current,
        )
        .await
        .unwrap();
    assert_eq!((empty.changed, empty.unchanged), (0, 0));
    filter.after = wrong_header.next_after.unwrap();
    let last = store
        .summarize_dead_letters("tenant", &filter)
        .await
        .unwrap();
    assert_eq!(last.job_ids().collect::<Vec<_>>(), [ids[2]]);
    assert!(last.next_after.is_none());
    filter.after = 0;
    assert_eq!(
        store
            .summarize_dead_letters("other", &filter)
            .await
            .unwrap()
            .job_ids()
            .collect::<Vec<_>>(),
        [ids[3]],
    );
    let old_window = DeadLetterSelection {
        from: Some(start - TimeDelta::minutes(1)),
        until: Some(current - TimeDelta::minutes(1)),
        limit: 10,
        ..DeadLetterSelection::default()
    };
    assert_eq!(
        store
            .summarize_dead_letters("tenant", &old_window)
            .await
            .unwrap()
            .job_ids()
            .collect::<Vec<_>>(),
        [old_id]
    );
    let sent_window = DeadLetterSelection {
        time: DeadLetterTime::Sent,
        ..old_window
    };
    assert_eq!(
        store
            .summarize_dead_letters("tenant", &sent_window)
            .await
            .unwrap()
            .matched,
        4
    );

    assert!(
        selected
            .apply(
                "other",
                DeadLetterAction::Discard,
                "operator",
                "wrong tenant",
                current
            )
            .await
            .is_err()
    );
    assert_eq!(
        selected
            .apply(
                "tenant",
                DeadLetterAction::Replay,
                "operator",
                "corrected",
                current
            )
            .await
            .unwrap()
            .changed,
        1
    );
    fail_all(1, current).await;
    let stale = selected
        .apply(
            "tenant",
            DeadLetterAction::Discard,
            "operator",
            "stale preview",
            current,
        )
        .await
        .unwrap();
    assert_eq!((stale.changed, stale.unchanged), (0, 1));
    assert_eq!(
        store
            .inspect("tenant", ids[0])
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    let mut locked = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM raddle_jobs WHERE id=$1 FOR UPDATE")
        .bind(ids[2])
        .fetch_one(&mut *locked)
        .await
        .unwrap();
    let skipped = last
        .apply(
            "tenant",
            DeadLetterAction::Discard,
            "operator",
            "locked preview",
            current,
        )
        .await
        .unwrap();
    assert_eq!((skipped.changed, skipped.unchanged), (0, 1));
    locked.rollback().await.unwrap();
    assert_eq!(
        last.apply(
            "tenant",
            DeadLetterAction::Discard,
            "operator",
            "retire",
            current
        )
        .await
        .unwrap()
        .changed,
        1
    );
    assert_eq!(
        store
            .inspect("tenant", ids[2])
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Discarded
    );
    assert_eq!(
        store
            .inspect("other", ids[3])
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    let audits: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM raddle_replay_audit), (SELECT count(*) FROM raddle_discard_audit)",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(audits, (1, 1));

    let too_many = store
        .summarize_dead_letters(
            "tenant",
            &DeadLetterSelection {
                failure_group: Some("class-a"),
                ..DeadLetterSelection::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(too_many.matched, 3);
    store.set_capacity("tenant", 1).await.unwrap();
    assert!(matches!(
        too_many
            .apply(
                "tenant",
                DeadLetterAction::Replay,
                "operator",
                "bounded quota",
                current
            )
            .await,
        Err(Error::Capacity)
    ));
    assert_eq!(store.statistics("tenant").await.unwrap().ready, 0);
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_replay_audit")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(audits, 1);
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
