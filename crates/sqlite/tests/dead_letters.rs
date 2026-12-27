//! Real-file dead-letter custody, including a retained pre-migration row.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::{
    SubscriptionName,
    wire::{Envelope, WireMessage},
};
use raddle_sqlite::{
    Delivery, DeliveryKind, Error, FailureDisposition, Store,
    dead_letters::{Collection, Diagnostic, Filter, GroupBy, RangeTime, TextMatch},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, SqliteConnection, migrate::Migrate, sqlite::SqliteConnectOptions};
use uuid::Uuid;

const DIAGNOSTICS_MIGRATION: i64 = 202612060012;
const MIGRATION_HISTORY: &str =
    "SELECT version,checksum,success FROM _sqlx_migrations ORDER BY version";

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "dead-letter.order";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Returned;

impl WireMessage for Returned {
    const NAME: &'static str = "dead-letter.returned";
    const VERSION: u32 = 1;
}

fn original(at: DateTime<Utc>, matching: bool) -> Envelope {
    Envelope::with_identity(Uuid::new_v4(), at, &Order(12))
        .unwrap()
        .with_header(
            "trace-kind".into(),
            if matching { "match" } else { "other" }.into(),
        )
        .unwrap()
        .with_header("scope".into(), "orders".into())
        .unwrap()
}

async fn stage(store: &Store, tenant: &str, envelope: &Envelope, now: DateTime<Utc>) -> Uuid {
    let delivery = Delivery::new(DeliveryKind::Local, "orders", now);
    stage_delivery(store, tenant, envelope, delivery, now).await
}

async fn stage_delivery(
    store: &Store,
    tenant: &str,
    envelope: &Envelope,
    delivery: Delivery,
    now: DateTime<Utc>,
) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let id = scope
        .stage("import", tenant, envelope, &[delivery])
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    id
}

#[tokio::test]
async fn diagnostic_groups_are_stable_and_literal_filters_share_batch_selection() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fingerprints.db");
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    let mut connection = SqliteConnection::connect_with(&options).await.unwrap();
    connection.ensure_migrations_table().await.unwrap();
    let migrations = sqlx::migrate!();
    for migration in migrations
        .iter()
        .filter(|migration| migration.version != DIAGNOSTICS_MIGRATION)
    {
        connection.apply(migration).await.unwrap();
    }
    connection.close().await.unwrap();

    let now = Utc::now();
    let old_store = Store::open(&path).await.unwrap();
    let original_legacy = original(now, true);
    let legacy = stage(&old_store, "north", &original_legacy, now).await;
    let mut scope = old_store.begin().await.unwrap();
    // Settle the existing row using the predecessor layout, before diagnostic
    // columns exist. The checked migration must preserve its original bytes.
    sqlx::query(
        "UPDATE raddle_jobs SET status='dead', last_error='rejected-or-exhausted', failed_at=?
         WHERE id=? AND tenant='north'",
    )
    .bind(now.timestamp_millis())
    .bind(legacy.to_string())
    .execute(scope.connection())
    .await
    .unwrap();
    let before: Vec<(i64, Vec<u8>, bool)> = sqlx::query_as(MIGRATION_HISTORY)
        .fetch_all(scope.connection())
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    old_store.close().await;

    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let mut after: Vec<(i64, Vec<u8>, bool)> = sqlx::query_as(MIGRATION_HISTORY)
        .fetch_all(scope.connection())
        .await
        .unwrap();
    let added = migrations
        .iter()
        .find(|migration| migration.version == DIAGNOSTICS_MIGRATION)
        .unwrap();
    let index = after
        .iter()
        .position(|entry| entry.0 == DIAGNOSTICS_MIGRATION)
        .unwrap();
    assert_eq!(
        after.remove(index),
        (DIAGNOSTICS_MIGRATION, added.checksum.to_vec(), true)
    );
    assert_eq!(after, before);
    let retained: Vec<u8> =
        sqlx::query_scalar("SELECT envelope FROM raddle_jobs WHERE id=? AND tenant='north'")
            .bind(legacy.to_string())
            .fetch_one(scope.connection())
            .await
            .unwrap();
    assert_eq!(retained, original_legacy.to_vec().unwrap());
    scope.rollback().await.unwrap();

    let a = stage(&store, "north", &original(now, true), now).await;
    let b = stage(&store, "north", &original(now, true), now).await;
    let neighbor = stage(&store, "south", &original(now, true), now).await;
    let changed = Envelope::encode(&Returned).unwrap();
    let alternate = stage_delivery(
        &store,
        "north",
        &changed,
        Delivery::new(DeliveryKind::Local, "returns", now),
        now,
    )
    .await;
    let category = SubscriptionName::try_new("invalid-operation").unwrap();
    let payment = SubscriptionName::try_new("charge-card").unwrap();
    let returns = SubscriptionName::try_new("accept-return").unwrap();
    let diagnostic_a = Diagnostic {
        category: &category,
        site: &payment,
        message: Some("card 10%"),
    };
    let diagnostic_b = Diagnostic {
        message: Some("card 10% / retry"),
        ..diagnostic_a
    };
    let diagnostic_c = Diagnostic {
        site: &returns,
        ..diagnostic_a
    };
    let fingerprint = diagnostic_a.fingerprint();
    assert_eq!(fingerprint, diagnostic_b.fingerprint());
    assert_ne!(fingerprint, diagnostic_c.fingerprint());
    let claims = store
        .claim(DeliveryKind::Local, 8, Duration::from_secs(15), now)
        .await
        .unwrap();
    assert_eq!(claims.len(), 4);
    for claim in &claims {
        let id = claim.id().unwrap();
        let description = match id {
            id if id == a || id == neighbor => &diagnostic_a,
            id if id == b => &diagnostic_b,
            _ => {
                assert_eq!(id, alternate);
                &diagnostic_c
            }
        };
        store
            .fail_with_diagnostic(claim, FailureDisposition::Reject, description, now)
            .await
            .unwrap();
    }
    store.close().await;
    let store = Store::open(&path).await.unwrap();
    let defaults = Filter::default();
    let groups = store
        .group_dead_letters("north", &defaults, Collection::Active, GroupBy::Failure, 8)
        .await
        .unwrap();
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0].count, 2);
    assert!(groups.iter().any(
        |group| group.key.as_deref() == Some("code:rejected-or-exhausted") && group.count == 1
    ));
    for (grouping, first, second) in [
        (GroupBy::Contract, Order::NAME, Returned::NAME),
        (GroupBy::Destination, "orders", "returns"),
    ] {
        let summary = store
            .group_dead_letters("north", &defaults, Collection::Active, grouping, 8)
            .await
            .unwrap();
        assert_eq!(
            (summary[0].key.as_deref(), summary[0].count),
            (Some(first), 3)
        );
        assert_eq!(
            (summary[1].key.as_deref(), summary[1].count),
            (Some(second), 1)
        );
    }
    let exact = Filter {
        fingerprint: Some(fingerprint),
        message: Some(TextMatch::Exact("card 10%")),
        ..defaults
    };
    let page = store
        .search_dead_letters("north", &exact, Collection::Active, None, 8, now)
        .await
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.records[0].delivery, a);
    assert_eq!(
        page.records[0].diagnostic_site.as_deref(),
        Some("charge-card")
    );
    assert_eq!(page.records[0].fingerprint, Some(fingerprint));
    let contains = Filter {
        message: Some(TextMatch::Contains("card 10%")),
        ..exact
    };
    let page = store
        .search_dead_letters("north", &contains, Collection::Active, None, 1, now)
        .await
        .unwrap();
    assert_eq!(page.total, 2);
    assert_eq!(
        store
            .replay_dead_letters("north", &exact, "ops", "retry one", now, 8)
            .await
            .unwrap(),
        1
    );
    let claim = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            8,
            Duration::from_secs(15),
            now,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.id().unwrap(), a);
    store
        .fail(&claim, FailureDisposition::Reject, now)
        .await
        .unwrap();
    assert_eq!(
        store
            .discard_dead_letters("north", &contains, Collection::Active, 8)
            .await
            .unwrap(),
        1
    );
    assert!(store.inspect("north", b).await.unwrap().is_none());
    assert_eq!(
        store
            .dead_letter_replay_history("north", a, 4)
            .await
            .unwrap()
            .len(),
        1
    );
    for (tenant, id) in [
        ("north", a),
        ("south", neighbor),
        ("north", legacy),
        ("north", alternate),
    ] {
        assert_eq!(
            store.inspect(tenant, id).await.unwrap().unwrap().status,
            "dead"
        );
    }
    store.close().await;
}

#[tokio::test]
async fn bounded_mutations_use_exact_custody_and_keep_audit_across_repeat_failure() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("bulk.db");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let now = DateTime::from_timestamp_millis(Utc::now().timestamp_millis()).unwrap();
    let sent = now - TimeDelta::hours(1);
    let a = stage(&store, "north", &original(sent, true), now).await;
    let envelope = original(sent, true);
    let b = stage(&store, "north", &envelope, now).await;
    let neighbor = stage(&store, "south", &envelope, now).await;
    let excluded = stage(&store, "north", &original(sent, false), now).await;
    let mut delivery = Delivery::new(DeliveryKind::Local, "orders", sent);
    delivery.expires_at = Some(sent + TimeDelta::minutes(1));
    let expired = stage_delivery(&store, "north", &original(sent, true), delivery, sent).await;
    fail_ready(&store, now, 4).await;

    let filters = Filter {
        from: Some(now),
        until: Some(now + TimeDelta::seconds(5)),
        headers: &[("trace-kind", "match")],
        failure_code: Some("rejected-or-exhausted"),
        ..Filter::default()
    };
    let count = |groups: Vec<raddle_sqlite::dead_letters::FailureGroup>| {
        groups.iter().map(|group| group.count).sum::<u64>()
    };
    assert_eq!(
        count(
            store
                .summarize_dead_letters("north", &filters, Collection::Active)
                .await
                .unwrap()
        ),
        2
    );
    let sent_filters = Filter {
        range: RangeTime::Sent,
        ..filters
    };
    assert_eq!(
        count(
            store
                .summarize_dead_letters("north", &sent_filters, Collection::Active)
                .await
                .unwrap()
        ),
        0
    );
    let not_replayable = Filter {
        replayable_at: Some((false, now)),
        ..Filter::default()
    };
    let expired_page = store
        .search_dead_letters("north", &not_replayable, Collection::Active, None, 2, now)
        .await
        .unwrap();
    assert_eq!(expired_page.total, 1);
    assert_eq!(expired_page.records[0].delivery, expired);
    assert!(!expired_page.records[0].replayable);

    store.set_capacity("north", 1).await.unwrap();
    assert!(matches!(
        store
            .replay_dead_letters("north", &sent_filters, "first", "wrong clock", now, 8)
            .await,
        Ok(0)
    ));
    assert!(matches!(
        store
            .replay_dead_letters("north", &filters, "first", "both", now, 8)
            .await,
        Err(Error::Capacity)
    ));
    assert!(
        store
            .dead_letter_replay_history("north", a, 8)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.inspect("north", a).await.unwrap().unwrap().status,
        "dead"
    );
    assert_eq!(
        store.inspect("north", b).await.unwrap().unwrap().status,
        "dead"
    );
    store.set_capacity("north", 8).await.unwrap();
    let second = Store::open(&path).await.unwrap();
    let (left, right) = tokio::join!(
        store.replay_dead_letters("north", &filters, "first", "retry", now, 8),
        second.replay_dead_letters("north", &filters, "first", "retry", now, 8),
    );
    let mut counts = [left.unwrap(), right.unwrap()];
    counts.sort();
    assert_eq!(counts, [0, 2]);
    second.close().await;
    let later = now + TimeDelta::seconds(10);
    fail_ready(&store, later, 2).await;
    assert_eq!(
        store
            .dead_letter_replay_history("north", a, 8)
            .await
            .unwrap()[0]
            .actor,
        "first"
    );
    assert!(
        store
            .dead_letter_replay_history("south", a, 8)
            .await
            .unwrap()
            .is_empty()
    );
    let ids = [a, a, neighbor, excluded, expired];
    let filter = Filter {
        deliveries: Some(&ids),
        headers: &[("trace-kind", "match")],
        replayable_at: Some((true, later)),
        ..Filter::default()
    };
    assert_eq!(
        store
            .replay_dead_letters("north", &filter, "second", "selected", later, 8)
            .await
            .unwrap(),
        1
    );
    fail_ready(&store, later, 1).await;

    let selected = [a, b];
    let selected = Filter {
        deliveries: Some(&selected),
        ..Filter::default()
    };
    assert_eq!(
        store
            .archive_dead_letters("north", &selected, 8, later)
            .await
            .unwrap(),
        2
    );
    let old = later + TimeDelta::seconds(1);
    assert_eq!(
        store
            .prune_dead_letter_replay_history("north", later, 8)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .prune_dead_letter_archive("north", old, 8)
            .await
            .unwrap(),
        1
    );
    let audit = store
        .dead_letter_replay_history("north", a, 8)
        .await
        .unwrap();
    assert_eq!(audit.len(), 1);
    assert_eq!(audit[0].actor, "second");
    assert!(store.inspect("north", b).await.unwrap().is_none());
    let empty = Filter {
        deliveries: Some(&[]),
        ..Filter::default()
    };
    assert_eq!(
        store
            .discard_dead_letters("north", &empty, Collection::Archived, 8)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .discard_dead_letters("north", &selected, Collection::Archived, 8)
            .await
            .unwrap(),
        1
    );
    assert!(store.inspect("north", a).await.unwrap().is_none());
    for (tenant, id) in [("south", neighbor), ("north", excluded), ("north", expired)] {
        assert_eq!(
            store.inspect(tenant, id).await.unwrap().unwrap().status,
            "dead"
        );
    }
    store.close().await;
}

async fn fail_ready(store: &Store, now: DateTime<Utc>, expected: usize) {
    let claims = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            8,
            Duration::from_secs(15),
            now,
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), expected);
    for claim in &claims {
        store
            .fail(claim, FailureDisposition::Reject, now)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn filtered_totals_archive_and_restore_preserve_exact_tenant_and_legacy_time() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dead.db");
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    let mut legacy = SqliteConnection::connect_with(&options).await.unwrap();
    let migrations = sqlx::migrate!();
    let initial = migrations.iter().next().unwrap();
    const DEAD_LETTERS: i64 = 202612060006;
    let installed_before_dead_letters =
        |version| !matches!(version, DEAD_LETTERS | DIAGNOSTICS_MIGRATION);
    legacy.ensure_migrations_table().await.unwrap();
    legacy.apply(initial).await.unwrap();

    let now = DateTime::from_timestamp_millis(Utc::now().timestamp_millis()).unwrap();
    let sent = now - TimeDelta::hours(2);
    let oldest = original(sent, true);
    // Seed the old schema before the current staging API's columns exist.
    let old_id = Uuid::new_v4();
    let bytes = oldest.to_vec().unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "orders", sent);
    let fingerprint = Sha256::new()
        .chain_update(&bytes)
        .chain_update(
            serde_json::to_vec(&(
                delivery.available_at,
                delivery.expires_at,
                &delivery.partition_key,
                delivery.max_attempts,
            ))
            .unwrap(),
        )
        .finalize()
        .to_vec();
    sqlx::query(
        "INSERT INTO raddle_jobs(id,source,tenant,destination,kind,message_id,envelope,
                                 fingerprint,available_at,max_attempts,status,last_error)
         VALUES(?,'import','north','orders','local',?,?,?,?,?,'dead','rejected-or-exhausted')",
    )
    .bind(old_id.to_string())
    .bind(oldest.id().to_string())
    .bind(bytes)
    .bind(fingerprint)
    .bind(sent.timestamp_millis())
    .bind(i64::from(delivery.max_attempts))
    .execute(&mut legacy)
    .await
    .unwrap();
    // The predecessor also has event migrations, including one with a later ID.
    // Install all of its history while retaining the row seeded in the old layout.
    for migration in migrations
        .iter()
        .skip(1)
        .filter(|migration| installed_before_dead_letters(migration.version))
    {
        legacy.apply(migration).await.unwrap();
    }
    let before: Vec<(i64, Vec<u8>, bool)> = sqlx::query_as(MIGRATION_HISTORY)
        .fetch_all(&mut legacy)
        .await
        .unwrap();
    let expected: Vec<_> = migrations
        .iter()
        .map(|migration| (migration.version, migration.checksum.to_vec(), true))
        .collect();
    assert_eq!(
        before,
        expected
            .iter()
            .filter(|(version, _, _)| installed_before_dead_letters(*version))
            .cloned()
            .collect::<Vec<_>>()
    );
    legacy.close().await.unwrap();

    let old = Store::open(&path).await.unwrap();
    let future = original(now, false);
    let due = Delivery::new(DeliveryKind::Local, "orders", now + TimeDelta::days(1));
    let mut scope = old.begin().await.unwrap();
    let mut bookings = Vec::new();
    for tenant in ["north", "south"] {
        let ids = scope
            .stage_scheduled("booking", tenant, &future, std::slice::from_ref(&due))
            .await
            .unwrap();
        bookings.push((tenant, ids[0]));
    }
    scope.commit(now).await.unwrap();
    old.close().await;

    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let same = original(sent, true);
    let selected = stage(&store, "north", &same, now).await;
    let neighbor = stage(&store, "south", &same, now).await;
    let excluded = stage(&store, "north", &original(sent, false), now).await;
    let claims = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            8,
            Duration::from_secs(15),
            now,
        )
        .await
        .unwrap();
    assert_eq!(claims.len(), 3);
    for claim in &claims {
        store
            .fail(claim, FailureDisposition::Reject, now)
            .await
            .unwrap();
    }
    let destination = SubscriptionName::try_new("orders").unwrap();
    let contract = SubscriptionName::try_new(Order::NAME).unwrap();
    let filter = Filter {
        destination: Some(&destination),
        contract: Some(&contract),
        failure_code: Some("rejected-or-exhausted"),
        headers: &[("trace-kind", "match"), ("scope", "orders")],
        from: Some(sent),
        until: Some(now + TimeDelta::seconds(5)),
        ..Filter::default()
    };
    let first = store
        .search_dead_letters("north", &filter, Collection::Active, None, 1, now)
        .await
        .unwrap();
    assert_eq!(first.total, 2);
    assert_eq!(first.records[0].delivery, old_id);
    assert_eq!(first.records[0].failed_at, Some(sent));
    assert!(first.records[0].replayable);
    let next = store
        .search_dead_letters("north", &filter, Collection::Active, first.next, 1, now)
        .await
        .unwrap();
    assert_eq!(next.total, 2);
    assert_eq!(next.records[0].delivery, selected);
    let native_failure = next.records[0].failed_at.unwrap();
    assert!(native_failure >= now && native_failure < now + TimeDelta::seconds(5));
    assert!(next.next.is_none());
    let recent = Filter {
        from: Some(now),
        ..filter
    };
    let groups = store
        .summarize_dead_letters("north", &recent, Collection::Active)
        .await
        .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(
        (groups[0].failure_code.as_deref(), groups[0].count),
        (Some("rejected-or-exhausted"), 1)
    );
    let filter = Filter {
        from: Some(sent),
        ..recent
    };
    assert_eq!(
        store
            .archive_dead_letters("north", &filter, 4, now)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .archive_dead_letters("north", &filter, 4, now)
            .await
            .unwrap(),
        0
    );
    assert!(
        !store
            .replay("north", selected, "operator", "must restore", now)
            .await
            .unwrap()
    );
    let active = store
        .search_dead_letters(
            "north",
            &Filter::default(),
            Collection::Active,
            None,
            4,
            now,
        )
        .await
        .unwrap();
    assert_eq!(active.records[0].delivery, excluded);
    let other = store
        .search_dead_letters("south", &filter, Collection::Active, None, 4, now)
        .await
        .unwrap();
    assert_eq!(other.records[0].delivery, neighbor);
    store.close().await;

    let store = Store::open(&path).await.unwrap();
    let archived = store
        .search_dead_letters("north", &filter, Collection::Archived, None, 4, now)
        .await
        .unwrap();
    assert_eq!(archived.total, 2);
    assert!(archived.records.iter().all(|record| !record.replayable));
    assert_eq!(
        store
            .restore_dead_letters("north", &filter, 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .restore_dead_letters("north", &filter, 4)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .restore_dead_letters("north", &filter, 4)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .inspect("north", selected)
            .await
            .unwrap()
            .unwrap()
            .status,
        "dead"
    );
    assert!(
        store
            .replay("north", old_id, "operator", "restore original", now)
            .await
            .unwrap()
    );
    let claim = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            4,
            Duration::from_secs(15),
            now,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        claim.envelope().unwrap().to_vec().unwrap(),
        oldest.to_vec().unwrap()
    );
    let mut scope = store.begin().await.unwrap();
    let after: Vec<(i64, Vec<u8>, bool)> = sqlx::query_as(MIGRATION_HISTORY)
        .fetch_all(scope.connection())
        .await
        .unwrap();
    assert_eq!(after, expected);
    scope.rollback().await.unwrap();
    for (tenant, id) in bookings {
        let schedule = store
            .schedule(tenant, "orders", DeliveryKind::Local)
            .unwrap();
        let page = schedule.page(None, None, 2).await.unwrap();
        assert_eq!(page.total, 1);
        assert_eq!(page.jobs[0].id(), id);
        assert_eq!(page.jobs[0].message_id(), future.id());
    }
    store.close().await;
}
