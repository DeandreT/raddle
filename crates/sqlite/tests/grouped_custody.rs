//! Ordinary local preclaim and replay with independent connections to one file.
#![allow(clippy::unwrap_used)]

use std::{borrow::Cow, num::NonZeroU32, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::{
    grouping::{Dispatch, GroupId},
    sequencing::SlotSet,
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_sqlite::{
    Delivery, DeliveryKind, Error, FailureDisposition, LocalSender, Store, Worker,
    dead_letters::{Collection, Filter},
    grouping::Grouping,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const LEASE: Duration = Duration::from_secs(60);

#[derive(Deserialize, Serialize)]
struct Work(u32);

impl WireMessage for Work {
    const NAME: &'static str = "group.work";
    const VERSION: u32 = 1;
}

async fn fixture() -> (tempfile::TempDir, Store, Store) {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("grouping.sqlite");
    let left = Store::open(&file).await.unwrap();
    left.migrate().await.unwrap();
    let right = Store::open(&file).await.unwrap();
    (directory, left, right)
}

fn resolved(work: &Work) -> Envelope {
    Envelope::encode(work)
        .unwrap()
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("shared")), None))
        .unwrap()
}

async fn stage(
    store: &Store,
    grouping: &Grouping,
    envelope: &Envelope,
    delivery: &Delivery,
    exempt: bool,
) -> Uuid {
    let prepared = grouping
        .prepare("tenant", envelope, delivery, exempt)
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    let id = scope.stage_grouped("source", &prepared).await.unwrap();
    scope.commit(Utc::now()).await.unwrap();
    id
}

#[tokio::test]
async fn simultaneous_claims_share_file_slot_before_attempts_and_allow_exemptions() {
    let (_directory, left, right) = fixture().await;
    let binding = Grouping::new("domain", 1).unwrap();
    let now = Utc::now();
    let a = stage(
        &left,
        &binding,
        &resolved(&Work(1)),
        &Delivery::new(DeliveryKind::Local, "a", now),
        false,
    )
    .await;
    let b = stage(
        &right,
        &binding,
        &resolved(&Work(2)),
        &Delivery::new(DeliveryKind::Local, "b", now),
        false,
    )
    .await;
    let (one, two) = tokio::join!(
        left.claim_grouped_for("a", &binding, LEASE, now),
        right.claim_grouped_for("b", &binding, LEASE, now)
    );
    let (claim, waiting, destination) = match (one.unwrap(), two.unwrap()) {
        (Some(claim), None) => (claim, b, "b"),
        (None, Some(claim)) => (claim, a, "a"),
        other => panic!("expected one file-wide owner: {other:?}"),
    };
    assert_eq!(
        right
            .inspect("tenant", waiting)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        0
    );
    assert!(
        left.claim(DeliveryKind::Local, 8, LEASE, now)
            .await
            .unwrap()
            .is_empty()
    );
    let exempt = stage(
        &right,
        &binding,
        &resolved(&Work(3)),
        &Delivery::new(DeliveryKind::Local, destination, now),
        true,
    )
    .await;
    let free = right
        .claim_grouped_for(destination, &binding, LEASE, now)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(free.id().unwrap(), exempt);
    right
        .execution(&free, now)
        .await
        .unwrap()
        .commit(now)
        .await
        .unwrap();
    left.execution(&claim, now)
        .await
        .unwrap()
        .commit(now)
        .await
        .unwrap();
    assert_eq!(
        right
            .claim_grouped_for(destination, &binding, LEASE, now)
            .await
            .unwrap()
            .unwrap()
            .id()
            .unwrap(),
        waiting
    );
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn typed_sender_and_worker_keep_original_dispatch_and_transactional_effect() {
    let (_directory, left, right) = fixture().await;
    let binding = Grouping::new("domain", 2).unwrap();
    let mut scope = left.begin().await.unwrap();
    sqlx::query("CREATE TABLE effects (value INTEGER NOT NULL)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let sender = LocalSender::new(left.clone(), "source", "tenant", "orders")
        .unwrap()
        .with_grouping(binding.clone(), |_| {
            (Dispatch::resolved(Some(GroupId::new("")), None), false)
        });
    let id = sender.send(&Work(9)).await.unwrap();
    let mut worker = Worker::try_new(right.clone(), Duration::from_secs(5))
        .unwrap()
        .with_grouping(binding);
    worker
        .handle("orders", Codecs::default(), |Work(value), scope| {
            Box::pin(async move {
                assert_eq!(scope.tenant(), Some("tenant"));
                let envelope = scope.envelope().unwrap().unwrap();
                assert_eq!(envelope.dispatch().unwrap().group().unwrap().as_str(), "");
                sqlx::query("INSERT INTO effects VALUES(?)")
                    .bind(i64::from(value))
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert!(worker.run_once().await.unwrap());
    assert!(!worker.run_once().await.unwrap());
    let mut scope = right.begin().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT value FROM effects")
            .fetch_all(scope.connection())
            .await
            .unwrap(),
        vec![9]
    );
    scope.rollback().await.unwrap();
    assert_eq!(
        left.inspect("tenant", id).await.unwrap().unwrap().status,
        "completed"
    );
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn different_slots_can_have_live_claims_without_parallel_sqlite_writers() {
    let (_directory, left, right) = fixture().await;
    let binding = Grouping::new("domain", 2).unwrap();
    let hash = SlotSet::new("domain", 2).unwrap();
    let now = Utc::now();
    let mut owners = Vec::new();
    for (slot, store, destination) in [(0, &left, "one"), (1, &right, "two")] {
        let original = Envelope::encode(&Work(1)).unwrap();
        let group = (0..100)
            .map(|value| GroupId::new(value.to_string()))
            .find(|group| hash.slot("tenant", Some(group), original.id()) == slot)
            .unwrap();
        let envelope = original
            .with_dispatch(Dispatch::resolved(Some(group), None))
            .unwrap();
        let delivery = Delivery::new(DeliveryKind::Local, destination, now);
        let id = stage(store, &binding, &envelope, &delivery, false).await;
        let claim = store
            .claim_grouped_for(destination, &binding, LEASE, now)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.id().unwrap(), id);
        owners.push((store, claim));
    }
    for (store, claim) in owners {
        store
            .execution(&claim, now)
            .await
            .unwrap()
            .commit(now)
            .await
            .unwrap();
    }
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn binding_and_prepared_fingerprint_refuse_reinterpretation() {
    let (_directory, left, right) = fixture().await;
    let binding = Grouping::new("domain", 1).unwrap();
    let now = Utc::now();
    let delivery = Delivery::new(DeliveryKind::Local, "orders", now);
    let envelope = resolved(&Work(1));
    let id = stage(&left, &binding, &envelope, &delivery, false).await;
    assert_eq!(
        stage(&right, &binding, &envelope, &delivery, false).await,
        id
    );
    let mut scope = right.begin().await.unwrap();
    let exempt = binding
        .prepare("tenant", &envelope, &delivery, true)
        .unwrap();
    assert!(matches!(
        scope.stage_grouped("source", &exempt).await,
        Err(Error::IdentityConflict)
    ));
    assert!(matches!(scope.commit(now).await, Err(Error::RollbackOnly)));
    let wrong = Grouping::new("domain", 2).unwrap();
    assert!(matches!(
        right.claim_grouped_for("orders", &wrong, LEASE, now).await,
        Err(Error::Invalid(_))
    ));
    let mut legacy = right.begin().await.unwrap();
    assert!(matches!(
        legacy
            .stage(
                "source",
                "tenant",
                &Envelope::encode(&Work(2)).unwrap(),
                &[delivery]
            )
            .await,
        Err(Error::Invalid(_))
    ));
    legacy.rollback().await.unwrap();
    assert_eq!(
        left.inspect("tenant", id).await.unwrap().unwrap().attempts,
        0
    );
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn live_generation_fences_takeover_and_checks_ttl_after_writer_wait() {
    let (_directory, left, right) = fixture().await;
    let binding = Grouping::new("domain", 1).unwrap();
    let now = Utc::now();
    let mut delivery = Delivery::new(DeliveryKind::Local, "orders", now);
    delivery.expires_at = Some(now + TimeDelta::seconds(20));
    let id = stage(&left, &binding, &resolved(&Work(1)), &delivery, false).await;
    let old = left
        .claim_grouped_for("orders", &binding, Duration::from_secs(1), now)
        .await
        .unwrap()
        .unwrap();
    let successor = right
        .claim_grouped_for("orders", &binding, LEASE, now + TimeDelta::seconds(2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(successor.id().unwrap(), id);
    assert!(matches!(
        left.execution(&old, now + TimeDelta::seconds(3)).await,
        Err(Error::StaleClaim)
    ));
    assert!(matches!(
        left.complete(&old, now + TimeDelta::seconds(3)).await,
        Err(Error::StaleClaim)
    ));
    let writer = left.begin().await.unwrap();
    let near_expiry = delivery.expires_at.unwrap() - TimeDelta::milliseconds(20);
    let begin = right.execution(&successor, near_expiry);
    tokio::pin!(begin);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut begin)
            .await
            .is_err()
    );
    writer.rollback().await.unwrap();
    assert!(matches!(begin.await, Err(Error::StaleClaim)));
    let terminal = right.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!((terminal.status.as_str(), terminal.attempts), ("dead", 2));

    let next = now + TimeDelta::seconds(22);
    delivery.available_at = next;
    delivery.expires_at = Some(next + TimeDelta::seconds(1));
    let id = stage(&left, &binding, &resolved(&Work(2)), &delivery, false).await;
    let claim = right
        .claim_grouped_for("orders", &binding, LEASE, next)
        .await
        .unwrap()
        .unwrap();
    let mut execution = right.execution(&claim, next).await.unwrap();
    sqlx::query("CREATE TABLE committed_after_entry (value INTEGER)")
        .execute(execution.connection())
        .await
        .unwrap();
    execution
        .commit(next + TimeDelta::seconds(2))
        .await
        .unwrap();
    assert_eq!(
        left.inspect("tenant", id).await.unwrap().unwrap().status,
        "completed"
    );
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn grouping_replay_filters_before_limit_quota_and_audit() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("legacy.sqlite");
    let left = Store::open(&file).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", file.display()))
        .await
        .unwrap();
    let migrations = Store::migration_catalog();
    let first_grouping = migrations
        .iter()
        .position(|migration| migration.version == 202612120060)
        .unwrap();
    sqlx::migrate::Migrator {
        migrations: Cow::Borrowed(&migrations[..first_grouping]),
        ..sqlx::migrate::Migrator::DEFAULT
    }
    .run(&pool)
    .await
    .unwrap();
    let now: DateTime<Utc> = Utc::now();
    let delivery = Delivery::new(DeliveryKind::Local, "orders", now);
    let legacy = Uuid::new_v4();
    let legacy_envelope = Envelope::encode(&Work(1)).unwrap();
    sqlx::query("INSERT INTO raddle_jobs(id,source,tenant,destination,kind,message_id,envelope, \
                 fingerprint,available_at,status,max_attempts) VALUES(?,'source','tenant','orders','local',?,?,X'00',?,'dead',5)")
        .bind(legacy.to_string()).bind(legacy_envelope.id().to_string())
        .bind(legacy_envelope.to_vec().unwrap()).bind(now.timestamp_millis())
        .execute(&pool).await.unwrap();
    pool.close().await;
    left.migrate().await.unwrap();
    let right = Store::open(&file).await.unwrap();
    let grouping = Grouping::new("domain", 1).unwrap();
    let original = resolved(&Work(2));
    let compatible = stage(&right, &grouping, &original, &delivery, false).await;
    let claim = right
        .claim_grouped_for("orders", &grouping, LEASE, now)
        .await
        .unwrap()
        .unwrap();
    right
        .fail(&claim, FailureDisposition::Reject, now)
        .await
        .unwrap();
    left.set_capacity("tenant", 1).await.unwrap();
    let page = left
        .search_dead_letters(
            "tenant",
            &Filter::default(),
            Collection::Active,
            None,
            2,
            now,
        )
        .await
        .unwrap();
    assert_eq!(
        page.records
            .iter()
            .map(|row| (row.delivery, row.replayable))
            .collect::<Vec<_>>(),
        [(legacy, false), (compatible, true)]
    );
    let eligible = Filter {
        replayable_at: Some((true, now)),
        ..Filter::default()
    };
    let page = left
        .search_dead_letters("tenant", &eligible, Collection::Active, None, 1, now)
        .await
        .unwrap();
    assert_eq!((page.total, page.records[0].delivery), (1, compatible));
    assert!(
        !left
            .replay("tenant", legacy, "operator", "replay", now)
            .await
            .unwrap()
    );
    let writer = right.begin().await.unwrap();
    let all = Filter::default();
    let replay = left.replay_dead_letters("tenant", &all, "operator", "replay", now, 1);
    tokio::pin!(replay);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut replay)
            .await
            .is_err()
    );
    writer.rollback().await.unwrap();
    assert_eq!(replay.await.unwrap(), 1);
    assert_eq!(
        left.inspect("tenant", legacy)
            .await
            .unwrap()
            .unwrap()
            .status,
        "dead"
    );
    let mut scope = left.begin().await.unwrap();
    let audit: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT a.job_id,a.replayed_at,j.available_at FROM raddle_replay_audit a JOIN raddle_jobs j ON j.id=a.job_id",
    ).fetch_all(scope.connection()).await.unwrap();
    assert_eq!(
        audit,
        [(
            compatible.to_string(),
            now.timestamp_millis(),
            now.timestamp_millis()
        )]
    );
    scope.rollback().await.unwrap();
    let claim = right
        .claim_grouped_for("orders", &grouping, LEASE, now)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.id().unwrap(), compatible);
    assert_eq!(
        claim.envelope().unwrap().to_vec().unwrap(),
        original.to_vec().unwrap()
    );
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn single_and_bulk_replay_expiry_is_checked_after_writer_wait() {
    let (_directory, left, right) = fixture().await;
    let binding = Grouping::new("domain", 1).unwrap();
    let now = Utc::now();
    let expires = now + TimeDelta::minutes(1);
    let mut delivery = Delivery::new(DeliveryKind::Local, "orders", now);
    delivery.expires_at = Some(expires);
    let id = stage(&left, &binding, &resolved(&Work(1)), &delivery, false).await;
    let claim = left
        .claim_grouped_for("orders", &binding, LEASE, now)
        .await
        .unwrap()
        .unwrap();
    left.fail(&claim, FailureDisposition::Reject, now)
        .await
        .unwrap();
    left.set_capacity("tenant", 1).await.unwrap();

    let before_expiry = expires - TimeDelta::milliseconds(20);
    let filter = Filter::default();
    let page = right
        .search_dead_letters(
            "tenant",
            &filter,
            Collection::Active,
            None,
            1,
            before_expiry,
        )
        .await
        .unwrap();
    assert_eq!(page.records[0].delivery, id);
    assert!(page.records[0].replayable);

    for bulk in [false, true] {
        let writer = left.begin().await.unwrap();
        let replay = async {
            if bulk {
                right
                    .replay_dead_letters("tenant", &filter, "operator", "expired", before_expiry, 1)
                    .await
            } else {
                right
                    .replay("tenant", id, "operator", "expired", before_expiry)
                    .await
                    .map(u64::from)
            }
        };
        tokio::pin!(replay);
        assert!(
            tokio::time::timeout(Duration::from_millis(80), &mut replay)
                .await
                .is_err()
        );
        writer.rollback().await.unwrap();
        assert_eq!(replay.await.unwrap(), 0);

        let mut scope = right.begin().await.unwrap();
        let custody: (String, i64, Option<String>) =
            sqlx::query_as("SELECT status,attempts,last_error FROM raddle_jobs WHERE id=?")
                .bind(id.to_string())
                .fetch_one(scope.connection())
                .await
                .unwrap();
        assert_eq!(
            custody,
            ("dead".into(), 1, Some("rejected-or-exhausted".into()))
        );
        let quota: (i64, i64) = sqlx::query_as(
            "SELECT max_pending,(SELECT count(*) FROM raddle_jobs WHERE tenant='tenant' \
             AND status IN ('ready','active')) FROM raddle_quotas WHERE tenant='tenant'",
        )
        .fetch_one(scope.connection())
        .await
        .unwrap();
        assert_eq!(quota, (1, 0));
        let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_replay_audit")
            .fetch_one(scope.connection())
            .await
            .unwrap();
        assert_eq!(audits, 0);
        scope.rollback().await.unwrap();
    }
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn deferred_grouped_predecessor_blocks_its_explicit_key_even_without_a_slot() {
    let (_directory, left, right) = fixture().await;
    let binding = Grouping::new("domain", 1).unwrap();
    let now = Utc::now();
    let mut keyed = Delivery::new(DeliveryKind::Local, "orders", now);
    keyed.partition_key = Some("aggregate".into());
    // Both grouped jobs are exempt, so only the explicit predecessor key can block.
    let first = stage(&left, &binding, &resolved(&Work(1)), &keyed, true).await;
    let follower = stage(&right, &binding, &resolved(&Work(2)), &keyed, true).await;
    let claim = left
        .claim_grouped_for("orders", &binding, LEASE, now)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.id().unwrap(), first);
    left.fail(
        &claim,
        FailureDisposition::RetryAfter(NonZeroU32::new(60_000).unwrap()),
        now,
    )
    .await
    .unwrap();

    let deferred = now + TimeDelta::seconds(5);
    assert!(
        right
            .claim_grouped_for("orders", &binding, LEASE, deferred)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        right
            .inspect("tenant", follower)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        0
    );

    let due = now + TimeDelta::seconds(61);
    let claim = right
        .claim_grouped_for("orders", &binding, LEASE, due)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.id().unwrap(), first);
    right
        .execution(&claim, due)
        .await
        .unwrap()
        .commit(due)
        .await
        .unwrap();
    let next = left
        .claim_grouped_for("orders", &binding, LEASE, due)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.id().unwrap(), follower);
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn grouped_child_commits_or_rolls_back_with_its_parent_scope() {
    let (_directory, left, right) = fixture().await;
    let binding = Grouping::new("domain", 1).unwrap();
    let now = Utc::now();
    let parent = stage(
        &left,
        &binding,
        &resolved(&Work(1)),
        &Delivery::new(DeliveryKind::Local, "parent", now),
        false,
    )
    .await;
    let claim = left
        .claim_grouped_for("parent", &binding, LEASE, now)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.id().unwrap(), parent);
    let envelope = resolved(&Work(2));
    let delivery = Delivery::new(DeliveryKind::Local, "child", now);
    let prepared = binding
        .prepare("tenant", &envelope, &delivery, false)
        .unwrap();

    let mut execution = left.execution(&claim, now).await.unwrap();
    let discarded = execution.stage_grouped("source", &prepared).await.unwrap();
    execution.rollback().await.unwrap();
    assert!(right.inspect("tenant", discarded).await.unwrap().is_none());
    assert_eq!(
        right
            .inspect("tenant", parent)
            .await
            .unwrap()
            .unwrap()
            .status,
        "active"
    );
    let mut scope = right.begin().await.unwrap();
    let enrolled: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM raddle_grouping_endpoints WHERE destination='child')",
    )
    .fetch_one(scope.connection())
    .await
    .unwrap();
    assert!(!enrolled);
    scope.rollback().await.unwrap();

    let mut execution = left.execution(&claim, now).await.unwrap();
    let committed = execution.stage_grouped("source", &prepared).await.unwrap();
    execution.commit(now).await.unwrap();
    assert_eq!(
        right
            .inspect("tenant", parent)
            .await
            .unwrap()
            .unwrap()
            .status,
        "completed"
    );
    let child = right
        .claim_grouped_for("child", &binding, LEASE, now)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.id().unwrap(), committed);
    assert_eq!(
        child.envelope().unwrap().to_vec().unwrap(),
        envelope.to_vec().unwrap()
    );
    left.close().await;
    right.close().await;
}
