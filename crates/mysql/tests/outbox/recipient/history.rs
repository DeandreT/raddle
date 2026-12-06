use std::borrow::Cow;

use chrono::{TimeDelta, Utc};
use raddle_mysql::durable::{ArchiveFilter, DeadLetterFilter};
use sqlx::migrate::Migrator;

use super::{Outcome, Store, Uuid, create_effects, database, misleading, quantity, send, worker};

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn replay_history_survives_repeat_failure_and_expires_independently() {
    static MIGRATIONS: Migrator = sqlx::migrate!();
    let pool = database().await;
    let retention = MIGRATIONS
        .iter()
        .position(|migration| migration.version == 202612060020)
        .unwrap();
    Migrator {
        migrations: Cow::Borrowed(&MIGRATIONS.migrations[..retention]),
        ..Migrator::DEFAULT
    }
    .run(&pool)
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    create_effects(&pool).await;
    let original = misleading(Uuid::new_v4(), 9);
    let id = original.id();
    let legacy = store.native_queue("legacy", "orders").unwrap();
    legacy.provision().await.unwrap();
    sqlx::query(
        "INSERT INTO raddle_mysql_native_queue_items
         (tenant,destination,envelope_id,envelope,work_state,failure_episode,failed_at,failure_code)
         VALUES ('legacy','orders',?,?,'dead',2,UTC_TIMESTAMP(6),'handler-rejected')",
    )
    .bind(id)
    .bind(original.to_vec().unwrap())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO raddle_mysql_native_replay_audit
         (tenant,destination,envelope_id,failure_episode,failed_at,replayed_at,actor,reason)
         VALUES ('legacy','orders',?,1,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6),'pre-upgrade','kept')",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    let checksums = "SELECT version, checksum FROM _sqlx_migrations ORDER BY version";
    let before: Vec<(i64, Vec<u8>)> = sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    store.migrate().await.unwrap();
    let after: Vec<(i64, Vec<u8>)> = sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    assert_eq!(&after[..before.len()], &before);
    assert_eq!(after[before.len()].0, 202612060020);
    assert_eq!(
        legacy.replay_history(id, 0, 10).await.unwrap()[0].actor,
        "pre-upgrade"
    );
    for tenant in ["north", "south"] {
        let queue = store.native_queue(tenant, "orders").unwrap();
        queue.provision().await.unwrap();
        send(&store, tenant, "orders", original.clone()).await;
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        let refusing = worker(&queue, tenant, "orders", original.clone(), true);
        for _ in 0..2 {
            assert_eq!(
                refusing.run_once().await.unwrap(),
                Outcome::DeadLettered(id)
            );
            let failed = queue.dead_letter(id).await.unwrap().unwrap();
            assert!(
                store
                    .replay_dead_letter(tenant, &failed, "operator", "reviewed")
                    .await
                    .unwrap()
            );
        }
        assert_eq!(
            refusing.run_once().await.unwrap(),
            Outcome::DeadLettered(id)
        );
        assert_eq!(quantity(&pool, tenant, "orders", id).await, None);
    }
    let reopened = Store::new(pool.clone());
    let north = reopened.native_queue("north", "orders").unwrap();
    let south = reopened.native_queue("south", "orders").unwrap();
    let first = north.replay_history(id, 0, 1).await.unwrap().pop().unwrap();
    let second = north
        .replay_history(id, first.episode, 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!((first.episode, second.episode), (1, 2));
    assert_eq!(
        (first.actor.as_str(), second.reason.as_str()),
        ("operator", "reviewed")
    );
    assert!(
        north
            .replay_history(id, second.episode, 1)
            .await
            .unwrap()
            .is_empty()
    );
    let current = north.dead_letter(id).await.unwrap().unwrap();
    assert_eq!(current.episode(), 3);
    assert!(north.archive_dead_letter(&current).await.unwrap());
    let future = Utc::now() + TimeDelta::minutes(1);
    let past = Utc::now() - TimeDelta::minutes(1);
    assert_eq!(north.prune_replay_history(past, 1).await.unwrap(), 0);
    assert_eq!(north.prune_replay_history(future, 1).await.unwrap(), 1);
    assert_eq!(north.replay_history(id, 0, 10).await.unwrap()[0].episode, 2);
    assert_eq!(north.prune_replay_history(future, 10).await.unwrap(), 1);
    assert_eq!(south.replay_history(id, 0, 10).await.unwrap().len(), 2);
    let archived = north.dead_letter(id).await.unwrap().unwrap();
    assert_eq!(archived.episode(), current.episode());
    assert!(archived.archived_at().is_some());
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn discard_and_archive_expiry_leave_history_and_other_tenants_intact() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    create_effects(&pool).await;
    let north = store.native_queue("north", "orders").unwrap();
    let south = store.native_queue("south", "orders").unwrap();
    north.provision().await.unwrap();
    south.provision().await.unwrap();
    let item = misleading(Uuid::new_v4(), 9)
        .with_header("schedule".into(), "nightly".into())
        .unwrap();
    let other = misleading(Uuid::new_v4(), 8);
    for (tenant, queue, envelope) in [
        ("north", &north, &item),
        ("north", &north, &other),
        ("south", &south, &item),
    ] {
        send(&store, tenant, "orders", envelope.clone()).await;
        assert_eq!(queue.admit_once().await.unwrap(), Some(envelope.id()));
        let rejecting = worker(queue, tenant, "orders", envelope.clone(), true);
        assert_eq!(
            rejecting.run_once().await.unwrap(),
            Outcome::DeadLettered(envelope.id())
        );
        let failed = queue.dead_letter(envelope.id()).await.unwrap().unwrap();
        assert!(
            store
                .replay_dead_letter(tenant, &failed, "operator", "first review")
                .await
                .unwrap()
        );
        assert_eq!(
            rejecting.run_once().await.unwrap(),
            Outcome::DeadLettered(envelope.id())
        );
        let failed = queue.dead_letter(envelope.id()).await.unwrap().unwrap();
        assert!(queue.archive_dead_letter(&failed).await.unwrap());
    }

    let filter = DeadLetterFilter {
        ids: Some(vec![item.id(), other.id()]),
        archive: ArchiveFilter::Archived,
        headers: [("schedule".into(), "nightly".into())].into(),
        failed_from: Some(Utc::now() - TimeDelta::minutes(1)),
        failed_until: Some(Utc::now() + TimeDelta::minutes(1)),
        ..Default::default()
    };
    assert_eq!(north.discard_dead_letters(&filter).await.unwrap(), 1);
    assert_eq!(north.discard_dead_letters(&filter).await.unwrap(), 0);
    assert!(north.dead_letter(item.id()).await.unwrap().is_none());
    assert!(south.dead_letter(item.id()).await.unwrap().is_some());
    assert_eq!(
        north.replay_history(item.id(), 0, 10).await.unwrap().len(),
        1
    );

    send(&store, "north", "orders", item.clone()).await;
    assert_eq!(north.admit_once().await.unwrap(), Some(item.id()));
    let rejecting = worker(&north, "north", "orders", item.clone(), true);
    assert_eq!(
        rejecting.run_once().await.unwrap(),
        Outcome::DeadLettered(item.id())
    );
    let failed = north.dead_letter(item.id()).await.unwrap().unwrap();
    assert!(
        store
            .replay_dead_letter("north", &failed, "operator", "second review")
            .await
            .unwrap()
    );
    assert_eq!(
        rejecting.run_once().await.unwrap(),
        Outcome::DeadLettered(item.id())
    );
    assert_eq!(
        north.replay_history(item.id(), 0, 10).await.unwrap().len(),
        2
    );

    let past = Utc::now() - TimeDelta::minutes(1);
    let future = Utc::now() + TimeDelta::minutes(1);
    assert_eq!(north.prune_archived_dead_letters(past, 1).await.unwrap(), 0);
    assert_eq!(
        north.prune_archived_dead_letters(future, 1).await.unwrap(),
        1
    );
    assert_eq!(
        north.prune_archived_dead_letters(future, 1).await.unwrap(),
        0
    );
    assert!(north.dead_letter(other.id()).await.unwrap().is_none());
    assert!(north.dead_letter(item.id()).await.unwrap().is_some());
    assert!(south.dead_letter(item.id()).await.unwrap().is_some());
    assert_eq!(
        north.replay_history(other.id(), 0, 10).await.unwrap().len(),
        1
    );
}
