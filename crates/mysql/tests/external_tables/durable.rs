use std::{borrow::Cow, future, sync::Arc, time::Duration};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope};
use raddle_mysql::{
    Store,
    durable::{Error, HandlerFailure, Outcome, Scope, Worker},
    external_tables::Config,
    operations::{ClearedCustody, CustodyCounts},
};
use sqlx::{MySqlPool, migrate::Migrator, mysql::MySqlDatabaseError};
use tokio::sync::Notify;
use uuid::Uuid;

use super::{Order, controlled, empty_fixture, fixture, insert, listener};

const WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn selected_clear_distinguishes_native_queues_and_rolls_back_late_failure() {
    let (pool, config) = fixture().await;
    let journal = || {
        sqlx::query_as::<_, (i64, Vec<u8>)>(
            "SELECT version, checksum FROM _sqlx_migrations ORDER BY version",
        )
        .fetch_all(&pool)
    };
    let installed = journal().await.unwrap();
    let store = Store::new(pool.clone());
    let database: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let source = listener(&pool, config.clone(), controlled());
    source.provision_source().await.unwrap();
    create_effects(&pool).await;
    assert_eq!(
        store.custody_counts(&config.tenant).await.unwrap(),
        CustodyCounts::default()
    );
    let failed = Uuid::new_v4();
    insert(&pool, &config, failed, br#"{"quantity":7}"#, None).await;
    assert_eq!(source.poll_once(Utc::now()).await.unwrap().accepted, 1);
    assert_eq!(
        store.custody_counts(&config.tenant).await.unwrap(),
        CustodyCounts {
            incoming: 1,
            ..CustodyCounts::default()
        }
    );
    assert_eq!(
        worker(&pool, &config, true).run_once().await.unwrap(),
        Outcome::DeadLettered(failed)
    );
    assert_eq!(
        store.custody_counts(&config.tenant).await.unwrap(),
        CustodyCounts {
            dead_lettered: 1,
            ..CustodyCounts::default()
        }
    );
    let record = store
        .dead_letter(&config.tenant, &config.source, failed)
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .replay_dead_letter(&config.tenant, &record, "operator", "retry")
            .await
            .unwrap()
    );
    let ready = worker(&pool, &config, false);
    assert_eq!(ready.run_once().await.unwrap(), Outcome::Completed(failed));
    assert_eq!(
        store.custody_counts(&config.tenant).await.unwrap(),
        CustodyCounts {
            handled: 1,
            ..CustodyCounts::default()
        }
    );

    let envelope = Envelope::encode(&Order { quantity: 8 }).unwrap();
    let id = envelope.id();
    let future = Envelope::encode(&Order { quantity: 9 }).unwrap();
    let due = Utc::now() + chrono::TimeDelta::hours(1);
    let selected = store
        .native_queue(&config.tenant, &config.destination)
        .unwrap();
    let neighbor = store.native_queue("neighbor", &config.destination).unwrap();
    for (tenant, queue) in [(&*config.tenant, &selected), ("neighbor", &neighbor)] {
        queue.provision().await.unwrap();
        let destination = config.destination.clone();
        let (immediate, booked) = (envelope.clone(), future.clone());
        store
            .outbox_transaction(tenant, |mut scope| {
                Box::pin(async move {
                    scope.stage_native(&destination, &immediate).await?;
                    scope.stage_native_at(&destination, &booked, due).await
                })
            })
            .await
            .unwrap();
        let handled = i64::from(tenant == config.tenant);
        assert_eq!(
            store.custody_counts(tenant).await.unwrap(),
            CustodyCounts {
                outgoing: 1,
                scheduled: 1,
                handled,
                ..CustodyCounts::default()
            }
        );
        assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
        assert_eq!(queue.handoff_once().await.unwrap(), None);
        assert_eq!(
            store.custody_counts(tenant).await.unwrap(),
            CustodyCounts {
                incoming: 1,
                scheduled: 1,
                handled,
                ..CustodyCounts::default()
            }
        );
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        let mut reject = Worker::for_native_queue(queue, WAIT).unwrap();
        reject
            .handle::<Order, _>(Codecs::default(), |_, _| {
                Box::pin(async { Err(HandlerFailure::Reject) })
            })
            .unwrap();
        assert_eq!(reject.run_once().await.unwrap(), Outcome::DeadLettered(id));
        assert_eq!(
            store.custody_counts(tenant).await.unwrap(),
            CustodyCounts {
                scheduled: 1,
                dead_lettered: 1,
                handled,
                ..CustodyCounts::default()
            }
        );
        let failure = queue.dead_letter(id).await.unwrap().unwrap();
        assert!(
            store
                .replay_dead_letter(tenant, &failure, "operator", "retry")
                .await
                .unwrap()
        );
    }

    let native_audit_tenants = || {
        sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT tenant FROM raddle_mysql_native_replay_audit ORDER BY tenant",
        )
        .fetch_all(&pool)
    };
    let audit_tenants = native_audit_tenants().await.unwrap();
    assert_eq!(audit_tenants.len(), 2);
    assert!(
        store
            .clear_all_custody("wrong-database", &config.tenant)
            .await
            .is_err()
    );
    sqlx::query(
        "CREATE TRIGGER refuse_queue_clear BEFORE DELETE ON raddle_mysql_native_queue_items
                 FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refusal'",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        store
            .clear_all_custody(&database, &config.tenant)
            .await
            .is_err()
    );
    assert!(source.admitted(failed).await.unwrap().is_some());
    assert_eq!(native_audit_tenants().await.unwrap(), audit_tenants);
    assert_eq!(
        store.custody_counts(&config.tenant).await.unwrap(),
        CustodyCounts {
            incoming: 1,
            scheduled: 1,
            handled: 1,
            ..CustodyCounts::default()
        }
    );
    sqlx::query("DROP TRIGGER refuse_queue_clear")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        store
            .clear_envelope_storage(&database, &config.tenant)
            .await
            .unwrap(),
        ClearedCustody {
            outgoing: 1,
            external: 1,
            external_audits: 1,
            native_audits: 0,
            queued: 0
        },
    );
    assert!(selected.received(id).await.unwrap().is_some());
    assert!(source.admitted(failed).await.unwrap().is_none());
    assert_eq!(native_audit_tenants().await.unwrap(), audit_tenants);
    assert_eq!(
        store.custody_counts(&config.tenant).await.unwrap(),
        CustodyCounts {
            incoming: 1,
            ..CustodyCounts::default()
        }
    );
    assert_eq!(
        store
            .clear_all_custody(&database, &config.tenant)
            .await
            .unwrap(),
        ClearedCustody {
            native_audits: 1,
            queued: 1,
            ..ClearedCustody::default()
        },
    );
    assert_eq!(
        store
            .clear_all_custody(&database, &config.tenant)
            .await
            .unwrap(),
        ClearedCustody::default()
    );
    assert!(selected.received(id).await.unwrap().is_none());
    assert!(neighbor.received(id).await.unwrap().is_some());
    assert_eq!(
        native_audit_tenants().await.unwrap(),
        [b"neighbor".to_vec()]
    );
    assert_eq!(
        store.custody_counts(&config.tenant).await.unwrap(),
        CustodyCounts::default()
    );
    assert_eq!(
        store.custody_counts("neighbor").await.unwrap(),
        CustodyCounts {
            incoming: 1,
            scheduled: 1,
            ..CustodyCounts::default()
        }
    );
    assert_eq!(quantity(&pool, &config.tenant, failed).await, Some(7));
    let remaining: Vec<Vec<u8>> = sqlx::query_scalar("SELECT tenant FROM raddle_mysql_outbox")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(remaining, [b"neighbor".to_vec()]);
    let destination = config.destination.clone();
    store
        .outbox_transaction(&config.tenant, |mut scope| {
            Box::pin(async move { scope.stage_native(&destination, &envelope).await })
        })
        .await
        .unwrap();
    assert_eq!(selected.handoff_once().await.unwrap(), Some(id));
    assert_eq!(journal().await.unwrap(), installed);
    pool.close().await;
}

async fn create_effects(pool: &MySqlPool) {
    sqlx::query(
        "CREATE TABLE inbox_effects (
             tenant VARBINARY(128) NOT NULL, message_id BINARY(16) NOT NULL, quantity INT UNSIGNED,
             PRIMARY KEY (tenant, message_id)
         ) ENGINE=InnoDB",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn effect(mut scope: Scope<'_>, order: Order) -> Result<(), HandlerFailure> {
    let tenant = scope.tenant().as_bytes().to_vec();
    let id = scope.envelope().id();
    sqlx::query("INSERT INTO inbox_effects (tenant, message_id, quantity) VALUES (?,?,?)")
        .bind(tenant)
        .bind(id.as_bytes().as_slice())
        .bind(order.quantity)
        .execute(scope.connection())
        .await?;
    Ok(())
}

async fn quantity(pool: &MySqlPool, tenant: &str, id: Uuid) -> Option<u32> {
    sqlx::query_scalar("SELECT quantity FROM inbox_effects WHERE tenant=? AND message_id=?")
        .bind(tenant.as_bytes())
        .bind(id.as_bytes().as_slice())
        .fetch_optional(pool)
        .await
        .unwrap()
}

fn worker(pool: &MySqlPool, config: &Config, reject: bool) -> Worker {
    let mut worker = Worker::try_new(
        Store::new(pool.clone()),
        &config.tenant,
        &config.source,
        WAIT,
    )
    .unwrap();
    worker
        .handle::<Order, _>(Codecs::default(), move |order, scope| {
            Box::pin(async move {
                let reject = reject && order.quantity == 7;
                effect(scope, order).await?;
                if reject {
                    return Err(HandlerFailure::Reject);
                }
                Ok(())
            })
        })
        .unwrap();
    worker
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn terminal_failure_and_audited_replay_keep_tenants_and_episodes_independent() {
    let (pool, a) = fixture().await;
    let mut b = a.clone();
    b.tenant = "second-tenant".into();
    b.table = "other_incoming".into();
    let store = Store::new(pool.clone());
    let a_source = listener(&pool, a.clone(), controlled());
    let b_source = listener(&pool, b.clone(), controlled());
    a_source.provision_source().await.unwrap();
    b_source.provision_source().await.unwrap();
    create_effects(&pool).await;
    let id = Uuid::from_u128(1);
    let neighbor = Uuid::from_u128(2);
    let body = br#"{"quantity":7,"tenant":"forged"}"#;
    insert(&pool, &a, id, body, None).await;
    insert(&pool, &a, neighbor, br#"{"quantity":9}"#, None).await;
    insert(&pool, &b, id, body, None).await;
    assert_eq!(a_source.poll_once(Utc::now()).await.unwrap().accepted, 2);
    assert_eq!(b_source.poll_once(Utc::now()).await.unwrap().accepted, 1);
    let canonical = a_source
        .admitted(id)
        .await
        .unwrap()
        .unwrap()
        .to_vec()
        .unwrap();

    let a_rejects = worker(&pool, &a, true);
    assert_eq!(
        a_rejects.run_once().await.unwrap(),
        Outcome::DeadLettered(id)
    );
    assert_eq!(quantity(&pool, &a.tenant, id).await, None);
    assert_eq!(
        a_rejects.run_once().await.unwrap(),
        Outcome::Completed(neighbor)
    );
    assert_eq!(quantity(&pool, &a.tenant, neighbor).await, Some(9));
    assert_eq!(a_rejects.run_once().await.unwrap(), Outcome::Idle);
    assert_eq!(
        worker(&pool, &b, true).run_once().await.unwrap(),
        Outcome::DeadLettered(id)
    );
    let failed = store
        .dead_letter(&a.tenant, &a.source, id)
        .await
        .unwrap()
        .unwrap();
    let other = store
        .dead_letter(&b.tenant, &b.source, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed.code(), "handler-rejected");
    assert_eq!((failed.id(), failed.episode(), other.episode()), (id, 1, 1));
    assert!(
        !store
            .replay_dead_letter(&b.tenant, &failed, "operator", "wrong tenant")
            .await
            .unwrap()
    );
    assert_eq!(
        worker(&pool, &b, false).run_once().await.unwrap(),
        Outcome::Idle
    );
    assert!(
        store
            .replay_dead_letter(&b.tenant, &other, "operator-b", "resume b")
            .await
            .unwrap()
    );
    assert_eq!(
        worker(&pool, &b, false).run_once().await.unwrap(),
        Outcome::Completed(id)
    );
    assert_eq!(quantity(&pool, &b.tenant, id).await, Some(7));
    assert_eq!(quantity(&pool, &a.tenant, id).await, None);

    sqlx::query(
        "CREATE TRIGGER refuse_handler_audit BEFORE INSERT ON raddle_mysql_inbox_replay_audit
         FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refusal'",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        store
            .replay_dead_letter(&a.tenant, &failed, "operator-a", "resume a")
            .await,
        Err(Error::Database(_))
    ));
    assert_eq!(
        worker(&pool, &a, false).run_once().await.unwrap(),
        Outcome::Idle
    );
    assert_eq!(
        store
            .dead_letter(&a.tenant, &a.source, id)
            .await
            .unwrap()
            .unwrap()
            .episode(),
        1
    );
    sqlx::query("DROP TRIGGER refuse_handler_audit")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        store
            .replay_dead_letter(&a.tenant, &failed, "operator-a", "resume a")
            .await
            .unwrap()
    );
    assert!(
        !store
            .replay_dead_letter(&a.tenant, &failed, "operator-a", "duplicate")
            .await
            .unwrap()
    );
    assert_eq!(
        a_rejects.run_once().await.unwrap(),
        Outcome::DeadLettered(id)
    );
    let next = store
        .dead_letter(&a.tenant, &a.source, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.episode(), 2);
    assert!(
        !store
            .replay_dead_letter(&a.tenant, &failed, "operator-a", "stale")
            .await
            .unwrap()
    );
    assert!(
        store
            .replay_dead_letter(&a.tenant, &next, "operator-a", "fixed handler")
            .await
            .unwrap()
    );
    assert_eq!(
        worker(&pool, &a, false).run_once().await.unwrap(),
        Outcome::Completed(id)
    );
    assert_eq!(quantity(&pool, &a.tenant, id).await, Some(7));
    assert!(
        store
            .dead_letter(&a.tenant, &a.source, id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        a_source
            .admitted(id)
            .await
            .unwrap()
            .unwrap()
            .to_vec()
            .unwrap(),
        canonical
    );
    assert!(a_source.search_quarantine(0, 10).await.unwrap().is_empty());
    insert(&pool, &a, id, body, None).await;
    assert_eq!(a_source.poll_once(Utc::now()).await.unwrap().duplicates, 1);
    assert_eq!(
        worker(&pool, &a, false).run_once().await.unwrap(),
        Outcome::Idle
    );
    let audits: Vec<(Vec<u8>, u64, Vec<u8>)> = sqlx::query_as(
        "SELECT actor, failure_episode, reason FROM raddle_mysql_inbox_replay_audit
         ORDER BY actor, failure_episode",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        audits,
        [
            (b"operator-a".to_vec(), 1, b"resume a".to_vec()),
            (b"operator-a".to_vec(), 2, b"fixed handler".to_vec()),
            (b"operator-b".to_vec(), 1, b"resume b".to_vec()),
        ],
    );
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn cancelled_handler_releases_its_claim_for_a_restarted_worker() {
    let (pool, config) = fixture().await;
    create_effects(&pool).await;
    let source = listener(&pool, config.clone(), controlled());
    source.provision_source().await.unwrap();
    let first = Uuid::from_u128(1);
    let sibling = Uuid::from_u128(2);
    insert(&pool, &config, first, br#"{"quantity":11}"#, None).await;
    insert(&pool, &config, sibling, br#"{"quantity":12}"#, None).await;
    assert_eq!(source.poll_once(Utc::now()).await.unwrap().accepted, 2);

    let started = Arc::new(Notify::new());
    let signal = Arc::clone(&started);
    let mut holding = Worker::try_new(
        Store::new(pool.clone()),
        &config.tenant,
        &config.source,
        WAIT,
    )
    .unwrap();
    holding
        .handle::<Order, _>(Codecs::default(), move |order, scope| {
            let signal = Arc::clone(&signal);
            Box::pin(async move {
                assert_eq!(scope.envelope().id(), first);
                effect(scope, order).await?;
                signal.notify_one();
                future::pending().await
            })
        })
        .unwrap();
    let mut pending = Box::pin(holding.run_once());
    tokio::select! {
        () = started.notified() => {},
        outcome = &mut pending => panic!("handler finished before cancellation: {outcome:?}"),
    }
    assert_eq!(quantity(&pool, &config.tenant, first).await, None);
    assert_eq!(
        worker(&pool, &config, false).run_once().await.unwrap(),
        Outcome::Completed(sibling)
    );
    drop(pending);
    let connection = pool.connect_options().as_ref().clone();
    pool.close().await;
    let restarted = MySqlPool::connect_with(connection).await.unwrap();
    let reopened = worker(&restarted, &config, false);
    assert_eq!(
        reopened.run_once().await.unwrap(),
        Outcome::Completed(first)
    );
    assert_eq!(quantity(&restarted, &config.tenant, first).await, Some(11));
    assert_eq!(
        quantity(&restarted, &config.tenant, sibling).await,
        Some(12)
    );
    assert_eq!(reopened.run_once().await.unwrap(), Outcome::Idle);
    restarted.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn upgraded_inbox_confirms_completion_only_with_committed_business_writes() {
    static MIGRATIONS: Migrator = sqlx::migrate!();
    let (pool, config) = empty_fixture().await;
    Migrator {
        migrations: Cow::Borrowed(&MIGRATIONS.migrations[..1]),
        ..Migrator::DEFAULT
    }
    .run(&pool)
    .await
    .unwrap();
    let source = listener(&pool, config.clone(), controlled());
    source.provision_source().await.unwrap();
    let id = Uuid::new_v4();
    insert(&pool, &config, id, br#"{"quantity":17}"#, None).await;
    assert_eq!(source.poll_once(Utc::now()).await.unwrap().accepted, 1);
    Store::new(pool.clone()).migrate().await.unwrap();
    create_effects(&pool).await;
    sqlx::query(
        "CREATE TRIGGER refuse_completion BEFORE UPDATE ON raddle_mysql_external_inbox
         FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refusal'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let worker = worker(&pool, &config, false);
    assert!(matches!(worker.run_once().await, Err(Error::Database(_))));
    assert_eq!(quantity(&pool, &config.tenant, id).await, None);
    sqlx::query("DROP TRIGGER refuse_completion")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(worker.run_once().await.unwrap(), Outcome::Completed(id));
    assert_eq!(quantity(&pool, &config.tenant, id).await, Some(17));
    assert_eq!(worker.run_once().await.unwrap(), Outcome::Idle);
    pool.close().await;
}

fn database_number(error: &sqlx::Error) -> Option<u16> {
    error
        .as_database_error()?
        .try_downcast_ref::<MySqlDatabaseError>()
        .map(MySqlDatabaseError::number)
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn a_deadlock_victim_cannot_commit_follow_up_handler_writes() {
    let (pool, config) = fixture().await;
    create_effects(&pool).await;
    let source = listener(&pool, config.clone(), controlled());
    source.provision_source().await.unwrap();
    let id = Uuid::new_v4();
    insert(&pool, &config, id, br#"{"quantity":21}"#, None).await;
    assert_eq!(source.poll_once(Utc::now()).await.unwrap().accepted, 1);

    sqlx::query(
        "CREATE TABLE deadlock_fixture (id INT PRIMARY KEY, value INT NOT NULL) ENGINE=InnoDB",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut rows = sqlx::QueryBuilder::<sqlx::MySql>::new("INSERT INTO deadlock_fixture ");
    rows.push_values(1..=65, |mut row, id| {
        row.push_bind(id).push_bind(0);
    });
    rows.build().execute(&pool).await.unwrap();
    let mut heavier = pool.begin().await.unwrap();
    // The heavier participant changes many more rows, so InnoDB chooses the
    // callback's transaction as the victim when the lock cycle is formed.
    sqlx::query("UPDATE deadlock_fixture SET value=1 WHERE id BETWEEN 2 AND 65")
        .execute(&mut *heavier)
        .await
        .unwrap();
    let locked = Arc::new(Notify::new());
    let signal = Arc::clone(&locked);
    let mut victim = Worker::try_new(
        Store::new(pool.clone()),
        &config.tenant,
        &config.source,
        WAIT,
    )
    .unwrap();
    victim
        .handle::<Order, _>(Codecs::default(), move |order, mut scope| {
            let signal = Arc::clone(&signal);
            Box::pin(async move {
                // Establish the safe session setting before creating the
                // deadlock or attempting any follow-up business work.
                let autocommit: i32 = sqlx::query_scalar("SELECT @@session.autocommit")
                    .fetch_one(scope.connection())
                    .await?;
                assert_eq!(autocommit, 0);
                sqlx::query("UPDATE deadlock_fixture SET value=2 WHERE id=1")
                    .execute(scope.connection())
                    .await?;
                signal.notify_one();
                let deadlock = sqlx::query("UPDATE deadlock_fixture SET value=2 WHERE id=2")
                    .execute(scope.connection())
                    .await
                    .unwrap_err();
                assert_eq!(database_number(&deadlock), Some(1213));
                let in_transaction: i32 = sqlx::query_scalar("SELECT @@session.in_transaction")
                    .fetch_one(scope.connection())
                    .await?;
                assert_eq!(in_transaction, 0, "InnoDB rolled back the entire claim");

                effect(scope, order).await?;
                Ok(())
            })
        })
        .unwrap();
    let mut failed = Box::pin(victim.run_once());
    tokio::select! {
        () = locked.notified() => {},
        result = &mut failed => panic!("worker finished before forming the lock cycle: {result:?}"),
    }
    let (result, ()) = tokio::join!(failed, async {
        sqlx::query("UPDATE deadlock_fixture SET value=3 WHERE id=1")
            .execute(&mut *heavier)
            .await
            .unwrap();
        heavier.commit().await.unwrap();
    });
    let Err(Error::Database(error)) = result else {
        panic!("lost savepoint must fail settlement: {result:?}");
    };
    assert_eq!(database_number(&error), Some(1305));

    // Close the old pool so the worker session is gone before observing any
    // effect or reclaiming the original job from a fresh connection.
    let connection = pool.connect_options().as_ref().clone();
    pool.close().await;
    let fresh = MySqlPool::connect_with(connection).await.unwrap();
    assert_eq!(quantity(&fresh, &config.tenant, id).await, None);
    let autocommit: i32 = sqlx::query_scalar("SELECT @@session.autocommit")
        .fetch_one(&fresh)
        .await
        .unwrap();
    assert_eq!(autocommit, 1, "the server default did not change");
    let healthy = worker(&fresh, &config, false);
    assert_eq!(healthy.run_once().await.unwrap(), Outcome::Completed(id));
    assert_eq!(quantity(&fresh, &config.tenant, id).await, Some(21));
    assert_eq!(healthy.run_once().await.unwrap(), Outcome::Idle);
    fresh.close().await;
}
