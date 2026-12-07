use std::{borrow::Cow, future, sync::Arc};

use chrono::Utc;
use raddle::wire::Codecs;
use raddle_mysql::{
    durable::{Error, HandlerFailure, NativeDeliveryState as State, Outcome, Scope, Worker},
    outbox::NativeQueue,
};
use sqlx::migrate::Migrator;

use super::{Envelope, MySqlPool, Notify, Order, Store, Uuid, WAIT, database};

async fn send(store: &Store, tenant: &str, destination: &'static str, envelope: Envelope) -> Uuid {
    let id = envelope.id();
    store
        .outbox_transaction(tenant, |mut scope| {
            Box::pin(async move { scope.stage_native(destination, &envelope).await })
        })
        .await
        .unwrap();
    let queue = store.native_queue(tenant, destination).unwrap();
    assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
    id
}

async fn create_effects(pool: &MySqlPool) {
    sqlx::query(
        "CREATE TABLE native_effects (
            tenant VARBINARY(128), destination VARBINARY(128), envelope_id BINARY(16),
            quantity INT UNSIGNED NOT NULL, PRIMARY KEY (tenant, destination, envelope_id)
         ) ENGINE=InnoDB",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn write_effect(scope: &mut Scope<'_>, order: Order) -> Result<(), HandlerFailure> {
    let query = sqlx::query("INSERT INTO native_effects VALUES (?, ?, ?, ?)")
        .bind(scope.tenant().as_bytes().to_vec())
        .bind(scope.native_destination().unwrap().as_bytes().to_vec())
        .bind(scope.envelope().id())
        .bind(order.0);
    query.execute(scope.connection()).await?;
    Ok(())
}

async fn quantity(pool: &MySqlPool, tenant: &str, destination: &str, id: Uuid) -> Option<u32> {
    sqlx::query_scalar(
        "SELECT quantity FROM native_effects WHERE tenant=? AND destination=? AND envelope_id=?",
    )
    .bind(tenant.as_bytes())
    .bind(destination.as_bytes())
    .bind(id)
    .fetch_optional(pool)
    .await
    .unwrap()
}

fn worker(
    queue: &NativeQueue,
    tenant: &'static str,
    destination: &'static str,
    expected: Envelope,
    reject: bool,
) -> Worker {
    let bytes: Arc<[u8]> = expected.to_vec().unwrap().into();
    let mut worker = Worker::for_native_queue(queue, WAIT).unwrap();
    worker
        .handle::<Order, _>(Codecs::default(), move |order, mut scope| {
            let bytes = Arc::clone(&bytes);
            Box::pin(async move {
                assert_eq!(scope.tenant(), tenant);
                assert_eq!(scope.native_destination(), Some(destination));
                assert_eq!(scope.envelope().to_vec().unwrap(), bytes.as_ref());
                write_effect(&mut scope, order).await?;
                if reject {
                    return Err(HandlerFailure::Reject);
                }
                Ok(())
            })
        })
        .unwrap();
    worker
}

fn misleading(id: Uuid, quantity: u32) -> Envelope {
    Envelope::with_identity(id, Utc::now(), &Order(quantity))
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap()
        .with_header("destination".into(), "untrusted".into())
        .unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn existing_queue_custody_admits_before_success_or_terminal_refusal() {
    static MIGRATIONS: Migrator = sqlx::migrate!();
    let pool = database().await;
    // Upgrade from the exact native sender migration set, including a row
    // that entered queue custody before durable recipient support existed.
    Migrator {
        migrations: Cow::Owned(
            MIGRATIONS
                .iter()
                .filter(|m| matches!(m.version, 202612030001 | 202612030003 | 202612030004))
                .cloned()
                .collect(),
        ),
        ..Migrator::DEFAULT
    }
    .run(&pool)
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    let primary = store.native_queue("tenant-a", "orders").unwrap();
    primary.provision().await.unwrap();
    let envelope = misleading(Uuid::new_v4(), 19);
    let id = send(&store, "tenant-a", "orders", envelope.clone()).await;
    store.migrate().await.unwrap();
    create_effects(&pool).await;
    let rejected = worker(&primary, "tenant-a", "orders", envelope.clone(), true);
    assert_eq!(
        primary.delivery_state(id).await.unwrap(),
        Some(State::Queued)
    );
    assert_eq!(rejected.run_once().await.unwrap(), Outcome::Idle);

    sqlx::query(
        "CREATE TRIGGER refuse_native_admission BEFORE UPDATE ON raddle_mysql_native_queue_items
         FOR EACH ROW BEGIN
             IF OLD.work_state='queued' AND NEW.work_state='ready' THEN
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses admission';
             END IF;
         END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let Err(Error::Database(sqlx::Error::Database(refusal))) = primary.admit_once().await else {
        panic!("recipient admission must fail on the fixture trigger");
    };
    assert_eq!(refusal.code().as_deref(), Some("45000"));
    assert_eq!(
        primary.delivery_state(id).await.unwrap(),
        Some(State::Queued)
    );
    assert_eq!(rejected.run_once().await.unwrap(), Outcome::Idle);
    sqlx::query("DROP TRIGGER refuse_native_admission")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(primary.admit_once().await.unwrap(), Some(id));
    assert_eq!(primary.admit_once().await.unwrap(), None);
    assert_eq!(
        primary.delivery_state(id).await.unwrap(),
        Some(State::Ready)
    );
    assert_eq!(quantity(&pool, "tenant-a", "orders", id).await, None);

    let options = pool.connect_options().as_ref().clone();
    pool.close().await;
    let pool = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let primary = store.native_queue("tenant-a", "orders").unwrap();
    let rejected = worker(&primary, "tenant-a", "orders", envelope.clone(), true);
    assert_eq!(
        rejected.run_once().await.unwrap(),
        Outcome::DeadLettered(id)
    );
    assert_eq!(
        primary.delivery_state(id).await.unwrap(),
        Some(State::DeadLettered)
    );
    assert_eq!(quantity(&pool, "tenant-a", "orders", id).await, None);
    assert_eq!(rejected.run_once().await.unwrap(), Outcome::Idle);
    assert_eq!(
        primary
            .received(id)
            .await
            .unwrap()
            .unwrap()
            .to_vec()
            .unwrap(),
        envelope.to_vec().unwrap()
    );

    // Sending an already dead-lettered identity again does not reopen execution.
    send(&store, "tenant-a", "orders", envelope.clone()).await;
    assert_eq!(primary.admit_once().await.unwrap(), None);
    assert_eq!(
        primary.delivery_state(id).await.unwrap(),
        Some(State::DeadLettered)
    );

    for (tenant, destination) in [("tenant-a", "returns"), ("tenant-b", "orders")] {
        let independent = store.native_queue(tenant, destination).unwrap();
        assert_eq!(independent.delivery_state(id).await.unwrap(), None);
        independent.provision().await.unwrap();
        send(&store, tenant, destination, envelope.clone()).await;
        assert_eq!(independent.admit_once().await.unwrap(), Some(id));
        let healthy = worker(&independent, tenant, destination, envelope.clone(), false);
        assert_eq!(healthy.run_once().await.unwrap(), Outcome::Completed(id));
        assert_eq!(
            independent.delivery_state(id).await.unwrap(),
            Some(State::Completed)
        );
        assert_eq!(quantity(&pool, tenant, destination, id).await, Some(19));
        assert_eq!(healthy.run_once().await.unwrap(), Outcome::Idle);
    }
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn interrupted_native_handler_retries_same_inbox_identity_without_blocking_sibling() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    create_effects(&pool).await;
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    queue.provision().await.unwrap();
    let interrupted = misleading(Uuid::from_u128(1), 20);
    let sibling = misleading(Uuid::from_u128(2), 21);
    for envelope in [&interrupted, &sibling] {
        let id = send(&store, "tenant-a", "orders", envelope.clone()).await;
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
    }

    let id = interrupted.id();
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    let mut inflight = Worker::for_native_queue(&queue, WAIT).unwrap();
    inflight
        .handle::<Order, _>(Codecs::default(), move |order, mut scope| {
            let signal = signal.clone();
            Box::pin(async move {
                assert_eq!(scope.envelope().id(), id);
                write_effect(&mut scope, order).await?;
                signal.notify_one();
                future::pending().await
            })
        })
        .unwrap();
    let mut poll = Box::pin(inflight.run_once());
    tokio::select! {
        () = entered.notified() => {},
        result = &mut poll => panic!("interrupted handler never reached the write: {result:?}"),
    }
    let healthy = worker(&queue, "tenant-a", "orders", sibling.clone(), false);
    let (completed, pending) = tokio::select! {
        current = async { (healthy.run_once().await.unwrap(), queue.delivery_state(id).await.unwrap()) } => current,
        result = &mut poll => panic!("interrupted handler finished early: {result:?}"),
    };
    assert_eq!(completed, Outcome::Completed(sibling.id()));
    assert_eq!(pending, Some(State::Ready));
    assert_eq!(
        quantity(&pool, "tenant-a", "orders", sibling.id()).await,
        Some(21)
    );
    drop(poll);
    let options = pool.connect_options().as_ref().clone();
    pool.close().await;

    let fresh = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(fresh.clone());
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    assert_eq!(quantity(&fresh, "tenant-a", "orders", id).await, None);
    assert_eq!(queue.delivery_state(id).await.unwrap(), Some(State::Ready));
    assert_eq!(queue.admit_once().await.unwrap(), None);
    let restarted = worker(&queue, "tenant-a", "orders", interrupted, false);
    assert_eq!(restarted.run_once().await.unwrap(), Outcome::Completed(id));
    assert_eq!(
        queue.delivery_state(id).await.unwrap(),
        Some(State::Completed)
    );
    assert_eq!(quantity(&fresh, "tenant-a", "orders", id).await, Some(20));
    assert_eq!(restarted.run_once().await.unwrap(), Outcome::Idle);
    fresh.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn an_existing_terminal_recipient_row_is_replayable_after_upgrade() {
    let pool = database().await;
    let mut legacy = sqlx::migrate!();
    legacy
        .migrations
        .to_mut()
        .retain(|migration| migration.version < 202612030006);
    legacy.run(&pool).await.unwrap();
    let store = Store::new(pool.clone());
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    queue.provision().await.unwrap();
    let envelope = misleading(Uuid::new_v4(), 19);
    let id = send(&store, "tenant-a", "orders", envelope.clone()).await;
    assert_eq!(queue.admit_once().await.unwrap(), Some(id));
    // This is the terminal state written by the preceding recipient revision.
    let changed = sqlx::query(
        "UPDATE raddle_mysql_native_queue_items
         SET work_state='dead', failed_at=UTC_TIMESTAMP(6), failure_code='handler-rejected'
         WHERE tenant='tenant-a' AND destination='orders' AND envelope_id=? AND work_state='ready'",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);

    store.migrate().await.unwrap();
    let selected = queue.dead_letter(id).await.unwrap().unwrap();
    assert_eq!((selected.id(), selected.episode()), (id, 1));
    assert!(
        store
            .replay_dead_letter(
                "tenant-a",
                &selected,
                "operator",
                "replay legacy terminal job"
            )
            .await
            .unwrap()
    );
    create_effects(&pool).await;
    let handler = worker(&queue, "tenant-a", "orders", envelope, false);
    assert_eq!(handler.run_once().await.unwrap(), Outcome::Completed(id));
    assert_eq!(quantity(&pool, "tenant-a", "orders", id).await, Some(19));
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn replay_returns_selected_native_dead_letter_to_its_configured_handler() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    create_effects(&pool).await;
    let id = Uuid::new_v4();
    let original = misleading(id, 31);
    let neighbor = misleading(id, 47);
    for (tenant, envelope) in [("tenant-a", &original), ("tenant-b", &neighbor)] {
        let queue = store.native_queue(tenant, "orders").unwrap();
        queue.provision().await.unwrap();
        assert_eq!(send(&store, tenant, "orders", envelope.clone()).await, id);
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        let handler = worker(&queue, tenant, "orders", envelope.clone(), true);
        assert_eq!(handler.run_once().await.unwrap(), Outcome::DeadLettered(id));
        assert_eq!(quantity(&pool, tenant, "orders", id).await, None);
    }

    let options = pool.connect_options().as_ref().clone();
    pool.close().await;
    let pool = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    let other = store.native_queue("tenant-b", "orders").unwrap();
    let failure = queue.dead_letter(id).await.unwrap().unwrap();
    let unselected = other.dead_letter(id).await.unwrap().unwrap();
    assert_eq!(
        (failure.id(), failure.episode(), failure.code()),
        (id, 1, "handler-rejected")
    );
    assert_eq!(unselected.episode(), 1);
    let healthy = worker(&queue, "tenant-a", "orders", original.clone(), false);
    assert_eq!(healthy.run_once().await.unwrap(), Outcome::Idle);
    assert!(
        !store
            .replay_dead_letter("tenant-b", &failure, "operator", "wrong tenant")
            .await
            .unwrap()
    );

    // Keep the selected key, episode and code, but make its timestamp stale.
    let changed = sqlx::query(
        "UPDATE raddle_mysql_native_queue_items
         SET failed_at=TIMESTAMPADD(MICROSECOND, 1, failed_at)
         WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='dead'",
    )
    .bind(b"tenant-a".as_slice())
    .bind(b"orders".as_slice())
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    let current = queue.dead_letter(id).await.unwrap().unwrap();
    assert_eq!(
        current.failed_at(),
        failure.failed_at() + chrono::TimeDelta::microseconds(1)
    );
    assert_eq!(current.episode(), failure.episode());
    assert_eq!(current.code(), failure.code());
    assert!(
        !store
            .replay_dead_letter("tenant-a", &failure, "operator", "stale selection")
            .await
            .unwrap()
    );
    assert_eq!(
        queue.delivery_state(id).await.unwrap(),
        Some(State::DeadLettered)
    );
    let retained = queue.dead_letter(id).await.unwrap().unwrap();
    assert_eq!(retained.failed_at(), current.failed_at());
    assert_eq!(retained.episode(), current.episode());
    assert_eq!(retained.code(), current.code());
    assert_eq!(
        queue.received(id).await.unwrap().unwrap().to_vec().unwrap(),
        original.to_vec().unwrap()
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM raddle_mysql_native_replay_audit")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);

    // A refusal to persist audit must not make this delivery available again.
    sqlx::query(
        "CREATE TRIGGER refuse_native_replay_audit BEFORE INSERT ON raddle_mysql_native_replay_audit
         FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses replay audit'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let replay = || store.replay_dead_letter("tenant-a", &current, "operator", "handler corrected");
    let Err(Error::Database(sqlx::Error::Database(refusal))) = replay().await else {
        panic!("replay must fail when the audit insert is refused");
    };
    assert_eq!(refusal.code().as_deref(), Some("45000"));
    assert_eq!(
        queue.delivery_state(id).await.unwrap(),
        Some(State::DeadLettered)
    );
    assert_eq!(
        queue.dead_letter(id).await.unwrap().unwrap().failed_at(),
        current.failed_at()
    );
    assert_eq!(healthy.run_once().await.unwrap(), Outcome::Idle);
    sqlx::query("DROP TRIGGER refuse_native_replay_audit")
        .execute(&pool)
        .await
        .unwrap();

    assert!(replay().await.unwrap());
    assert_eq!(queue.delivery_state(id).await.unwrap(), Some(State::Ready));
    assert!(queue.dead_letter(id).await.unwrap().is_none());
    assert!(!replay().await.unwrap());
    assert_eq!(queue.admit_once().await.unwrap(), None);
    eprintln!(
        "authorized replay removed the selected active dead letter and committed its original identity directly to the native inbox"
    );

    assert_eq!(healthy.run_once().await.unwrap(), Outcome::Completed(id));
    assert_eq!(healthy.run_once().await.unwrap(), Outcome::Idle);
    assert_eq!(
        queue.delivery_state(id).await.unwrap(),
        Some(State::Completed)
    );
    assert_eq!(quantity(&pool, "tenant-a", "orders", id).await, Some(31));
    assert_eq!(quantity(&pool, "tenant-b", "orders", id).await, None);
    assert_eq!(
        other.delivery_state(id).await.unwrap(),
        Some(State::DeadLettered)
    );
    assert_eq!(
        other.dead_letter(id).await.unwrap().unwrap().failed_at(),
        unselected.failed_at()
    );
    assert_eq!(
        other.received(id).await.unwrap().unwrap().to_vec().unwrap(),
        neighbor.to_vec().unwrap()
    );
    type ReplayAudit = (
        Vec<u8>,
        Vec<u8>,
        Uuid,
        u64,
        chrono::NaiveDateTime,
        Vec<u8>,
        Vec<u8>,
    );
    let audit: ReplayAudit = sqlx::query_as(
        "SELECT tenant,destination,envelope_id,failure_episode,failed_at,actor,reason
             FROM raddle_mysql_native_replay_audit",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        audit,
        (
            b"tenant-a".to_vec(),
            b"orders".to_vec(),
            id,
            1,
            current.failed_at().naive_utc(),
            b"operator".to_vec(),
            b"handler corrected".to_vec(),
        ),
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM raddle_mysql_native_replay_audit")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    eprintln!(
        "native handler committed the original UUID and bytes for tenant-a/orders; the same-ID tenant-b dead letter was unchanged"
    );
    pool.close().await;
}
