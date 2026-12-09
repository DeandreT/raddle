use std::{future, sync::Arc};

use chrono::Utc;
use raddle::wire::{Codecs, WireMessage};
use raddle_mysql::{
    durable::{Error, HandlerFailure, NativeDeliveryState as State, Outcome, Scope, Worker},
    outbox::NativeQueue,
};

use super::{Envelope, MySqlPool, Notify, Order, Store, Uuid, WAIT, database};

#[path = "recipient/archive.rs"]
mod archive;
#[path = "recipient/history.rs"]
mod history;
#[path = "recipient/hosted.rs"]
mod hosted;
#[path = "recipient/query.rs"]
mod query;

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

pub(super) type Journal = Vec<(i64, bool, Vec<u8>)>;

pub(super) async fn installed_migrations(pool: &MySqlPool) -> Journal {
    sqlx::query_as("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}

pub(super) async fn install_predecessor(pool: &MySqlPool, incoming: &[i64]) -> Journal {
    let mut predecessor = sqlx::migrate!();
    let expected: Journal = predecessor
        .iter()
        .map(|migration| (migration.version, true, migration.checksum.to_vec()))
        .collect();
    assert!(
        incoming
            .iter()
            .all(|id| expected.iter().any(|(version, _, _)| version == id))
    );
    predecessor
        .migrations
        .to_mut()
        .retain(|migration| !incoming.contains(&migration.version));
    predecessor.run(pool).await.unwrap();
    assert_eq!(
        installed_migrations(pool).await,
        expected
            .iter()
            .filter(|(version, _, _)| !incoming.contains(version))
            .cloned()
            .collect::<Journal>()
    );
    expected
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

async fn terminal_before_upgrade(
    pool: &MySqlPool,
    tenant: &str,
    destination: &str,
    id: Uuid,
    code: &str,
) {
    // Seed the exact terminal state written by the previous worker schema.
    let result = sqlx::query(
        "UPDATE raddle_mysql_native_queue_items
         SET work_state='dead', failed_at=UTC_TIMESTAMP(6), failure_code=?, failure_episode=1
         WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='ready'",
    )
    .bind(code.as_bytes())
    .bind(tenant.as_bytes())
    .bind(destination.as_bytes())
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(result.rows_affected(), 1);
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
    let pool = database().await;
    // Keep unrelated migrations installed. These named native migrations
    // introduce the recipient schema or depend on its columns.
    let expected = install_predecessor(
        &pool,
        &[
            202612030005,
            202612030006,
            202612030007,
            202612030008,
            202612030014,
            202612060020,
            202612060021,
        ],
    )
    .await;
    let store = Store::new(pool.clone());
    let primary = store.native_queue("tenant-a", "orders").unwrap();
    primary.provision().await.unwrap();
    let envelope = misleading(Uuid::new_v4(), 19);
    let id = send(&store, "tenant-a", "orders", envelope.clone()).await;
    store.migrate().await.unwrap();
    assert_eq!(installed_migrations(&pool).await, expected);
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
    // Closing the client socket does not wait for the server's rollback.
    let mut barrier = fresh.begin().await.unwrap();
    let lock_released = sqlx::query_scalar::<_, Uuid>(
        "SELECT envelope_id FROM raddle_mysql_native_queue_items
         WHERE tenant='tenant-a' AND destination='orders' AND envelope_id=? FOR UPDATE",
    )
    .bind(id)
    .fetch_one(&mut *barrier);
    assert_eq!(
        tokio::time::timeout(WAIT, lock_released)
            .await
            .unwrap()
            .unwrap(),
        id
    );
    barrier.rollback().await.unwrap();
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
    // Retention needs the replay audit table created by the incoming migration.
    let expected = install_predecessor(&pool, &[202612030006, 202612060020]).await;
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
    assert_eq!(installed_migrations(&pool).await, expected);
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
async fn a_filtered_native_page_replays_only_its_previewed_episodes() {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct UnregisteredOrder(u32);

    impl raddle::wire::WireMessage for UnregisteredOrder {
        const NAME: &'static str = "fixture.mysql-unregistered-order";
        const VERSION: u32 = 1;
    }

    let pool = database().await;
    let expected = install_predecessor(&pool, &[202612030007]).await;
    let store = Store::new(pool.clone());
    create_effects(&pool).await;
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    let first = misleading(Uuid::from_u128(1), 31);
    let second = misleading(Uuid::from_u128(3), 37);
    let beyond_page = misleading(Uuid::from_u128(4), 41);
    let different_code =
        Envelope::with_identity(Uuid::from_u128(2), Utc::now(), &UnregisteredOrder(43)).unwrap();

    for (tenant, destination, envelope) in [
        ("tenant-a", "orders", &first),
        ("tenant-a", "orders", &second),
        ("tenant-a", "orders", &beyond_page),
        ("tenant-b", "orders", &first),
        ("tenant-a", "returns", &first),
    ] {
        let recipient = store.native_queue(tenant, destination).unwrap();
        recipient.provision().await.unwrap();
        let id = send(&store, tenant, destination, envelope.clone()).await;
        assert_eq!(recipient.admit_once().await.unwrap(), Some(id));
        terminal_before_upgrade(&pool, tenant, destination, id, "handler-rejected").await;
        assert_eq!(quantity(&pool, tenant, destination, id).await, None);
    }
    let id = send(&store, "tenant-a", "orders", different_code.clone()).await;
    assert_eq!(queue.admit_once().await.unwrap(), Some(id));
    terminal_before_upgrade(&pool, "tenant-a", "orders", id, "unregistered-contract").await;
    store.migrate().await.unwrap();
    assert_eq!(installed_migrations(&pool).await, expected);
    assert_eq!(
        queue.dead_letter(id).await.unwrap().unwrap().code(),
        "unregistered-contract"
    );

    let page = queue
        .dead_letters_by_code("handler-rejected", None, 2)
        .await
        .unwrap();
    let episodes: Vec<_> = page
        .items()
        .iter()
        .map(|failure| (failure.id(), failure.episode(), failure.code()))
        .collect();
    assert_eq!(
        episodes,
        [
            (first.id(), 1, "handler-rejected"),
            (second.id(), 1, "handler-rejected")
        ]
    );
    assert_eq!(page.next_after(), Some(second.id()));
    let next = queue
        .dead_letters_by_code("handler-rejected", page.next_after(), 2)
        .await
        .unwrap();
    assert_eq!(next.items().len(), 1);
    assert_eq!(next.items()[0].id(), beyond_page.id());
    assert_eq!(next.next_after(), None);
    let no_match = queue
        .dead_letters_by_code("HANDLER-REJECTED", None, 2)
        .await
        .unwrap();
    assert!(no_match.items().is_empty());
    assert!(
        no_match
            .replay("operator", "empty page")
            .await
            .unwrap()
            .is_empty()
    );

    let audit_count = || {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM raddle_mysql_native_replay_audit")
            .fetch_one(&pool)
    };
    let check_dead = async |id| {
        assert_eq!(
            queue.delivery_state(id).await.unwrap(),
            Some(State::DeadLettered)
        );
    };
    check_dead(first.id()).await;
    check_dead(second.id()).await;
    assert_eq!(audit_count().await.unwrap(), 0);

    // Allow the first audit, then fail the second to exercise whole-page rollback.
    sqlx::query(
        "CREATE TRIGGER refuse_second_native_audit BEFORE INSERT ON raddle_mysql_native_replay_audit
         FOR EACH ROW BEGIN
             IF NEW.envelope_id = X'00000000000000000000000000000003' THEN
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses second replay audit';
             END IF;
         END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let replay = || page.replay("operator", "corrected handler");
    let Err(Error::Database(sqlx::Error::Database(refusal))) = replay().await else {
        panic!("refusing the second audit must roll back the page");
    };
    assert_eq!(refusal.code().as_deref(), Some("45000"));
    assert_eq!(audit_count().await.unwrap(), 0);
    check_dead(first.id()).await;
    check_dead(second.id()).await;
    sqlx::query("DROP TRIGGER refuse_second_native_audit")
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(replay().await.unwrap(), [first.id(), second.id()]);
    assert!(replay().await.unwrap().is_empty());
    assert_eq!(queue.admit_once().await.unwrap(), None);
    for (envelope, expected) in [(&first, 31), (&second, 37)] {
        let id = envelope.id();
        assert_eq!(queue.delivery_state(id).await.unwrap(), Some(State::Ready));
        assert!(queue.dead_letter(id).await.unwrap().is_none());
        let handler = worker(&queue, "tenant-a", "orders", envelope.clone(), false);
        assert_eq!(handler.run_once().await.unwrap(), Outcome::Completed(id));
        assert_eq!(
            quantity(&pool, "tenant-a", "orders", id).await,
            Some(expected)
        );
    }
    let rejecting = worker(&queue, "tenant-a", "orders", first.clone(), true);
    assert_eq!(rejecting.run_once().await.unwrap(), Outcome::Idle);

    for (tenant, destination, envelope) in [
        ("tenant-a", "orders", &different_code),
        ("tenant-a", "orders", &beyond_page),
        ("tenant-b", "orders", &first),
        ("tenant-a", "returns", &first),
    ] {
        let recipient = store.native_queue(tenant, destination).unwrap();
        let id = envelope.id();
        assert_eq!(
            recipient.delivery_state(id).await.unwrap(),
            Some(State::DeadLettered)
        );
        assert_eq!(
            recipient
                .received(id)
                .await
                .unwrap()
                .unwrap()
                .to_vec()
                .unwrap(),
            envelope.to_vec().unwrap()
        );
        assert_eq!(quantity(&pool, tenant, destination, id).await, None);
    }

    type Audit = (Uuid, u64, chrono::NaiveDateTime);
    let audit: Vec<Audit> = sqlx::query_as(
        "SELECT envelope_id,failure_episode,failed_at FROM raddle_mysql_native_replay_audit
         WHERE tenant=? AND destination=? AND actor=? AND reason=? ORDER BY envelope_id",
    )
    .bind(b"tenant-a".as_slice())
    .bind(b"orders".as_slice())
    .bind(b"operator".as_slice())
    .bind(b"corrected handler".as_slice())
    .fetch_all(&pool)
    .await
    .unwrap();
    let expected: Vec<_> = page
        .items()
        .iter()
        .map(|failure| {
            (
                failure.id(),
                failure.episode(),
                failure.failed_at().naive_utc(),
            )
        })
        .collect();
    assert_eq!(audit, expected);
    assert_eq!(audit_count().await.unwrap(), 2);
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn replay_all_by_contract_reopens_every_match_in_the_bound_queue() {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct OtherOrder;

    impl WireMessage for OtherOrder {
        const NAME: &'static str = "fixture.mysql-other-order";
        const VERSION: u32 = 1;
    }

    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    create_effects(&pool).await;
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    queue.provision().await.unwrap();
    let originals: Vec<_> = (1..=12)
        .map(|index| misleading(Uuid::from_u128(u128::from(index) * 2), index))
        .collect();
    let already_ready = misleading(Uuid::from_u128(1), 31);
    let other_contract = Envelope::with_identity(Uuid::from_u128(3), Utc::now(), &OtherOrder)
        .unwrap()
        .with_header("contract".into(), Order::NAME.into())
        .unwrap();
    for envelope in originals.iter().chain([&already_ready]) {
        let id = send(&store, "tenant-a", "orders", envelope.clone()).await;
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        let reject = worker(&queue, "tenant-a", "orders", envelope.clone(), true);
        assert_eq!(reject.run_once().await.unwrap(), Outcome::DeadLettered(id));
    }
    let other_id = send(&store, "tenant-a", "orders", other_contract.clone()).await;
    assert_eq!(queue.admit_once().await.unwrap(), Some(other_id));
    let mut reject = Worker::for_native_queue(&queue, WAIT).unwrap();
    reject
        .handle::<OtherOrder, _>(Codecs::default(), |_, _| {
            Box::pin(async { Err(HandlerFailure::Reject) })
        })
        .unwrap();
    assert_eq!(
        reject.run_once().await.unwrap(),
        Outcome::DeadLettered(other_id)
    );
    assert_eq!(
        queue.dead_letter(other_id).await.unwrap().unwrap().code(),
        "handler-rejected"
    );

    let neighbor = &originals[0];
    let neighbors = [("tenant-b", "orders"), ("tenant-a", "returns")];
    for (tenant, destination) in neighbors {
        let other = store.native_queue(tenant, destination).unwrap();
        other.provision().await.unwrap();
        let id = send(&store, tenant, destination, neighbor.clone()).await;
        assert_eq!(other.admit_once().await.unwrap(), Some(id));
        let reject = worker(&other, tenant, destination, neighbor.clone(), true);
        assert_eq!(reject.run_once().await.unwrap(), Outcome::DeadLettered(id));
    }
    let control = queue
        .dead_letter(already_ready.id())
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .replay_dead_letter("tenant-a", &control, "operator", "individual replay")
            .await
            .unwrap()
    );
    let preview = queue
        .dead_letters_by_code("handler-rejected", None, 10)
        .await
        .unwrap();
    assert_eq!(preview.items().len(), 10);
    assert!(preview.next_after().is_some());

    // The last audit is beyond the first scan batch.
    sqlx::query(
        "CREATE TRIGGER refuse_last_contract_replay BEFORE INSERT ON raddle_mysql_native_replay_audit
         FOR EACH ROW BEGIN
             IF NEW.envelope_id = X'00000000000000000000000000000018' THEN
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses last replay audit';
             END IF;
         END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let replay =
        || queue.replay_all_dead_letters_by_contract(Order::NAME, "operator", "contract fix");
    let Err(Error::Database(sqlx::Error::Database(refusal))) = replay().await else {
        panic!("audit refusal beyond the first batch must roll back all matches");
    };
    assert_eq!(refusal.code().as_deref(), Some("45000"));
    for envelope in &originals {
        assert_eq!(
            queue.delivery_state(envelope.id()).await.unwrap(),
            Some(State::DeadLettered)
        );
    }
    type Audit = (Uuid, u64, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>);
    let audit = || {
        sqlx::query_as::<_, Audit>(
            "SELECT envelope_id,failure_episode,tenant,destination,actor,reason
             FROM raddle_mysql_native_replay_audit ORDER BY envelope_id",
        )
        .fetch_all(&pool)
    };
    assert_eq!(audit().await.unwrap().len(), 1);
    sqlx::query("DROP TRIGGER refuse_last_contract_replay")
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(replay().await.unwrap(), 12);
    assert_eq!(replay().await.unwrap(), 0);
    assert_eq!(queue.admit_once().await.unwrap(), None);
    let rows = audit().await.unwrap();
    assert_eq!(rows.len(), 13);
    assert_eq!((rows[0].0, rows[0].1), (already_ready.id(), 1));
    assert_eq!(rows[0].5, b"individual replay");
    for (row, envelope) in rows[1..].iter().zip(&originals) {
        assert_eq!((row.0, row.1), (envelope.id(), 1));
        assert_eq!((&row.2[..], &row.3[..]), (&b"tenant-a"[..], &b"orders"[..]));
        assert_eq!(
            (&row.4[..], &row.5[..]),
            (&b"operator"[..], &b"contract fix"[..])
        );
    }
    for envelope in std::iter::once(&already_ready).chain(&originals) {
        let id = envelope.id();
        assert_eq!(queue.delivery_state(id).await.unwrap(), Some(State::Ready));
        assert!(queue.dead_letter(id).await.unwrap().is_none());
        let handler = worker(&queue, "tenant-a", "orders", envelope.clone(), false);
        assert_eq!(handler.run_once().await.unwrap(), Outcome::Completed(id));
    }
    assert_eq!(reject.run_once().await.unwrap(), Outcome::Idle);
    for (tenant, destination, envelope) in [
        ("tenant-a", "orders", &other_contract),
        ("tenant-b", "orders", neighbor),
        ("tenant-a", "returns", neighbor),
    ] {
        let other = store.native_queue(tenant, destination).unwrap();
        let id = envelope.id();
        assert_eq!(
            other.delivery_state(id).await.unwrap(),
            Some(State::DeadLettered)
        );
        assert_eq!(other.dead_letter(id).await.unwrap().unwrap().episode(), 1);
        assert_eq!(
            other.received(id).await.unwrap().unwrap().to_vec().unwrap(),
            envelope.to_vec().unwrap()
        );
        assert_eq!(quantity(&pool, tenant, destination, id).await, None);
    }
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn replay_requests_survive_reopen_without_dispatch_until_recovered() {
    const REPLAY_REQUESTS: i64 = 202612030008;

    #[derive(serde::Serialize, serde::Deserialize)]
    struct OtherContract;

    impl WireMessage for OtherContract {
        const NAME: &'static str = "fixture.mysql-staged-other";
        const VERSION: u32 = 1;
    }

    let pool = database().await;
    let expected = install_predecessor(&pool, &[REPLAY_REQUESTS]).await;
    let store = Store::new(pool.clone());
    create_effects(&pool).await;
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    let neighbor = store.native_queue("tenant-b", "orders").unwrap();
    queue.provision().await.unwrap();
    neighbor.provision().await.unwrap();
    let first = misleading(Uuid::from_u128(1), 19);
    let second = misleading(Uuid::from_u128(3), 37);
    let other = Envelope::with_identity(Uuid::from_u128(2), Utc::now(), &OtherContract).unwrap();
    for (tenant, queue, envelope) in [
        ("tenant-a", &queue, &first),
        ("tenant-a", &queue, &second),
        ("tenant-b", &neighbor, &first),
    ] {
        let id = send(&store, tenant, "orders", envelope.clone()).await;
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        terminal_before_upgrade(&pool, tenant, "orders", id, "handler-rejected").await;
        assert_eq!(quantity(&pool, tenant, "orders", id).await, None);
    }
    let id = send(&store, "tenant-a", "orders", other.clone()).await;
    assert_eq!(queue.admit_once().await.unwrap(), Some(id));
    terminal_before_upgrade(&pool, "tenant-a", "orders", id, "handler-rejected").await;
    store.migrate().await.unwrap();
    assert_eq!(
        queue.dead_letter(id).await.unwrap().unwrap().code(),
        "handler-rejected"
    );

    assert_eq!(installed_migrations(&pool).await, expected);
    println!(
        "preserved {} installed SQLx checksums; added only {REPLAY_REQUESTS}",
        expected.len() - 1
    );
    let first_id = first.id();
    let second_id = second.id();
    assert_eq!(queue.replay_requested_at(first_id).await.unwrap(), None);
    assert_eq!(queue.recover_replay_once().await.unwrap(), None);
    assert_eq!(
        queue
            .request_replay_all_dead_letters_by_contract(Order::NAME, "operator", "staged fix")
            .await
            .unwrap(),
        2
    );
    let marked_at = queue.replay_requested_at(first_id).await.unwrap().unwrap();
    assert!(
        queue
            .replay_requested_at(second_id)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        queue
            .request_replay_all_dead_letters_by_contract(Order::NAME, "other-op", "repeat")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        queue.replay_requested_at(first_id).await.unwrap(),
        Some(marked_at)
    );
    for id in [first_id, second_id] {
        assert_eq!(
            queue.delivery_state(id).await.unwrap(),
            Some(State::DeadLettered)
        );
        assert_eq!(queue.dead_letter(id).await.unwrap().unwrap().episode(), 1);
        assert_eq!(quantity(&pool, "tenant-a", "orders", id).await, None);
    }
    assert_eq!(queue.replay_requested_at(other.id()).await.unwrap(), None);
    assert_eq!(neighbor.replay_requested_at(first_id).await.unwrap(), None);
    let reject = worker(&queue, "tenant-a", "orders", first.clone(), true);
    assert_eq!(reject.run_once().await.unwrap(), Outcome::Idle);
    let count = "SELECT COUNT(*) FROM raddle_mysql_native_replay_audit";
    assert_eq!(
        sqlx::query_scalar::<_, i64>(count)
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );

    let options = pool.connect_options().as_ref().clone();
    pool.close().await;
    let pool = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    let neighbor = store.native_queue("tenant-b", "orders").unwrap();
    assert_eq!(
        queue.replay_requested_at(first_id).await.unwrap(),
        Some(marked_at)
    );
    let idle = worker(&queue, "tenant-a", "orders", first.clone(), false);
    assert_eq!(idle.run_once().await.unwrap(), Outcome::Idle);

    sqlx::query(
        "CREATE TRIGGER refuse_staged_replay_audit BEFORE INSERT ON raddle_mysql_native_replay_audit
         FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses recovery audit'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let Err(Error::Database(sqlx::Error::Database(refusal))) = queue.recover_replay_once().await
    else {
        panic!("recovery must fail when the replay audit is refused");
    };
    assert_eq!(refusal.code().as_deref(), Some("45000"));
    assert_eq!(idle.run_once().await.unwrap(), Outcome::Idle);
    assert_eq!(
        queue.replay_requested_at(first_id).await.unwrap(),
        Some(marked_at)
    );
    assert!(
        queue
            .replay_requested_at(second_id)
            .await
            .unwrap()
            .is_some()
    );
    sqlx::query("DROP TRIGGER refuse_staged_replay_audit")
        .execute(&pool)
        .await
        .unwrap();

    let recovered = queue.recover_replay_once().await.unwrap().unwrap();
    assert!([first_id, second_id].contains(&recovered));
    assert_eq!(
        queue.delivery_state(recovered).await.unwrap(),
        Some(State::Ready)
    );
    assert!(
        queue
            .replay_requested_at(recovered)
            .await
            .unwrap()
            .is_none()
    );
    let pending = if recovered == first_id {
        second_id
    } else {
        first_id
    };
    assert_eq!(
        queue.delivery_state(pending).await.unwrap(),
        Some(State::DeadLettered)
    );
    assert!(queue.replay_requested_at(pending).await.unwrap().is_some());
    assert_eq!(queue.recover_replay_once().await.unwrap(), Some(pending));
    assert_eq!(queue.recover_replay_once().await.unwrap(), None);
    assert_eq!(neighbor.recover_replay_once().await.unwrap(), None);
    assert_eq!(queue.admit_once().await.unwrap(), None);
    assert_eq!(
        queue
            .request_replay_all_dead_letters_by_contract(Order::NAME, "operator", "after recovery")
            .await
            .unwrap(),
        0
    );

    let audits: Vec<(Uuid, u64)> = sqlx::query_as(
        "SELECT envelope_id,failure_episode FROM raddle_mysql_native_replay_audit
         WHERE tenant='tenant-a' AND destination='orders' AND actor='operator'
               AND reason='staged fix' ORDER BY envelope_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(audits, [(first_id, 1), (second_id, 1)]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(count)
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
    for (envelope, value) in [(&first, 19), (&second, 37)] {
        let id = envelope.id();
        assert_eq!(quantity(&pool, "tenant-a", "orders", id).await, None);
        let handler = worker(&queue, "tenant-a", "orders", envelope.clone(), false);
        assert_eq!(handler.run_once().await.unwrap(), Outcome::Completed(id));
        assert_eq!(quantity(&pool, "tenant-a", "orders", id).await, Some(value));
    }
    assert_eq!(idle.run_once().await.unwrap(), Outcome::Idle);
    assert_eq!(queue.recover_replay_once().await.unwrap(), None);
    for (tenant, queue, envelope) in [
        ("tenant-a", &queue, &other),
        ("tenant-b", &neighbor, &first),
    ] {
        let id = envelope.id();
        assert_eq!(
            queue.delivery_state(id).await.unwrap(),
            Some(State::DeadLettered)
        );
        assert_eq!(queue.replay_requested_at(id).await.unwrap(), None);
        assert_eq!(
            queue.received(id).await.unwrap().unwrap().to_vec().unwrap(),
            envelope.to_vec().unwrap()
        );
        assert_eq!(quantity(&pool, tenant, "orders", id).await, None);
    }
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
