use std::borrow::Cow;

use raddle::wire::WireMessage;
use raddle_mysql::outbox::NativeQueue;
use sqlx::migrate::Migrator;

use super::{
    Envelope, MySqlPool, Order, Outcome, State, Store, Uuid, create_effects, database, misleading,
    quantity, send, worker,
};

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn archived_native_episode_survives_reopen_and_restores_without_replay() {
    static MIGRATIONS: Migrator = sqlx::migrate!();
    let pool = database().await;
    let (previous, _) = MIGRATIONS.migrations.split_last().unwrap();
    assert_eq!(previous.version, 202612030014);
    Migrator {
        migrations: Cow::Borrowed(&MIGRATIONS.migrations[..MIGRATIONS.migrations.len() - 1]),
        ..Migrator::DEFAULT
    }
    .run(&pool)
    .await
    .unwrap();
    create_effects(&pool).await;
    let store = Store::new(pool.clone());
    let selected = store.native_queue("north", "orders").unwrap();
    let neighbor = store.native_queue("north", "returns").unwrap();
    let sibling = store.native_queue("south", "orders").unwrap();
    let original = misleading(Uuid::from_u128(1), 27);
    let id = original.id();
    let original_bytes = original.to_vec().unwrap();
    for (tenant, destination, queue) in [
        ("north", "orders", &selected),
        ("north", "returns", &neighbor),
        ("south", "orders", &sibling),
    ] {
        queue.provision().await.unwrap();
        assert_eq!(
            send(&store, tenant, destination, original.clone()).await,
            id
        );
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        let refusing = worker(queue, tenant, destination, original.clone(), true);
        assert!(
            matches!(refusing.run_once().await.unwrap(), Outcome::DeadLettered(found) if found == id)
        );
    }
    store.migrate().await.unwrap();
    let before = selected.dead_letter(id).await.unwrap().unwrap();
    let episode = before.episode();
    let failed_at = before.failed_at();
    let code = before.code().to_owned();
    assert!(before.archived_at().is_none());
    assert_eq!(
        selected
            .request_replay_all_dead_letters_by_contract(Order::NAME, "operator", "prepare replay")
            .await
            .unwrap(),
        1
    );
    assert!(selected.replay_requested_at(id).await.unwrap().is_some());
    let preview = selected
        .dead_letters_by_code(&code, None, 10)
        .await
        .unwrap();
    assert_eq!(preview.items()[0].id(), id);
    assert!(!neighbor.archive_dead_letter(&before).await.unwrap());
    assert!(!sibling.archive_dead_letter(&before).await.unwrap());
    assert!(selected.archive_dead_letter(&before).await.unwrap());
    assert!(!selected.archive_dead_letter(&before).await.unwrap());
    assert_eq!(selected.replay_requested_at(id).await.unwrap(), None);
    assert_eq!(selected.recover_replay_once().await.unwrap(), None);
    assert!(
        selected
            .dead_letters_by_code(&code, None, 10)
            .await
            .unwrap()
            .items()
            .is_empty()
    );
    assert!(
        preview
            .replay("operator", "stale preview")
            .await
            .unwrap()
            .is_empty()
    );
    for queue in [&neighbor, &sibling] {
        assert_eq!(
            queue
                .dead_letters_by_code(&code, None, 10)
                .await
                .unwrap()
                .items()[0]
                .id(),
            id
        );
        assert!(
            queue
                .dead_letter(id)
                .await
                .unwrap()
                .unwrap()
                .archived_at()
                .is_none()
        );
    }
    let archived = selected.dead_letter(id).await.unwrap().unwrap();
    let archived_at = archived.archived_at().unwrap();
    assert_eq!(archived.episode(), episode);
    assert_eq!(archived.failed_at(), failed_at);
    assert_eq!(archived.code(), code);
    let options = pool.connect_options().as_ref().clone();
    pool.close().await;

    let pool = super::MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let selected = store.native_queue("north", "orders").unwrap();
    let archived = selected.dead_letter(id).await.unwrap().unwrap();
    assert_eq!(archived.archived_at(), Some(archived_at));
    assert_eq!(archived.id(), id);
    assert_eq!(archived.episode(), episode);
    assert_eq!(archived.failed_at(), failed_at);
    assert_eq!(archived.code(), code);
    assert_eq!(
        selected
            .received(id)
            .await
            .unwrap()
            .unwrap()
            .to_vec()
            .unwrap(),
        original_bytes
    );
    assert!(
        selected
            .dead_letters_by_code(&code, None, 10)
            .await
            .unwrap()
            .items()
            .is_empty()
    );
    assert!(
        !store
            .replay_dead_letter("north", &archived, "operator", "archived")
            .await
            .unwrap()
    );
    assert_eq!(
        selected
            .request_replay_all_dead_letters_by_contract(Order::NAME, "operator", "archived")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        selected
            .replay_all_dead_letters_by_contract(Order::NAME, "operator", "archived")
            .await
            .unwrap(),
        0
    );
    assert_eq!(selected.recover_replay_once().await.unwrap(), None);
    assert_eq!(
        selected.delivery_state(id).await.unwrap(),
        Some(State::DeadLettered)
    );
    let runner = worker(&selected, "north", "orders", original, false);
    assert!(matches!(runner.run_once().await.unwrap(), Outcome::Idle));
    println!(
        "archived episode survived reopen by UUID with exact envelope and failure; active listing, mark, recovery and replay excluded it; sibling bindings unaffected"
    );

    assert!(selected.restore_dead_letter(&archived).await.unwrap());
    assert!(!selected.restore_dead_letter(&archived).await.unwrap());
    assert!(!selected.archive_dead_letter(&before).await.unwrap());
    assert!(
        !store
            .replay_dead_letter("north", &before, "operator", "pre-archive selection")
            .await
            .unwrap()
    );
    let restored = selected.dead_letter(id).await.unwrap().unwrap();
    assert_eq!(restored.id(), id);
    assert_eq!(restored.episode(), episode);
    assert_eq!(restored.failed_at(), failed_at);
    assert_eq!(restored.code(), code);
    assert!(restored.archived_at().is_none());
    assert_eq!(
        selected
            .dead_letters_by_code(&code, None, 10)
            .await
            .unwrap()
            .items()[0]
            .id(),
        id
    );
    assert_eq!(
        selected
            .received(id)
            .await
            .unwrap()
            .unwrap()
            .to_vec()
            .unwrap(),
        original_bytes
    );
    assert_eq!(selected.replay_requested_at(id).await.unwrap(), None);
    assert_eq!(selected.recover_replay_once().await.unwrap(), None);
    assert_eq!(
        selected.delivery_state(id).await.unwrap(),
        Some(State::DeadLettered)
    );
    assert!(matches!(runner.run_once().await.unwrap(), Outcome::Idle));
    assert_eq!(quantity(&pool, "north", "orders", id).await, None);
    assert_eq!(
        selected
            .request_replay_all_dead_letters_by_contract(Order::NAME, "operator", "fresh approval")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        selected.delivery_state(id).await.unwrap(),
        Some(State::DeadLettered)
    );
    assert!(selected.replay_requested_at(id).await.unwrap().is_some());
    println!(
        "restore kept the same dead, unmarked episode without a ready job or effect; a separate authorized mark was accepted"
    );
    pool.close().await;
}

async fn reject_order(
    store: &Store,
    queue: &NativeQueue,
    tenant: &'static str,
    destination: &'static str,
    envelope: &Envelope,
) {
    let id = send(store, tenant, destination, envelope.clone()).await;
    assert_eq!(queue.admit_once().await.unwrap(), Some(id));
    let refusing = worker(queue, tenant, destination, envelope.clone(), true);
    assert_eq!(
        refusing.run_once().await.unwrap(),
        Outcome::DeadLettered(id)
    );
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn archive_and_restore_match_entire_native_failure_group() {
    const CODE: &str = "handler-rejected";
    const MATCHES: u64 = 12;

    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    create_effects(&pool).await;
    let queue = store.native_queue("north", "orders").unwrap();
    let neighbor = store.native_queue("north", "returns").unwrap();
    let sibling = store.native_queue("south", "orders").unwrap();
    for binding in [&queue, &neighbor, &sibling] {
        binding.provision().await.unwrap();
    }
    let originals: Vec<_> = (1..=MATCHES)
        .map(|id| misleading(Uuid::from_u128(u128::from(id)), 27))
        .collect();
    let marked = &originals[0];
    reject_order(&store, &queue, "north", "orders", marked).await;
    reject_order(&store, &neighbor, "north", "returns", marked).await;
    reject_order(&store, &sibling, "south", "orders", marked).await;
    for binding in [&queue, &neighbor, &sibling] {
        assert_eq!(
            binding
                .request_replay_all_dead_letters_by_contract(Order::NAME, "operator", "pending")
                .await
                .unwrap(),
            1
        );
        assert!(
            binding
                .replay_requested_at(marked.id())
                .await
                .unwrap()
                .is_some()
        );
    }
    for envelope in &originals[1..] {
        reject_order(&store, &queue, "north", "orders", envelope).await;
    }
    assert!(
        queue
            .replay_requested_at(originals[1].id())
            .await
            .unwrap()
            .is_none()
    );

    #[derive(serde::Serialize, serde::Deserialize)]
    struct Unknown(u32);
    impl WireMessage for Unknown {
        const NAME: &'static str = "fixture.mysql-archive-unknown";
        const VERSION: u32 = 1;
    }
    let unmatched = send(
        &store,
        "north",
        "orders",
        Envelope::encode(&Unknown(9)).unwrap(),
    )
    .await;
    assert_eq!(queue.admit_once().await.unwrap(), Some(unmatched));
    let runner = worker(&queue, "north", "orders", marked.clone(), false);
    assert_eq!(
        runner.run_once().await.unwrap(),
        Outcome::DeadLettered(unmatched)
    );
    assert_eq!(
        queue.dead_letter(unmatched).await.unwrap().unwrap().code(),
        "unregistered-contract"
    );
    let preview = queue.dead_letters_by_code(CODE, None, 10).await.unwrap();
    assert_eq!(preview.items().len(), 10);
    assert!(preview.next_after().is_some());
    let mut failures = Vec::new();
    for envelope in &originals {
        failures.push(queue.dead_letter(envelope.id()).await.unwrap().unwrap());
    }

    assert_eq!(
        queue
            .archive_all_dead_letters_by_code("Handler-Rejected")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        queue.restore_all_dead_letters_by_code(CODE).await.unwrap(),
        0
    );
    assert_eq!(
        queue.archive_all_dead_letters_by_code(CODE).await.unwrap(),
        MATCHES
    );
    assert_eq!(
        queue.archive_all_dead_letters_by_code(CODE).await.unwrap(),
        0
    );
    assert_eq!(queue.recover_replay_once().await.unwrap(), None);
    assert!(
        queue
            .dead_letters_by_code(CODE, None, 10)
            .await
            .unwrap()
            .items()
            .is_empty()
    );
    let options = pool.connect_options().as_ref().clone();
    pool.close().await;

    let pool = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let queue = store.native_queue("north", "orders").unwrap();
    for original in &originals {
        let id = original.id();
        let failure = queue.dead_letter(id).await.unwrap().unwrap();
        assert!(failure.archived_at().is_some());
        assert_eq!(
            queue.received(id).await.unwrap().unwrap().to_vec().unwrap(),
            original.to_vec().unwrap()
        );
        assert_eq!(queue.replay_requested_at(id).await.unwrap(), None);
    }
    assert_eq!(
        queue
            .request_replay_all_dead_letters_by_contract(Order::NAME, "operator", "archived")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        queue.restore_all_dead_letters_by_code(CODE).await.unwrap(),
        MATCHES
    );
    assert_eq!(
        queue.restore_all_dead_letters_by_code(CODE).await.unwrap(),
        0
    );
    for (original, prior) in originals.iter().zip(&failures) {
        let id = original.id();
        let failure = queue.dead_letter(id).await.unwrap().unwrap();
        assert_eq!(failure.id(), prior.id());
        assert_eq!(failure.episode(), prior.episode());
        assert_eq!(failure.failed_at(), prior.failed_at());
        assert_eq!(failure.code(), prior.code());
        assert!(failure.archived_at().is_none());
        assert_eq!(
            queue.delivery_state(id).await.unwrap(),
            Some(State::DeadLettered)
        );
        assert_eq!(queue.replay_requested_at(id).await.unwrap(), None);
        assert_eq!(
            queue.received(id).await.unwrap().unwrap().to_vec().unwrap(),
            original.to_vec().unwrap()
        );
        assert_eq!(quantity(&pool, "north", "orders", id).await, None);
    }
    assert_eq!(queue.recover_replay_once().await.unwrap(), None);
    assert!(
        !store
            .replay_dead_letter("north", &failures[0], "operator", "stale")
            .await
            .unwrap()
    );
    let idle = worker(&queue, "north", "orders", marked.clone(), false);
    assert_eq!(idle.run_once().await.unwrap(), Outcome::Idle);
    assert!(
        queue
            .dead_letter(unmatched)
            .await
            .unwrap()
            .unwrap()
            .archived_at()
            .is_none()
    );
    for (tenant, destination) in [("north", "returns"), ("south", "orders")] {
        let control = store.native_queue(tenant, destination).unwrap();
        assert!(
            control
                .dead_letter(marked.id())
                .await
                .unwrap()
                .unwrap()
                .archived_at()
                .is_none()
        );
        assert!(
            control
                .replay_requested_at(marked.id())
                .await
                .unwrap()
                .is_some()
        );
    }
    println!(
        "preview=10, archive=12, repeated archive=0, restore=12, repeated restore=0; original bytes and failure metadata kept; marked and unmarked matches restored dead/unmarked; different failure, tenant and queue unaffected"
    );
    pool.close().await;
}
