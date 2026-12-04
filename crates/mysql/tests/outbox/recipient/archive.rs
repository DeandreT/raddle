use std::borrow::Cow;

use raddle::wire::WireMessage;
use sqlx::migrate::Migrator;

use super::{
    Order, Outcome, State, Store, Uuid, create_effects, database, misleading, quantity, send,
    worker,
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
