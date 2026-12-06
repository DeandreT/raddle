use chrono::{TimeDelta, Utc};

use super::{Outcome, Store, Uuid, create_effects, database, misleading, quantity, send, worker};

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn replay_history_survives_repeat_failure_and_expires_independently() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    create_effects(&pool).await;
    let original = misleading(Uuid::new_v4(), 9);
    let id = original.id();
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
                    .replay_dead_letter(&failed, "operator", "reviewed")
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
