use chrono::{TimeDelta, Utc};
use raddle::wire::WireMessage;
use raddle_mysql::durable::{ArchiveFilter, DeadLetterFilter};

use super::{Order, Outcome, Store, Uuid, create_effects, database, misleading, send, worker};

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn query_and_replay_compose_headers_time_pages_and_exact_tenant() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    create_effects(&pool).await;
    let queue = store.native_queue("north", "orders").unwrap();
    let sibling = store.native_queue("south", "orders").unwrap();
    queue.provision().await.unwrap();
    sibling.provision().await.unwrap();
    let mut matched = Vec::new();
    for step in 1..=24 {
        let id = Uuid::from_u128(step);
        let group = if step % 2 == 0 { "nightly" } else { "hourly" };
        let message = misleading(id, 10)
            .with_header("schedule".into(), group.into())
            .unwrap();
        send(&store, "north", "orders", message.clone()).await;
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        let refusing = worker(&queue, "north", "orders", message.clone(), true);
        assert_eq!(
            refusing.run_once().await.unwrap(),
            Outcome::DeadLettered(id)
        );
        if step % 2 == 0 {
            matched.push(id);
        }
        if step == 2 {
            send(&store, "south", "orders", message.clone()).await;
            assert_eq!(sibling.admit_once().await.unwrap(), Some(id));
            let refusing = worker(&sibling, "south", "orders", message, true);
            assert_eq!(
                refusing.run_once().await.unwrap(),
                Outcome::DeadLettered(id)
            );
        }
    }
    let mut filter = DeadLetterFilter {
        contract: Some(Order::NAME.into()),
        code: Some("handler-rejected".into()),
        failed_from: Some(Utc::now() - TimeDelta::minutes(10)),
        failed_until: Some(Utc::now() + TimeDelta::minutes(1)),
        headers: [("schedule".into(), "nightly".into())].into(),
        ..Default::default()
    };
    let first = queue.query_dead_letters(&filter, None, 5).await.unwrap();
    let second = queue
        .query_dead_letters(&filter, first.next_after, 8)
        .await
        .unwrap();
    assert_eq!((first.total, first.items.len()), (12, 5));
    assert_eq!((second.total, second.items.len()), (12, 7));
    assert!(second.next_after.is_none());
    let ids: Vec<_> = first
        .items
        .iter()
        .chain(&second.items)
        .map(|failure| failure.id())
        .collect();
    assert_eq!(ids, matched);
    let groups = queue.summarize_dead_letters(&filter).await.unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(
        (
            groups[0].contract.as_deref(),
            groups[0].code.as_str(),
            groups[0].count
        ),
        (Some(Order::NAME), "handler-rejected", 12)
    );
    assert_eq!(
        queue
            .request_replay_matching(&filter, "reviewer", "scheduled replay")
            .await
            .unwrap(),
        12
    );
    filter.replayable = Some(true);
    assert_eq!(
        queue
            .query_dead_letters(&filter, None, 1)
            .await
            .unwrap()
            .total,
        12
    );
    assert_eq!(
        sibling
            .query_dead_letters(&filter, None, 1)
            .await
            .unwrap()
            .total,
        0
    );
    filter.ids = Some(vec![matched[0], Uuid::from_u128(3)]);
    assert_eq!(
        queue
            .query_dead_letters(&filter, None, 5)
            .await
            .unwrap()
            .total,
        1
    );
    assert_eq!(
        queue
            .request_replay_matching(&filter, "reviewer", "repeat")
            .await
            .unwrap(),
        0
    );
    assert_eq!(queue.recover_replay_once().await.unwrap(), Some(matched[0]));
    assert_eq!(
        queue.replay_history(matched[0], 0, 5).await.unwrap()[0].reason,
        "scheduled replay"
    );
    let leftover = queue.dead_letter(matched[1]).await.unwrap().unwrap();
    assert!(queue.archive_dead_letter(&leftover).await.unwrap());
    filter.ids = None;
    filter.replayable = Some(false);
    filter.archive = ArchiveFilter::Archived;
    assert_eq!(
        queue
            .query_dead_letters(&filter, None, 10)
            .await
            .unwrap()
            .total,
        1
    );
    filter.headers.insert("region".into(), "outside".into());
    assert_eq!(
        queue
            .query_dead_letters(&filter, None, 10)
            .await
            .unwrap()
            .total,
        0
    );
}
