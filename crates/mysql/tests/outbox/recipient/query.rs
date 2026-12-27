use chrono::{TimeDelta, Utc};
use raddle::{
    SubscriptionName,
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_mysql::durable::{
    ArchiveFilter, DeadLetterFilter, Diagnostic, DiagnosticText, FailureGroup, HandlerFailure,
    Worker,
};

use super::{
    Order, Outcome, Store, Uuid, WAIT, create_effects, database, misleading, send, worker,
};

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

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn diagnostic_groups_are_persisted_and_legacy_delivery_time_remains_selectable() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let queue = store.native_queue("north", "orders").unwrap();
    queue.provision().await.unwrap();
    let mut rejecting = Worker::for_native_queue(&queue, WAIT).unwrap();
    rejecting
        .handle::<Order, _>(Codecs::default(), |order, _| {
            Box::pin(async move {
                let diagnostic = Diagnostic::new(
                    SubscriptionName::try_new("inventory").unwrap(),
                    SubscriptionName::try_new(if order.0 < 3 { "reserve" } else { "confirm" })
                        .unwrap(),
                    Some(format!("stock {}%", order.0)),
                )
                .unwrap();
                Err(HandlerFailure::RejectWithDiagnostic(diagnostic))
            })
        })
        .unwrap();
    let mut ids = Vec::new();
    for index in 1..=3 {
        let envelope = misleading(Uuid::new_v4(), index);
        let id = send(&store, "north", "orders", envelope).await;
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        assert_eq!(
            rejecting.run_once().await.unwrap(),
            Outcome::DeadLettered(id)
        );
        ids.push(id);
    }

    let legacy_id = Uuid::new_v4();
    let discarded_legacy_id = Uuid::new_v4();
    let sent = Utc::now() - TimeDelta::days(10);
    for id in [legacy_id, discarded_legacy_id] {
        let legacy = Envelope::with_identity(id, sent, &Order(0)).unwrap();
        sqlx::query(
            "INSERT INTO raddle_mysql_native_queue_items
             (tenant,destination,envelope_id,envelope,work_state,failure_episode,failure_code,diagnostic_category)
             VALUES ('north','orders',?,?,'dead',1,'handler-rejected','legacy-type')",
        )
        .bind(id)
        .bind(legacy.to_vec().unwrap())
        .execute(&pool)
        .await
        .unwrap();
    }
    let reopened = Store::new(pool).native_queue("north", "orders").unwrap();
    let mut filter = DeadLetterFilter {
        contract: Some(Order::NAME.into()),
        ..Default::default()
    };
    let summary = reopened.summarize_dead_letters(&filter).await.unwrap();
    assert_eq!(summary.len(), 3);
    let grouped = summary
        .iter()
        .find(|group| group.count == 2 && matches!(group.group, FailureGroup::Fingerprint(_)))
        .unwrap();
    assert_eq!(grouped.destination, "orders");
    assert_eq!(grouped.contract.as_deref(), Some(Order::NAME));
    assert!(matches!(grouped.group, FailureGroup::Fingerprint(_)));
    assert!(
        summary
            .iter()
            .any(|row| row.group == FailureGroup::Category("legacy-type".into()))
    );
    filter.group = Some(grouped.group.clone());
    filter.diagnostic = Some(DiagnosticText::Contains("%".into()));
    assert_eq!(
        reopened
            .query_dead_letters(&filter, None, 10)
            .await
            .unwrap()
            .total,
        2
    );
    filter.diagnostic = Some(DiagnosticText::Exact("stock 1%".into()));
    assert_eq!(
        reopened
            .query_dead_letters(&filter, None, 10)
            .await
            .unwrap()
            .items[0]
            .id(),
        ids[0]
    );
    assert_eq!(
        reopened
            .request_replay_matching(&filter, "operator", "approved")
            .await
            .unwrap(),
        1
    );
    filter.diagnostic = Some(DiagnosticText::Contains("STOCK".into()));
    assert_eq!(reopened.discard_dead_letters(&filter).await.unwrap(), 0);
    filter.diagnostic = Some(DiagnosticText::Contains("%".into()));
    filter.replayable = Some(false);
    assert_eq!(reopened.discard_dead_letters(&filter).await.unwrap(), 1);
    assert_eq!(reopened.recover_replay_once().await.unwrap(), Some(ids[0]));
    assert!(reopened.dead_letter(ids[2]).await.unwrap().is_some());

    let mut legacy_filter = DeadLetterFilter {
        ids: Some(vec![legacy_id]),
        group: Some(FailureGroup::Category("legacy-type".into())),
        failed_from: Some(sent - TimeDelta::seconds(1)),
        failed_until: Some(sent + TimeDelta::seconds(1)),
        ..Default::default()
    };
    let page = reopened
        .query_dead_letters(&legacy_filter, None, 10)
        .await
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].failed_at(), sent);
    assert_eq!(
        reopened
            .request_replay_matching(&legacy_filter, "operator", "legacy")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        reopened.recover_replay_once().await.unwrap(),
        Some(legacy_id)
    );
    legacy_filter.ids = None;
    assert_eq!(
        reopened.discard_dead_letters(&legacy_filter).await.unwrap(),
        1
    );
    assert!(
        reopened
            .dead_letter(discarded_legacy_id)
            .await
            .unwrap()
            .is_none()
    );
    let audit = reopened.replay_history(legacy_id, 0, 1).await.unwrap();
    assert_eq!(
        audit[0].failed_at.timestamp_micros(),
        sent.timestamp_micros()
    );
}
