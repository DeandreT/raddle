use raddle_sqlite::{Error, ScheduleChangeResult};

use super::{
    DateTime, Delivery, DeliveryKind, Envelope, ScheduleChange, ScheduleFilter, Store, TimeDelta,
    Timeout, Utc, Uuid, WireMessage,
};

async fn grouped(
    store: &Store,
    tenant: &str,
    wire: &Envelope,
    deliveries: &[Delivery],
    group: &str,
) -> Vec<Uuid> {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage_scheduled_with_group("application", tenant, wire, deliveries, Some(group))
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    ids
}

#[tokio::test]
async fn group_intersection_precedes_cursor_and_changes_keep_the_binding() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("groups.db");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let due = DateTime::from_timestamp(Utc::now().timestamp() + 3600, 0).unwrap();
    let deliveries = [
        Delivery::new(DeliveryKind::Local, "orders", due),
        Delivery::new(DeliveryKind::Local, "returns", due),
        Delivery::new(DeliveryKind::Remote, "orders", due),
    ];
    let mut wires = Vec::new();
    let mut expected = Vec::new();
    for i in 0..7 {
        let wire = Envelope::encode(&Timeout(i))
            .unwrap()
            .with_header("saga-id".into(), if i == 6 { "s2" } else { "s1" }.into())
            .unwrap();
        let group = if i % 2 == 0 { "booking/1" } else { "Booking/1" };
        let ids = grouped(&store, "north", &wire, &deliveries, group).await;
        if i % 2 == 0 {
            expected.push(ids[0]);
        }
        wires.push(wire);
    }
    grouped(&store, "south", &wires[0], &deliveries, "booking/1").await;
    store.close().await;
    let store = Store::open(path).await.unwrap();
    let schedule = store
        .schedule("north", "orders", DeliveryKind::Local)
        .unwrap();
    let filter = ScheduleFilter {
        group_id: Some("booking/1"),
        ..Default::default()
    };
    let page = schedule.page_matching(&filter, None, 3).await.unwrap();
    assert_eq!(page.total, 4);
    assert_eq!(
        page.jobs.iter().map(|job| job.id()).collect::<Vec<_>>(),
        expected[..3]
    );
    assert!(
        page.jobs
            .iter()
            .all(|job| job.group_id() == Some("booking/1") && job.cancellable())
    );
    let last = schedule.page_matching(&filter, page.next, 3).await.unwrap();
    assert_eq!(
        (last.total, last.jobs.len(), last.jobs[0].id()),
        (4, 1, expected[3])
    );
    let ids = [wires[0].id(), wires[1].id(), wires[2].id(), wires[6].id()];
    let narrow = ScheduleFilter {
        group_id: Some("booking/1"),
        contract: Some(Timeout::NAME),
        saga_id: Some("s1"),
        message_ids: &ids,
        from: Some(due),
        through: Some(due),
    };
    assert_eq!(
        schedule
            .page_matching(&narrow, None, 1)
            .await
            .unwrap()
            .total,
        2
    );
    let later = due + TimeDelta::hours(1);
    let change = schedule
        .change_matching(&narrow, ScheduleChange::Reschedule(later), 1)
        .await
        .unwrap();
    assert_eq!(
        change,
        ScheduleChangeResult {
            changed: 1,
            remaining: 1,
            too_late: 2,
            unavailable: 0
        }
    );
    assert_eq!(
        grouped(&store, "north", &wires[0], &deliveries, "booking/1").await[0],
        expected[0]
    );
    let mut scope = store.begin().await.unwrap();
    assert!(matches!(
        scope
            .stage_scheduled_with_group(
                "application",
                "north",
                &wires[0],
                &deliveries,
                Some("other")
            )
            .await,
        Err(Error::IdentityConflict)
    ));
    scope.rollback().await.unwrap();
    assert_eq!(
        schedule
            .change_matching(&narrow, ScheduleChange::Cancel, 10)
            .await
            .unwrap()
            .changed,
        1
    );
    let left = schedule.page_matching(&filter, None, 10).await.unwrap();
    assert_eq!(left.total, 3);
    assert_eq!(left.jobs[2].due_at().unwrap(), later);
    assert_ne!(
        grouped(&store, "north", &wires[2], &deliveries, "booking/1").await[0],
        expected[1]
    );
    for (tenant, dest, kind, count) in [
        ("north", "returns", DeliveryKind::Local, 4),
        ("north", "orders", DeliveryKind::Remote, 4),
        ("south", "orders", DeliveryKind::Local, 1),
    ] {
        let other = store.schedule(tenant, dest, kind).unwrap();
        assert_eq!(
            other.page_matching(&filter, None, 10).await.unwrap().total,
            count
        );
    }
    store.close().await;
}

#[tokio::test]
async fn due_rows_do_not_consume_the_change_limit_or_lose_custody() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("limits.db")).await.unwrap();
    store.migrate().await.unwrap();
    let due = Utc::now() + TimeDelta::hours(1);
    let expiry = due + TimeDelta::hours(1);
    let exact = "😀".repeat(250);
    let long = format!("{exact}x");
    let mut delivery = Delivery::new(DeliveryKind::Local, "orders", due);
    delivery.expires_at = Some(expiry);
    let mut ids = Vec::new();
    for (i, group) in [&exact, &exact, &long].into_iter().enumerate() {
        let wire = Envelope::encode(&Timeout(i as u32)).unwrap();
        ids.push(
            grouped(
                &store,
                "north",
                &wire,
                std::slice::from_ref(&delivery),
                group,
            )
            .await[0],
        );
    }
    let schedule = store
        .schedule("north", "orders", DeliveryKind::Local)
        .unwrap();
    let all = ScheduleFilter::default();
    let page = schedule.page_matching(&all, None, 10).await.unwrap();
    assert_eq!(page.jobs[0].group_id(), Some(exact.as_str()));
    assert_eq!(page.jobs[2].group_id(), None);
    assert!(
        schedule
            .change_matching(&all, ScheduleChange::Cancel, 1)
            .await
            .is_err()
    );
    let filter = ScheduleFilter {
        group_id: Some(&exact),
        ..Default::default()
    };
    assert!(
        schedule
            .change_matching(&filter, ScheduleChange::Cancel, 0)
            .await
            .is_err()
    );
    assert!(schedule.reschedule(ids[0], Utc::now()).await.unwrap());
    let page = schedule.page_matching(&filter, None, 10).await.unwrap();
    assert!(!page.jobs[0].cancellable());
    let result = schedule
        .change_matching(&filter, ScheduleChange::Reschedule(expiry), 1)
        .await
        .unwrap();
    assert_eq!(
        result,
        ScheduleChangeResult {
            changed: 0,
            remaining: 0,
            unavailable: 1,
            too_late: 1
        }
    );
    let (first, second) = tokio::join!(
        schedule.change_matching(&filter, ScheduleChange::Cancel, 1),
        schedule.change_matching(&filter, ScheduleChange::Cancel, 1)
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_eq!(first.changed + second.changed, 1);
    assert_eq!((first.too_late, second.too_late), (1, 1));
    let retained = schedule.page_matching(&filter, None, 10).await.unwrap();
    assert_eq!((retained.total, retained.jobs[0].id()), (1, ids[0]));
    store.close().await;
}
