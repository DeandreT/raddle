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
async fn reopened_group_changes_both_contracts_and_preserves_neighbors() {
    use super::Notification;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("contracts.db");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let due = DateTime::from_timestamp(Utc::now().timestamp() + 3600, 0).unwrap();
    let later = due + TimeDelta::hours(1);
    let deliveries = [Delivery::new(DeliveryKind::Local, "orders", due)];
    let timeout = Envelope::encode(&Timeout(1)).unwrap();
    let notification = Envelope::encode(&Notification(1)).unwrap();
    let sibling = Envelope::encode(&Timeout(2)).unwrap();
    let group = "booking/1";
    let first = grouped(&store, "north", &timeout, &deliveries, group).await[0];
    let second = grouped(&store, "north", &notification, &deliveries, group).await[0];
    let foreign = grouped(&store, "south", &timeout, &deliveries, group).await[0];
    let other = grouped(&store, "north", &sibling, &deliveries, "Booking/1").await[0];
    store.close().await;

    let store = Store::open(&path).await.unwrap();
    let schedule = store
        .schedule("north", "orders", DeliveryKind::Local)
        .unwrap();
    let filter = ScheduleFilter {
        group_id: Some(group),
        ..Default::default()
    };
    for (at, change) in [
        (due, ScheduleChange::Reschedule(later)),
        (later, ScheduleChange::Cancel),
    ] {
        let page = schedule.page_matching(&filter, None, 10).await.unwrap();
        assert_eq!((page.total, page.jobs.len()), (2, 2));
        for (job, (id, contract)) in page
            .jobs
            .iter()
            .zip([(first, Timeout::NAME), (second, Notification::NAME)])
        {
            assert_eq!(job.group_id(), Some(group));
            assert_eq!(
                (job.id(), job.contract.as_str(), job.due_at().unwrap()),
                (id, contract, at)
            );
        }
        assert_eq!(
            schedule.change_matching(&filter, change, 10).await.unwrap(),
            ScheduleChangeResult {
                changed: 2,
                ..Default::default()
            }
        );
        for (tenant, key, id) in [("south", group, foreign), ("north", "Booking/1", other)] {
            let neighbor = store
                .schedule(tenant, "orders", DeliveryKind::Local)
                .unwrap();
            let exact = ScheduleFilter {
                group_id: Some(key),
                ..Default::default()
            };
            let page = neighbor.page_matching(&exact, None, 10).await.unwrap();
            assert_eq!(page.total, 1);
            assert_eq!(
                (page.jobs[0].id(), page.jobs[0].due_at().unwrap()),
                (id, due)
            );
        }
    }
    assert_eq!(
        schedule
            .page_matching(&filter, None, 10)
            .await
            .unwrap()
            .total,
        0
    );
    store.close().await;
}

#[tokio::test]
async fn bounded_advances_skip_bookings_already_at_the_target() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("advance.db")).await.unwrap();
    store.migrate().await.unwrap();
    let stored = DateTime::from_timestamp(Utc::now().timestamp() + 3600, 123_000_000).unwrap();
    let target = stored + TimeDelta::nanoseconds(456_789);
    let deliveries = [Delivery::new(
        DeliveryKind::Local,
        "orders",
        stored + TimeDelta::hours(1),
    )];
    let mut scope = store.begin().await.unwrap();
    let mut named = Vec::new();
    for i in 0..101 {
        let wire = Envelope::encode(&Timeout(i)).unwrap();
        scope
            .stage_scheduled_with_group(
                "application",
                "north",
                &wire,
                &deliveries,
                Some("booking/1"),
            )
            .await
            .unwrap();
        named.push(wire.id());
    }
    scope.commit(Utc::now()).await.unwrap();

    let schedule = store
        .schedule("north", "orders", DeliveryKind::Local)
        .unwrap();
    let all = ScheduleFilter {
        group_id: Some("booking/1"),
        ..Default::default()
    };
    let advance = || ScheduleChange::Reschedule(target);
    for (changed, remaining, at_target) in [(100, 1, 100), (1, 0, 101), (0, 0, 101)] {
        assert_eq!(
            schedule
                .change_matching(&all, advance(), 100)
                .await
                .unwrap(),
            ScheduleChangeResult {
                changed,
                remaining,
                ..Default::default()
            }
        );
        let at = ScheduleFilter {
            group_id: all.group_id,
            from: Some(stored),
            through: Some(stored),
            ..Default::default()
        };
        assert_eq!(
            schedule.page_matching(&at, None, 1).await.unwrap().total,
            at_target
        );
    }

    let extra = Envelope::encode(&Timeout(101)).unwrap();
    grouped(&store, "north", &extra, &deliveries, "booking/1").await;
    let missing = Uuid::new_v4();
    let ids = [named[0], extra.id(), missing, missing];
    let mixed = ScheduleFilter {
        message_ids: &ids,
        ..all
    };
    for changed in [1, 0] {
        assert_eq!(
            schedule
                .change_matching(&mixed, advance(), 1)
                .await
                .unwrap(),
            ScheduleChangeResult {
                changed,
                too_late: 1,
                ..Default::default()
            }
        );
    }
    store.close().await;
}

#[tokio::test]
async fn promotion_fences_group_cancellation_and_rescheduling() {
    use super::{Duration, SqliteConnectOptions};
    use sqlx::sqlite::{SqliteOperation, SqlitePoolOptions};

    let due = DateTime::from_timestamp(Utc::now().timestamp() + 3600, 0).unwrap();
    let later = due + TimeDelta::hours(1);
    for target in [None, Some(later)] {
        let change = || target.map_or(ScheduleChange::Cancel, ScheduleChange::Reschedule);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("promotion.db");
        let store = Store::open(&path).await.unwrap();
        store.migrate().await.unwrap();
        let wire = Envelope::encode(&Timeout(42)).unwrap();
        let delivery = Delivery::new(DeliveryKind::Local, "orders", due);
        let id = grouped(&store, "north", &wire, &[delivery], "booking/1").await[0];
        let manager = Store::new(
            SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(
                    SqliteConnectOptions::new()
                        .filename(&path)
                        .busy_timeout(Duration::ZERO),
                )
                .await
                .unwrap(),
        );
        let schedule = manager
            .schedule("north", "orders", DeliveryKind::Local)
            .unwrap();
        let named = [wire.id()];
        let filter = ScheduleFilter {
            group_id: Some("booking/1"),
            message_ids: &named,
            ..Default::default()
        };
        let preview = schedule.page_matching(&filter, None, 1).await.unwrap();
        assert_eq!(preview.jobs[0].id(), id);
        assert!(preview.jobs[0].cancellable());

        // Store::open uses one connection. Pause its SQLite worker inside
        // the first claim UPDATE, before the new generation can commit.
        let mut setup = store.begin().await.unwrap();
        sqlx::query("CREATE TABLE effects(job_id TEXT NOT NULL)")
            .execute(setup.connection())
            .await
            .unwrap();
        let (entered, updating) = tokio::sync::oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let mut gate = Some((entered, resume));
        setup
            .connection()
            .lock_handle()
            .await
            .unwrap()
            .set_update_hook(move |event| {
                if event.table == "raddle_jobs"
                    && event.operation == SqliteOperation::Update
                    && let Some((entered, resume)) = gate.take()
                {
                    let _ = entered.send(());
                    let _ = resume.recv_timeout(Duration::from_secs(10));
                }
            });
        setup.commit(Utc::now()).await.unwrap();
        // Only the claim clock advances. Wall time still permits both changes.
        let lease = Duration::from_secs(30);
        let promote = store.claim_for(DeliveryKind::Local, "orders", 1, lease, due);
        let contend = async {
            updating.await.unwrap();
            let result = schedule.change_matching(&filter, change(), 1).await;
            release.send(()).unwrap();
            assert!(
                matches!(result, Err(Error::Database(sqlx::Error::Database(ref db)))
                if db.code().as_deref() == Some("5"))
            ); // SQLITE_BUSY
        };
        let (claims, ()) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(promote, contend)
        })
        .await
        .unwrap();
        let claims = claims.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].id().unwrap(), id);
        assert!(claims[0].promoted_schedule());
        // A fresh operation using the stale preview must report lost custody.
        assert_eq!(
            schedule
                .change_matching(&filter, change(), 1)
                .await
                .unwrap(),
            ScheduleChangeResult {
                too_late: 1,
                ..Default::default()
            }
        );
        let mut execution = store.execution(&claims[0], due).await.unwrap();
        sqlx::query("INSERT INTO effects VALUES (?)")
            .bind(id.to_string())
            .execute(execution.connection())
            .await
            .unwrap();
        execution.commit(due).await.unwrap();
        manager.close().await;
        store.close().await;

        let reopened = Store::open(&path).await.unwrap();
        assert!(
            reopened
                .claim_for(DeliveryKind::Local, "orders", 1, lease, later)
                .await
                .unwrap()
                .is_empty()
        );
        let mut read = reopened.begin().await.unwrap();
        let row: (String, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT status, attempts, generation, available_at,
                    (SELECT count(*) FROM effects WHERE job_id=j.id)
             FROM raddle_jobs j WHERE id=? AND tenant='north' AND scheduled_group='booking/1'",
        )
        .bind(id.to_string())
        .fetch_one(read.connection())
        .await
        .unwrap();
        assert_eq!(row, ("completed".into(), 1, 1, due.timestamp_millis(), 1));
        read.rollback().await.unwrap();
        reopened.close().await;
    }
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
