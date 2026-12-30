use super::{
    DateTime, Delivery, Envelope, Error, Order, PgPool, ScheduleChange, ScheduleChangeResult,
    ScheduledMessageQuery, Store, TimeDelta, Utc, Uuid, WireMessage, book, local, stage_order,
};

const GROUP: &str = "booking/1";

fn cancel() -> ScheduleChange<'static> {
    ScheduleChange::Cancel {
        actor: "operator",
        reason: "booking closed",
    }
}

async fn grouped(
    store: &Store,
    tenant: &str,
    envelope: &Envelope,
    deliveries: &[Delivery],
    group: &str,
) -> Vec<Uuid> {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage_scheduled_with_group("fixture", tenant, envelope, deliveries, Some(group))
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    ids
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn predecessor_bookings_keep_null_groups_and_original_identity(pool: PgPool) {
    let mut prior = sqlx::migrate!("./migrations");
    prior
        .migrations
        .to_mut()
        .retain(|m| m.version < 20261230010000);
    prior.run(&pool).await.unwrap();
    let store = Store::new(pool.clone());
    let wire = Envelope::encode(&Order(1))
        .unwrap()
        .with_header("group-id".into(), GROUP.into())
        .unwrap();
    let deliveries = [local("orders", Utc::now() + TimeDelta::days(1))];
    let ids = book(&store, "shop", &wire, &deliveries).await;
    // Pin the old byte recipe independently of replay through today's producer.
    use sha2::{Digest, Sha256};
    let mut legacy = Sha256::new();
    legacy.update(wire.to_vec().unwrap());
    legacy.update(serde_json::to_vec(&(deliveries[0].available_at, (), (), 5)).unwrap());
    legacy.update(b"\0raddle-scheduled-delivery-v1");
    let fingerprint: Vec<u8> =
        sqlx::query_scalar("SELECT fingerprint FROM raddle_jobs WHERE id=$1")
            .bind(ids[0])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(fingerprint, legacy.finalize().to_vec());
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    assert_eq!(book(&store, "shop", &wire, &deliveries).await, ids);
    let named = [wire.id()];
    let q = ScheduledMessageQuery {
        message_ids: &named,
        ..Default::default()
    };
    assert_eq!(
        store
            .scheduled_bookings("shop", &q, None)
            .await
            .unwrap()
            .items[0]
            .group_id,
        None
    );
    assert_eq!(
        store
            .change_scheduled_bookings(
                "shop",
                &ScheduledMessageQuery::default(),
                Some(GROUP),
                cancel(),
                10
            )
            .await
            .unwrap()
            .changed,
        0
    );
    assert_eq!(
        store
            .change_scheduled_bookings("shop", &q, None, cancel(), 1)
            .await
            .unwrap()
            .changed,
        1
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn group_filters_precede_paging_and_preserve_sibling_custody(pool: PgPool) {
    let store = Store::new(pool.clone());
    let due = DateTime::from_timestamp(Utc::now().timestamp() + 3600, 0).unwrap();
    let wire = Envelope::encode(&Order(1))
        .unwrap()
        .with_header("saga-id".into(), "s1".into())
        .unwrap();
    let batch = [
        local("first", due),
        local("second", due),
        local("third", due),
    ];
    let ids = grouped(&store, "shop", &wire, &batch, GROUP).await;
    grouped(&store, "other", &wire, &batch, GROUP).await;
    grouped(&store, "shop", &wire, &[local("other", due)], "Booking/1").await;
    grouped(
        &store,
        "shop",
        &Envelope::encode(&Order(2)).unwrap(),
        &[local("last", due)],
        GROUP,
    )
    .await;
    stage_order(&store, 3, local("ordinary", due)).await;
    let q = ScheduledMessageQuery {
        page: 2,
        page_size: 3,
        ..Default::default()
    };
    let page = store
        .scheduled_bookings("shop", &q, Some(GROUP))
        .await
        .unwrap();
    assert_eq!(page.total_count, 4);
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].message.destination, "last");
    assert_eq!(page.items[0].group_id.as_deref(), Some(GROUP));
    assert!(page.items[0].cancellable);
    let named = [wire.id(), wire.id()];
    let narrow = ScheduledMessageQuery {
        message_ids: &named,
        contract: Some(Order::NAME),
        saga_id: Some("s1"),
        from: Some(due),
        through: Some(due),
        page: 2,
        page_size: 1,
    };
    let page = store
        .scheduled_bookings("shop", &narrow, Some(GROUP))
        .await
        .unwrap();
    assert_eq!(page.total_count, 3);
    assert_eq!(page.items[0].message.id, ids[1]);
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM raddle_jobs WHERE id=$1 FOR UPDATE")
        .bind(ids[0])
        .fetch_one(&mut *lock)
        .await
        .unwrap();
    let later = due + TimeDelta::hours(1);
    let result = store
        .change_scheduled_bookings(
            "shop",
            &narrow,
            Some(GROUP),
            ScheduleChange::Reschedule(later),
            2,
        )
        .await
        .unwrap();
    assert_eq!(
        result,
        ScheduleChangeResult {
            changed: 1,
            unavailable: 1,
            remaining: 1,
            too_late: 0
        }
    );
    lock.rollback().await.unwrap();
    assert_eq!(grouped(&store, "shop", &wire, &batch, GROUP).await, ids);
    assert_eq!(
        store
            .change_scheduled_bookings("shop", &narrow, Some(GROUP), cancel(), 10)
            .await
            .unwrap()
            .changed,
        2
    );
    let audit: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raddle_discard_audit WHERE job_id=ANY($1) AND actor='operator'",
    )
    .bind(&ids)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(audit, 2);
    let all = ScheduledMessageQuery::default();
    let left = store
        .scheduled_bookings("shop", &all, Some(GROUP))
        .await
        .unwrap();
    assert_eq!(left.total_count, 2);
    assert_eq!(
        (left.items[1].message.id, left.items[1].message.due),
        (ids[1], later)
    );
    assert_eq!(
        store
            .scheduled_bookings("other", &all, Some(GROUP))
            .await
            .unwrap()
            .total_count,
        3
    );
    assert_eq!(
        store
            .scheduled_bookings("shop", &all, Some("Booking/1"))
            .await
            .unwrap()
            .total_count,
        1
    );
    assert_eq!(grouped(&store, "shop", &wire, &batch, GROUP).await, ids);
    let mut conflict = store.begin().await.unwrap();
    assert!(matches!(
        conflict
            .stage_scheduled_with_group("fixture", "shop", &wire, &batch, Some("different"))
            .await,
        Err(Error::IdentityConflict)
    ));
    conflict.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn group_width_due_and_expiry_boundaries_are_honest(pool: PgPool) {
    let store = Store::new(pool.clone());
    let due = Utc::now() + TimeDelta::hours(1);
    let exact = "😀".repeat(250);
    let long = format!("{exact}a");
    let mut delivery = local("orders", due);
    delivery.expires_at = Some(due + TimeDelta::hours(1));
    let wire = Envelope::encode(&Order(4)).unwrap();
    let id = grouped(&store, "shop", &wire, &[delivery], &exact).await[0];
    grouped(
        &store,
        "shop",
        &Envelope::encode(&Order(5)).unwrap(),
        &[local("orders", due)],
        &long,
    )
    .await;
    let q = ScheduledMessageQuery::default();
    let page = store.scheduled_bookings("shop", &q, None).await.unwrap();
    assert_eq!(page.items[0].group_id.as_deref(), Some(exact.as_str()));
    assert_eq!(page.items[1].group_id, None);
    assert!(
        store
            .change_scheduled_bookings("shop", &q, None, cancel(), 1)
            .await
            .is_err()
    );
    assert!(
        store
            .change_scheduled_bookings("shop", &q, Some(&exact), cancel(), 101)
            .await
            .is_err()
    );
    let result = store
        .change_scheduled_bookings(
            "shop",
            &q,
            Some(&exact),
            ScheduleChange::Reschedule(due + TimeDelta::hours(1)),
            1,
        )
        .await
        .unwrap();
    assert_eq!((result.changed, result.unavailable), (0, 1));
    sqlx::query("UPDATE raddle_jobs SET available_at=now() WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let page = store
        .scheduled_bookings("shop", &q, Some(&exact))
        .await
        .unwrap();
    assert!(!page.items[0].cancellable);
    let missing = Uuid::new_v4();
    let named = [wire.id(), missing, missing];
    let q = ScheduledMessageQuery {
        message_ids: &named,
        ..Default::default()
    };
    for change in [cancel(), ScheduleChange::Reschedule(due)] {
        let result = store
            .change_scheduled_bookings("shop", &q, Some(&exact), change, 1)
            .await
            .unwrap();
        assert_eq!(
            result,
            ScheduleChangeResult {
                too_late: 2,
                ..Default::default()
            }
        );
    }
}
