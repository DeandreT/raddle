use super::{
    DateTime, Delivery, Envelope, Error, Order, PgPool, ScheduleChange, ScheduleChangeResult,
    ScheduledMessageQuery, Store, TimeDelta, Utc, Uuid, WireMessage, book, local, stage_order,
};

const GROUP: &str = "booking/1";

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn reopened_group_changes_both_contracts_and_preserves_neighbors(pool: PgPool) {
    use super::Receipt;

    let due = DateTime::from_timestamp(Utc::now().timestamp() + 3600, 0).unwrap();
    let later = due + TimeDelta::hours(1);
    let deliveries = [local("orders", due)];
    let store = Store::new(pool.clone());
    let order = Envelope::encode(&Order(1)).unwrap();
    let receipt = Envelope::encode(&Receipt).unwrap();
    let sibling = Envelope::encode(&Order(2)).unwrap();
    let first = grouped(&store, "shop", &order, &deliveries, GROUP).await[0];
    let second = grouped(&store, "shop", &receipt, &deliveries, GROUP).await[0];
    let foreign = grouped(&store, "other", &order, &deliveries, GROUP).await[0];
    let other = grouped(&store, "shop", &sibling, &deliveries, "Booking/1").await[0];

    let options = (*pool.connect_options()).clone();
    drop(store);
    pool.close().await;
    let reopened = PgPool::connect_with(options).await.unwrap();
    let store = Store::new(reopened.clone());
    let all = ScheduledMessageQuery::default();
    for (at, change) in [(due, ScheduleChange::Reschedule(later)), (later, cancel())] {
        let page = store
            .scheduled_bookings("shop", &all, Some(GROUP))
            .await
            .unwrap();
        assert_eq!((page.total_count, page.items.len()), (2, 2));
        for (job, (id, contract)) in page
            .items
            .iter()
            .zip([(first, Order::NAME), (second, Receipt::NAME)])
        {
            assert_eq!(job.group_id.as_deref(), Some(GROUP));
            assert_eq!(
                (
                    job.message.id,
                    job.message.contract.as_str(),
                    job.message.due
                ),
                (id, contract, at)
            );
        }
        assert_eq!(
            store
                .change_scheduled_bookings("shop", &all, Some(GROUP), change, 10)
                .await
                .unwrap(),
            ScheduleChangeResult {
                changed: 2,
                ..Default::default()
            }
        );
        for (tenant, group, id) in [("other", GROUP, foreign), ("shop", "Booking/1", other)] {
            let page = store
                .scheduled_bookings(tenant, &all, Some(group))
                .await
                .unwrap();
            assert_eq!(page.total_count, 1);
            assert_eq!(
                (page.items[0].message.id, page.items[0].message.due),
                (id, due)
            );
        }
    }
    assert_eq!(
        store
            .scheduled_bookings("shop", &all, Some(GROUP))
            .await
            .unwrap()
            .total_count,
        0
    );
    reopened.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn bounded_advances_skip_bookings_already_at_the_target(pool: PgPool) {
    let store = Store::new(pool);
    let stored = DateTime::from_timestamp(Utc::now().timestamp() + 3600, 123_456_000).unwrap();
    let target = stored + TimeDelta::nanoseconds(789);
    let deliveries = [local("orders", stored + TimeDelta::hours(1))];
    let mut scope = store.begin().await.unwrap();
    let mut named = Vec::new();
    for i in 0..101 {
        let wire = Envelope::encode(&Order(i)).unwrap();
        scope
            .stage_scheduled_with_group("fixture", "shop", &wire, &deliveries, Some(GROUP))
            .await
            .unwrap();
        named.push(wire.id());
    }
    scope.commit(Utc::now()).await.unwrap();

    let all = ScheduledMessageQuery::default();
    let advance = || ScheduleChange::Reschedule(target);
    for (changed, remaining, at_target) in [(100, 1, 100), (1, 0, 101), (0, 0, 101)] {
        assert_eq!(
            store
                .change_scheduled_bookings("shop", &all, Some(GROUP), advance(), 100)
                .await
                .unwrap(),
            ScheduleChangeResult {
                changed,
                remaining,
                ..Default::default()
            }
        );
        let at = ScheduledMessageQuery {
            from: Some(stored),
            through: Some(stored),
            ..Default::default()
        };
        assert_eq!(
            store
                .scheduled_bookings("shop", &at, Some(GROUP))
                .await
                .unwrap()
                .total_count,
            at_target
        );
    }

    let extra = Envelope::encode(&Order(101)).unwrap();
    grouped(&store, "shop", &extra, &deliveries, GROUP).await;
    let missing = Uuid::new_v4();
    let ids = [named[0], extra.id(), missing, missing];
    let mixed = ScheduledMessageQuery {
        message_ids: &ids,
        ..Default::default()
    };
    for changed in [1, 0] {
        assert_eq!(
            store
                .change_scheduled_bookings("shop", &mixed, Some(GROUP), advance(), 1)
                .await
                .unwrap(),
            ScheduleChangeResult {
                changed,
                too_late: 1,
                ..Default::default()
            }
        );
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn promotion_fences_stale_group_changes_during_execution(pool: PgPool) {
    use super::{DeliveryKind, Duration, JobStatus};
    use sqlx::postgres::PgPoolOptions;
    use std::sync::Mutex;
    use tokio::sync::oneshot;

    let store = Store::new(pool.clone());
    sqlx::query("CREATE TABLE promotion_effects(job_id uuid PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let due = DateTime::from_timestamp(Utc::now().timestamp() + 600, 0).unwrap();
    let later = due + TimeDelta::hours(1);
    for change in [cancel(), ScheduleChange::Reschedule(later)] {
        let wire = Envelope::encode(&Order(7)).unwrap();
        let id = grouped(&store, "shop", &wire, &[local("race", due)], GROUP).await[0];
        // The lazy pool opens its first connection for the selection. Pause
        // its first reuse, after the read commits and before the mutation.
        let (selected, selection) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        let gate = Mutex::new(Some((selected, resumed)));
        let management = PgPoolOptions::new()
            .max_connections(1)
            .before_acquire(move |_, _| {
                let handoff = gate.lock().unwrap().take();
                Box::pin(async move {
                    if let Some((selected, resumed)) = handoff {
                        selected.send(()).unwrap();
                        resumed.await.unwrap();
                    }
                    Ok(true)
                })
            })
            .connect_lazy_with((*pool.connect_options()).clone());
        let manager = Store::new(management.clone());
        let query = ScheduledMessageQuery::default();
        let change = manager.change_scheduled_bookings("shop", &query, Some(GROUP), change, 1);
        let promote = async {
            selection.await.unwrap();
            // Advance only the public claim clock to the exact due instant.
            // Management still sees a future row, so time alone cannot fence it.
            let claims = store
                .claim_for(DeliveryKind::Local, "race", 1, Duration::from_secs(30), due)
                .await
                .unwrap();
            assert_eq!(claims.len(), 1);
            assert_eq!(claims[0].id(), id);
            let mut execution = store.execution(&claims[0], due).await.unwrap();
            sqlx::query("INSERT INTO promotion_effects VALUES ($1)")
                .bind(id)
                .execute(execution.connection())
                .await
                .unwrap();
            resume.send(()).unwrap();
            execution
        };
        // Keep the execution transaction and its lock alive through the result.
        let (result, execution) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(change, promote)
        })
        .await
        .unwrap();
        assert_eq!(
            result.unwrap(),
            ScheduleChangeResult {
                unavailable: 1,
                ..Default::default()
            }
        );
        execution.commit(due).await.unwrap();
        management.close().await;
        let job = store.inspect("shop", id).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Completed, 1));
        let custody: (DateTime<Utc>, i64, i64) = sqlx::query_as(
            "SELECT available_at, (SELECT count(*) FROM promotion_effects WHERE job_id=$1),
             (SELECT count(*) FROM raddle_discard_audit WHERE job_id=$1)
             FROM raddle_jobs WHERE id=$1 AND tenant='shop' AND scheduled_group=$2",
        )
        .bind(id)
        .bind(GROUP)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(custody, (due, 1, 0));
        assert!(
            store
                .claim_for(
                    DeliveryKind::Local,
                    "race",
                    1,
                    Duration::from_secs(30),
                    later
                )
                .await
                .unwrap()
                .is_empty()
        );
    }
}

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
