use super::*;
use raddle_postgres::{
    CronExecutionPath,
    cluster::{AgentSpec, Cluster, ClusterOptions},
};

fn final_date() -> DateTime<Utc> {
    "5000-12-31T23:59:59Z".parse().unwrap()
}

fn yearly(key: &ScheduleKey) -> RecurringSchedule {
    let due = final_date();
    RecurringSchedule::cron(
        key.clone(),
        due - TimeDelta::seconds(1),
        CronSchedule::new("59 59 23 31 DEC *", None).unwrap(),
        &Tick(7),
        &[Delivery::new(DeliveryKind::Local, "ticks", due)],
    )
    .unwrap()
    .with_occurrence_attribution()
    .unwrap()
}

#[test]
fn registration_still_requires_a_real_future_occurrence() {
    for (expression, after) in [("0 0 30 FEB *", now()), ("@yearly", final_date())] {
        assert!(matches!(
            RecurringSchedule::cron(
                key("tenant", "yearly"),
                after,
                CronSchedule::new(expression, None).unwrap(),
                &Tick(7),
                &[Delivery::new(DeliveryKind::Local, "ticks", after)],
            ),
            Err(Error::Invalid("no next recurring cron occurrence"))
        ));
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn final_cron_delivery_leaves_only_manual_work_and_survives_resume(pool: PgPool) {
    let store = Store::new(pool.clone());
    let scheduler = RecurringScheduler::new(store.clone());
    let due = final_date();
    let key = key("tenant", "yearly");
    let definition = yearly(&key);
    register(&store, &definition).await;
    let page = scheduler
        .run_at(1, 1, due + TimeDelta::seconds(1))
        .await
        .unwrap();
    assert_eq!(page.occurrences, 1);
    assert!(page.failures.is_empty());
    let original = envelopes(&pool).await.pop().unwrap();
    assert_eq!(original.created_at(), due);
    register(&store, &definition).await;
    assert_eq!(scheduler.run_at(1, 1, due).await.unwrap().schedules, 0);
    let mut scope = store.begin().await.unwrap();
    assert!(scope.trigger_recurring(&key).await.unwrap());
    assert!(!scope.trigger_recurring(&key).await.unwrap());
    assert!(scope.pause_recurring(&key).await.unwrap());
    scope.commit(due).await.unwrap();
    let requested: (DateTime<Utc>, Uuid) =
        sqlx::query_as("SELECT trigger_requested_at,trigger_id FROM raddle_recurring")
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut scope = store.begin().await.unwrap();
    assert!(matches!(
        scope.trigger_recurring(&key).await,
        Err(Error::SchedulePaused)
    ));
    scope.rollback().await.unwrap();
    assert_eq!(scheduler.run_at(1, 1, due).await.unwrap().schedules, 0);
    let mut scope = store.begin().await.unwrap();
    assert!(scope.resume_recurring_at(&key, now()).await.unwrap());
    scope.commit(due).await.unwrap();
    let state = store.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(state.next_due, None);
    assert_eq!(state.trigger_requested_at, Some(requested.0));
    assert!(!state.cancelled);
    assert_eq!(scheduler.run_at(1, 1, due).await.unwrap().occurrences, 1);
    let jobs = envelopes(&pool).await;
    assert_eq!(jobs.len(), 2);
    assert_eq!((jobs[0].created_at(), jobs[0].id()), requested);
    assert_eq!(jobs[1].id(), original.id());
    assert_eq!(scheduler.run_at(1, 1, due).await.unwrap().schedules, 0);
    assert_eq!(
        store.recurring_state(&key).await.unwrap().unwrap().next_due,
        None
    );

    let mut scope = store.begin().await.unwrap();
    assert!(scope.cancel_recurring(&key).await.unwrap());
    scope.commit(due).await.unwrap();
    let mut scope = store.begin().await.unwrap();
    assert!(matches!(
        scope.trigger_recurring(&key).await,
        Err(Error::ScheduleCancelled)
    ));
    scope.rollback().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    assert!(scope.update_recurring(&definition).await.unwrap());
    scope.commit(due).await.unwrap();
    assert_eq!(
        store.recurring_state(&key).await.unwrap().unwrap().next_due,
        Some(due)
    );
    assert_eq!(scheduler.run_at(1, 1, due).await.unwrap().occurrences, 1);
    let jobs = envelopes(&pool).await;
    assert_eq!(jobs.len(), 3);
    assert_ne!(jobs[1].id(), jobs[2].id());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn final_bookings_preserve_identity_and_repairs_without_timer_adoption(pool: PgPool) {
    let store = Store::new(pool.clone());
    let scheduler = RecurringScheduler::new(store.clone());
    let due = final_date();
    let options = ClusterOptions::new(
        "terminal",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new("timer", "worker").unwrap(),
        ],
    )
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let member = cluster.register("serving", &["worker"]).await.unwrap();
    let lease = cluster.acquire(&member, "timer").await.unwrap().unwrap();
    for name in ["booked", "repair", "late"] {
        let key = key("tenant", name);
        let definition = yearly(&key).prescheduled().unwrap();
        register(&store, &definition).await;
        let mut scope = store.begin().await.unwrap();
        let expected = scope
            .recurring_timer_envelope(&key, due)
            .await
            .unwrap()
            .id();
        scope.rollback().await.unwrap();
        if name != "late" {
            assert_eq!(
                scheduler
                    .run_at(1, 1, due - TimeDelta::seconds(1))
                    .await
                    .unwrap()
                    .occurrences,
                1
            );
        }
        if name == "booked" {
            assert_eq!(
                store
                    .claim(DeliveryKind::Local, 1, Duration::from_secs(30), due)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }
        if name == "repair" {
            let mut scope = store.begin().await.unwrap();
            assert_eq!(
                scope
                    .cancel_pending_recurring_occurrence(&key)
                    .await
                    .unwrap(),
                1
            );
            scope.commit(due).await.unwrap();
        }
        let page = scheduler
            .run_at(1, 1, due + TimeDelta::seconds(1))
            .await
            .unwrap();
        assert!(page.failures.is_empty());
        assert_eq!(page.occurrences, u32::from(name != "booked"));
        let state = store.recurring_state(&key).await.unwrap().unwrap();
        assert_eq!(state.next_due, None);
        assert!(state.pending_jobs.is_empty());
        assert_eq!(state.execution_path, CronExecutionPath::ScheduledMessages);
        assert!(state.timer_agent.is_none());
        assert!(matches!(
            store.adopt_recurring_timer(&key, &cluster, &lease).await,
            Err(Error::Invalid("timer requires a prescheduled cron"))
        ));
        assert_eq!(scheduler.run_at(1, 1, due).await.unwrap().schedules, 0);
        let jobs = envelopes(&pool).await;
        assert_eq!(jobs.iter().filter(|job| job.id() == expected).count(), 1);
        if name == "booked" {
            let status: String = sqlx::query_scalar("SELECT status FROM raddle_jobs")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(status, "active");
        }
    }
    assert_eq!(envelopes(&pool).await.len(), 3);
    // Earlier pollers know neither terminal markers nor timer bindings.
    let eligible: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raddle_recurring WHERE NOT cancelled AND paused_at IS NULL AND
         (next_due <= $1 OR (preschedule AND (cardinality(pending_jobs)=0 OR pending_needs_repair))
          OR trigger_requested_at <= $1)",
    )
    .bind(due)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(eligible, 0);
    let marker = "9999-12-31T00:00:00Z".parse().unwrap();
    register(
        &store,
        &schedule("tenant", "interval", marker, MissedTickPolicy::SkipMissed),
    )
    .await;
    assert_eq!(
        store
            .recurring_state(&key("tenant", "interval"))
            .await
            .unwrap()
            .unwrap()
            .next_due,
        Some(marker)
    );
    assert_eq!(scheduler.run_at(4, 4, marker).await.unwrap().occurrences, 1);
}
