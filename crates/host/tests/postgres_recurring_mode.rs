//! A managed host admits real recurring work; lean modes reject its scheduler.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{TimeDelta, Utc};
use raddle::wire::{Codecs, WireMessage};
use raddle_host::{Host, HostError, PollSettings, RestartPolicy, RuntimeMode, postgres_worker};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, MissedTickPolicy, RecurringSchedule,
    RecurringScheduler, RetryPolicy, ScheduleKey, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::Notify;

#[derive(Serialize, Deserialize)]
struct Rollup(i32);
impl WireMessage for Rollup {
    const NAME: &'static str = "test.recurring-host-rollup";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn recurring_registration_requires_a_managed_host_and_runs_the_ordinary_worker(pool: PgPool) {
    let store = Store::new(pool.clone());
    sqlx::query("CREATE TABLE rollup_done (id integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let first = Utc::now() - TimeDelta::seconds(5);
    let schedule = RecurringSchedule::new(
        ScheduleKey::new("fixture", "clock", "rollup").unwrap(),
        first,
        Duration::from_secs(3600),
        MissedTickPolicy::SkipMissed,
        &Rollup(42),
        &[Delivery::new(DeliveryKind::Local, "rollups", first)],
    )
    .unwrap();
    let mut scope = store.begin().await.unwrap();
    scope.register_recurring(&schedule).await.unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let grace = Duration::from_secs(10);
    let settings = PollSettings::new(8, Duration::from_millis(25)).unwrap();
    for mode in [
        RuntimeMode::MediatorOnly,
        RuntimeMode::Serverless,
        RuntimeMode::ServerlessWithOutbox,
    ] {
        let mut host = Host::with_mode(mode, grace).unwrap();
        assert!(matches!(
            host.postgres_recurring("rollup-scheduler", RecurringScheduler::new(store.clone()), settings, RestartPolicy::NEVER),
            Err(HostError::ModeDisallows { mode: actual, .. }) if actual == mode
        ));
        assert!(host.handle().snapshot().services.is_empty());
        host.run().await.unwrap();
    }
    let pending: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(pending, 0);

    let mut host = Host::with_mode(RuntimeMode::Solo, grace).unwrap();
    host.postgres_recurring(
        "rollup-scheduler",
        RecurringScheduler::new(store.clone()),
        settings,
        RestartPolicy::NEVER,
    )
    .unwrap();
    let entered = Arc::new(Notify::new());
    let handler_signal = entered.clone();
    let mut worker = Worker::new(store, RetryPolicy::default());
    worker
        .handle::<Rollup, _>("rollups", Codecs::default(), move |rollup, scope| {
            let signal = handler_signal.clone();
            Box::pin(async move {
                sqlx::query("INSERT INTO rollup_done VALUES ($1)")
                    .bind(rollup.0)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                signal.notify_one();
                Ok(())
            })
        })
        .unwrap();
    let worker = Arc::new(worker);
    host.messaging_service("rollup-worker", RestartPolicy::NEVER, move |context| {
        let worker = worker.clone();
        async move { postgres_worker(&worker, settings, context).await }
    })
    .unwrap();
    let handle = host.handle();
    let (result, ()) = tokio::time::timeout(grace, async {
        tokio::join!(host.run(), async {
            entered.notified().await;
            handle.shutdown();
        })
    })
    .await
    .unwrap();
    result.unwrap();
    let committed: Vec<i32> = sqlx::query_scalar("SELECT id FROM rollup_done")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(committed, [42]);
}
