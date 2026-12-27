//! A typed application startup selects and starts both real recurring paths.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Timelike, Utc};
use raddle::{
    RuntimeBuilder,
    wire::{Codecs, WireMessage},
};
use raddle_host::{
    ApplicationBuilder, Host, HostError, PollSettings, RestartPolicy, RuntimeMode, postgres_worker,
};
use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use raddle_postgres::{
    CronExecutionOptions, CronExecutionPath, CronSchedule, Delivery, DeliveryKind, HandlerFailure,
    RecurringSchedule, RecurringScheduler, RetryPolicy, ScheduleKey, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::{sync::mpsc, time::timeout};

#[derive(Serialize, Deserialize)]
struct Tick(DateTime<Utc>);

impl WireMessage for Tick {
    const NAME: &'static str = "test.configured-cron";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn application_startup_resolves_cron_paths_and_runs_each_at_its_normal_entry(pool: PgPool) {
    let grace = Duration::from_secs(10);
    let now = Utc::now();
    let store = Store::new(pool.clone());
    let settings = PollSettings::new(8, Duration::from_millis(25)).unwrap();
    for mode in [
        RuntimeMode::MediatorOnly,
        RuntimeMode::Serverless,
        RuntimeMode::ServerlessWithOutbox,
        RuntimeMode::ProjectionWarmup,
    ] {
        let mut refused = Host::with_mode(mode, grace).unwrap();
        assert!(matches!(
            refused.postgres_recurring(
                "scheduled",
                RecurringScheduler::new(store.clone()),
                settings,
                RestartPolicy::NEVER,
            ),
            Err(HostError::ModeDisallows { mode: actual, .. }) if actual == mode
        ));
        assert!(refused.handle().snapshot().services.is_empty());
    }
    sqlx::query("CREATE TABLE scheduled_tick (at timestamptz PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let origin = TrustedOrigin::authenticated("tenant", "cron", None).unwrap();
    let slow_hour = (now.hour() + 22) % 24;
    let slow = CronSchedule::new(&format!("0 0 {slow_hour} * * *"), None).unwrap();
    let fast = CronSchedule::new("* * * * * *", None).unwrap();
    let after = now - TimeDelta::hours(12);
    let booked = slow.next_after(after).unwrap().unwrap();
    let successor = slow.next_after(now).unwrap().unwrap();
    assert!(booked < now && successor > now);
    let slow_key = ScheduleKey::new("tenant", "cron", "slow").unwrap();
    let fast_key = ScheduleKey::new("tenant", "cron", "fast").unwrap();

    let mut app = ApplicationBuilder::new(grace).unwrap();
    let (chosen, mut choices) = mpsc::unbounded_channel();
    let (published, mut publications) = mpsc::unbounded_channel();
    let configured_store = store.clone();
    let schedules = [(fast_key.clone(), fast), (slow_key.clone(), slow)];
    app.include_async("recurring", move |config| {
        Box::pin(async move {
            let poll = settings;
            for (key, schedule) in schedules {
                let path = schedule.execution_path(CronExecutionOptions::default())?;
                match path {
                    CronExecutionPath::Timer => {
                        let (queue, runner) = LocalQueue::new(QueueSettings {
                            mode: QueueMode::Buffered,
                            capacity: 4,
                            parallelism: 1,
                        })?;
                        runner.attach(&mut config.host, "timer-inbox")?;
                        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
                        bus.local("timer-inbox", queue)?;
                        bus.route::<Tick>("timer-inbox")?;
                        let published = published.clone();
                        bus.handle("timer-inbox", move |Tick(due): Tick, _| {
                            let published = published.clone();
                            async move {
                                published.send(due).unwrap();
                                Ok(())
                            }
                        })?;
                        let bus = bus.build();
                        let origin = origin.clone();
                        config
                            .host
                            .cron_timer_publish(key.name(), schedule, move |due| {
                                let (bus, origin) = (bus.clone(), origin.clone());
                                async move { bus.publish(&Tick(due), origin).await }
                            })?;
                    }
                    CronExecutionPath::ScheduledMessages => {
                        let definition = RecurringSchedule::cron(
                            key.clone(),
                            after,
                            schedule,
                            &Tick(booked),
                            &[Delivery::new(
                                DeliveryKind::Local,
                                "scheduled-inbox",
                                booked,
                            )],
                        )?
                        .prescheduled()?
                        .with_occurrence_attribution()?;
                        let mut scope = configured_store.begin().await?;
                        scope.register_recurring(&definition).await?;
                        scope.commit(Utc::now()).await?;
                        config.host.postgres_recurring(
                            key.name(),
                            RecurringScheduler::new(configured_store.clone()),
                            poll,
                            RestartPolicy::NEVER,
                        )?;
                    }
                }
                chosen.send((key.name().to_owned(), path)).unwrap();
            }
            let mut worker = Worker::new(configured_store, RetryPolicy::default());
            worker.handle::<Tick, _>("scheduled-inbox", Codecs::default(), |_, scope| {
                Box::pin(async move {
                    let envelope = scope
                        .envelope()
                        .map_err(|_| HandlerFailure::Retry)?
                        .ok_or(HandlerFailure::Retry)?;
                    sqlx::query("INSERT INTO scheduled_tick VALUES($1)")
                        .bind(envelope.created_at())
                        .execute(scope.connection())
                        .await
                        .map_err(|_| HandlerFailure::Retry)?;
                    Ok(())
                })
            })?;
            let worker = Arc::new(worker);
            config.host.messaging_service(
                "scheduled-worker",
                RestartPolicy::NEVER,
                move |context| {
                    let worker = worker.clone();
                    async move { postgres_worker(&worker, poll, context).await }
                },
            )?;
            Ok(())
        })
    });
    let application = app
        .build(|config| {
            config.host = Host::with_mode(RuntimeMode::Solo, grace)?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        choices.try_recv().unwrap(),
        ("fast".into(), CronExecutionPath::Timer)
    );
    assert_eq!(
        choices.try_recv().unwrap(),
        ("slow".into(), CronExecutionPath::ScheduledMessages)
    );
    assert!(choices.try_recv().is_err());
    assert!(publications.try_recv().is_err());
    assert!(store.recurring_state(&fast_key).await.unwrap().is_none());
    assert!(store.recurring_state(&slow_key).await.unwrap().is_some());
    let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(jobs, 0);

    let stop = application.host.handle();
    let task = tokio::spawn(application.host.run());
    let observed = timeout(grace, publications.recv()).await.unwrap().unwrap();
    assert!(observed > now && observed.timestamp_subsec_nanos() == 0);
    timeout(grace, async {
        loop {
            let handled: Vec<DateTime<Utc>> = sqlx::query_scalar("SELECT at FROM scheduled_tick")
                .fetch_all(&pool)
                .await
                .unwrap();
            let state = store.recurring_state(&slow_key).await.unwrap().unwrap();
            if handled == [booked] && state.next_due == Some(successor) {
                assert_eq!(state.pending_jobs.len(), 1);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    stop.shutdown();
    timeout(grace, task).await.unwrap().unwrap().unwrap();
    let durable: Vec<(String, DateTime<Utc>, String)> = sqlx::query_as(
        "SELECT destination,available_at,status FROM raddle_jobs ORDER BY available_at",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        durable,
        [
            ("scheduled-inbox".into(), booked, "completed".into()),
            ("scheduled-inbox".into(), successor, "ready".into()),
        ]
    );
}
