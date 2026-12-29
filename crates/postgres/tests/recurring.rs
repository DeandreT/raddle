//! Recurring custody contracts against a disposable PostgreSQL database.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    CronSchedule, Delivery, DeliveryKind, Error, JobStatus, MissedTickPolicy, RecurringOccurrence,
    RecurringSchedule, RecurringScheduler, RetryPolicy, ScheduleKey, Scope, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

#[path = "recurring/agent_pause.rs"]
mod agent_pause;
#[path = "recurring/terminal.rs"]
mod terminal;

#[derive(Serialize, Deserialize)]
struct Tick(u32);
impl WireMessage for Tick {
    const NAME: &'static str = "test.recurring";
    const VERSION: u32 = 1;
}

fn now() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}
fn key(tenant: &str, name: &str) -> ScheduleKey {
    ScheduleKey::new(tenant, "clock", name).unwrap()
}
fn schedule(
    tenant: &str,
    name: &str,
    first: DateTime<Utc>,
    policy: MissedTickPolicy,
) -> RecurringSchedule {
    RecurringSchedule::new(
        key(tenant, name),
        first,
        Duration::from_secs(1),
        policy,
        &Tick(7),
        &[Delivery::new(DeliveryKind::Local, "ticks", first)],
    )
    .unwrap()
}
async fn register(store: &Store, schedule: &RecurringSchedule) {
    let mut scope = store.begin().await.unwrap();
    scope.register_recurring(schedule).await.unwrap();
    scope.commit(now()).await.unwrap();
}
async fn envelopes(pool: &PgPool) -> Vec<Envelope> {
    sqlx::query_scalar::<_, Vec<u8>>(
        "SELECT envelope FROM raddle_jobs ORDER BY available_at,message_id",
    )
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|bytes| Envelope::from_slice(&bytes, Default::default()).unwrap())
    .collect()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn occurrence_attribution_survives_repair_and_reaches_transactional_handlers(pool: PgPool) {
    let first = DateTime::from_timestamp(Utc::now().timestamp() - 60, 0).unwrap();
    let store = Store::new(pool.clone());
    let key = key("attribution", "rollup");
    let definition = || {
        RecurringSchedule::new(
            key.clone(),
            first,
            Duration::from_secs(3600),
            MissedTickPolicy::SkipMissed,
            &Tick(7),
            &[Delivery::new(DeliveryKind::Local, "ticks", first)],
        )
        .unwrap()
    };
    let scheduler = RecurringScheduler::new(store.clone());
    register(&store, &definition().prescheduled().unwrap()).await;
    assert_eq!(scheduler.run_once(4, 4).await.unwrap().occurrences, 1);
    let old = envelopes(&pool).await.pop().unwrap();
    assert!(RecurringOccurrence::from_envelope(&old).is_none());
    let claim = store
        .claim(DeliveryKind::Local, 1, Duration::from_secs(30), Utc::now())
        .await
        .unwrap()
        .pop()
        .unwrap();
    store
        .execution(&claim, Utc::now())
        .await
        .unwrap()
        .commit(Utc::now())
        .await
        .unwrap();

    let attributed = definition()
        .prescheduled()
        .unwrap()
        .with_occurrence_attribution()
        .unwrap();
    let mut update = store.begin().await.unwrap();
    assert!(matches!(
        update.register_recurring(&attributed).await,
        Err(Error::IdentityConflict)
    ));
    update.rollback().await.unwrap();
    let mut update = store.begin().await.unwrap();
    assert!(update.update_recurring(&attributed).await.unwrap());
    update.commit(first).await.unwrap();
    register(
        &store,
        &definition()
            .with_occurrence_attribution()
            .unwrap()
            .prescheduled()
            .unwrap(),
    )
    .await;
    assert_eq!(scheduler.run_once(4, 4).await.unwrap().occurrences, 1);
    let messages = envelopes(&pool).await;
    let legacy = messages
        .iter()
        .find(|envelope| envelope.id() == old.id())
        .unwrap();
    assert_eq!(legacy.to_vec().unwrap(), old.to_vec().unwrap());
    let scheduled = messages
        .iter()
        .find(|envelope| envelope.id() != old.id())
        .unwrap();
    let scheduled_occurrence = RecurringOccurrence::from_envelope(scheduled).unwrap();
    assert_eq!(
        (
            scheduled_occurrence.schedule,
            scheduled_occurrence.occurred_at
        ),
        ("rollup", first)
    );

    let mut control = store.begin().await.unwrap();
    assert_eq!(
        control
            .cancel_pending_recurring_occurrence(&key)
            .await
            .unwrap(),
        1
    );
    control.commit(first).await.unwrap();
    let restarted = Store::new(
        PgPool::connect_with((*pool.connect_options()).clone())
            .await
            .unwrap(),
    );
    let scheduler = RecurringScheduler::new(restarted.clone());
    assert_eq!(scheduler.run_once(4, 4).await.unwrap().occurrences, 1);
    let repaired = envelopes(&pool)
        .await
        .into_iter()
        .find(|envelope| envelope.id() == scheduled_occurrence.id)
        .unwrap();
    assert_eq!(repaired.to_vec().unwrap(), scheduled.to_vec().unwrap());

    let mut control = restarted.begin().await.unwrap();
    assert!(control.trigger_recurring(&key).await.unwrap());
    control.commit(first).await.unwrap();
    let requested = restarted
        .recurring_state(&key)
        .await
        .unwrap()
        .unwrap()
        .trigger_requested_at
        .unwrap();
    assert_eq!(scheduler.run_once(4, 4).await.unwrap().occurrences, 1);
    assert_eq!(scheduler.run_once(4, 4).await.unwrap().occurrences, 1);

    sqlx::query("CREATE TABLE occurrence_effects(id uuid PRIMARY KEY, schedule text, occurred_at timestamptz)")
        .execute(&pool).await.unwrap();
    let mut worker = Worker::new(restarted, RetryPolicy::default());
    worker
        .handle::<Tick, _>("ticks", Codecs::default(), |tick, scope| {
            Box::pin(async move {
                assert_eq!(tick.0, 7);
                let envelope = scope.envelope().unwrap().unwrap();
                let occurrence = RecurringOccurrence::from_envelope(&envelope).unwrap();
                sqlx::query("INSERT INTO occurrence_effects VALUES($1,$2,$3)")
                    .bind(occurrence.id)
                    .bind(occurrence.schedule)
                    .bind(occurrence.occurred_at)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 2);
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
    let effects: Vec<(Uuid, String, DateTime<Utc>)> = sqlx::query_as(
        "SELECT id,schedule,occurred_at FROM occurrence_effects ORDER BY occurred_at",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(effects.len(), 2);
    assert_eq!(
        effects[0],
        (scheduled_occurrence.id, "rollup".into(), first)
    );
    assert_ne!(effects[1].0, scheduled_occurrence.id);
    assert_eq!((&*effects[1].1, effects[1].2), ("rollup", requested));
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn timer_and_prescheduled_cron_admit_the_same_occurrence_once(pool: PgPool) {
    let after = DateTime::from_timestamp(Utc::now().timestamp() - 60, 0).unwrap();
    let cron = CronSchedule::new("*/5 * * * * *", None).unwrap();
    let due = cron.next_after(after).unwrap().unwrap();
    let schedule_key = key("attribution", "shared");
    let store = Store::new(pool.clone());
    let definition = RecurringSchedule::cron(
        schedule_key.clone(),
        after,
        cron,
        &Tick(7),
        &[Delivery::new(DeliveryKind::Local, "ticks", due)],
    )
    .unwrap()
    .prescheduled()
    .unwrap()
    .with_occurrence_attribution()
    .unwrap();
    register(&store, &definition).await;
    let separate_pool = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let timer_store = Store::new(separate_pool.clone());
    let mut prepare = timer_store.begin().await.unwrap();
    let timer = prepare
        .recurring_timer_envelope(&schedule_key, due)
        .await
        .unwrap();
    prepare.commit(due).await.unwrap();
    assert!(envelopes(&pool).await.is_empty());
    assert_eq!(timer.decode::<Tick>().unwrap().0, 7);
    let occurrence = RecurringOccurrence::from_envelope(&timer).unwrap();
    assert_eq!(
        (occurrence.schedule, occurrence.occurred_at),
        ("shared", due)
    );

    let scheduler = RecurringScheduler::new(store.clone());
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    let scheduled = envelopes(&pool).await.pop().unwrap();
    assert_eq!(timer.to_vec().unwrap(), scheduled.to_vec().unwrap());
    let pending = store.recurring_state(&schedule_key).await.unwrap().unwrap();
    let mut receive = timer_store.begin().await.unwrap();
    let jobs = receive
        .stage_received(
            schedule_key.source(),
            schedule_key.tenant(),
            &timer,
            &[Delivery::new(DeliveryKind::Local, "ticks", Utc::now())],
        )
        .await
        .unwrap();
    receive.commit(due).await.unwrap();
    assert_eq!(jobs, pending.pending_jobs);

    sqlx::query("CREATE TABLE timer_effects (id uuid PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Tick, _>("ticks", Codecs::default(), |_, scope| {
            Box::pin(async move {
                let id = scope.envelope().unwrap().unwrap().id();
                sqlx::query("INSERT INTO timer_effects VALUES($1)")
                    .bind(id)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 1);
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
    let ids: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM timer_effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(ids, [timer.id()]);

    let mut pause = store.begin().await.unwrap();
    assert!(pause.pause_recurring(&schedule_key).await.unwrap());
    pause.commit(due).await.unwrap();
    let mut prepare = timer_store.begin().await.unwrap();
    assert!(matches!(
        prepare.recurring_timer_envelope(&schedule_key, due).await,
        Err(Error::SchedulePaused)
    ));
    assert!(matches!(
        prepare
            .recurring_timer_envelope(&key("another-tenant", "shared"), due)
            .await,
        Err(Error::UnknownSchedule)
    ));
    prepare.rollback().await.unwrap();
    separate_pool.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn manual_cron_adopts_queued_identity_and_keeps_the_booked_firing(pool: PgPool) {
    let store = Store::new(pool.clone());
    let schedule_key = key("tenant", "manual-cron");
    let cron = CronSchedule::new("0 0 * * * *", None).unwrap();
    let after = Utc::now() + TimeDelta::hours(1);
    let due = cron.next_after(after).unwrap().unwrap();
    let definition = RecurringSchedule::cron(
        schedule_key.clone(),
        after,
        cron,
        &Tick(7),
        &[Delivery::new(DeliveryKind::Local, "manual", due)],
    )
    .unwrap()
    .prescheduled()
    .unwrap()
    .with_occurrence_attribution()
    .unwrap();
    register(&store, &definition).await;
    let scheduler = RecurringScheduler::new(store.clone());
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    let booked = store.recurring_state(&schedule_key).await.unwrap().unwrap();
    assert_eq!(booked.next_due, Some(due));
    assert_eq!(booked.pending_jobs.len(), 1);
    let booked_envelope = envelopes(&pool).await.pop().unwrap();

    let mut scope = store.begin().await.unwrap();
    assert!(scope.trigger_recurring(&schedule_key).await.unwrap());
    assert!(!scope.trigger_recurring(&schedule_key).await.unwrap());
    scope.commit(Utc::now()).await.unwrap();
    let (requested, queued_id): (DateTime<Utc>, Uuid) =
        sqlx::query_as("SELECT trigger_requested_at,trigger_id FROM raddle_recurring")
            .fetch_one(&pool)
            .await
            .unwrap();

    let mut interrupted = store.begin().await.unwrap();
    assert_eq!(
        interrupted
            .stage_manual_cron_occurrence(&schedule_key)
            .await
            .unwrap()
            .len(),
        1
    );
    interrupted.rollback().await.unwrap();
    assert_eq!(envelopes(&pool).await.len(), 1);
    let persisted = store.recurring_state(&schedule_key).await.unwrap().unwrap();
    assert_eq!(persisted.trigger_requested_at, Some(requested));

    let mut caller = store.begin().await.unwrap();
    let adopted = caller
        .stage_manual_cron_occurrence(&schedule_key)
        .await
        .unwrap();
    let direct = caller
        .stage_manual_cron_occurrence(&schedule_key)
        .await
        .unwrap();
    assert_eq!((adopted.len(), direct.len()), (1, 1));
    assert_ne!(adopted, direct);
    caller.commit(Utc::now()).await.unwrap();
    let current = store.recurring_state(&schedule_key).await.unwrap().unwrap();
    assert_eq!(current.next_due, booked.next_due);
    assert_eq!(current.pending_jobs, booked.pending_jobs);
    assert_eq!(current.trigger_requested_at, None);
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 0);

    sqlx::query("CREATE TABLE manual_effects (id uuid PRIMARY KEY, occurred_at timestamptz)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Tick, _>("manual", Codecs::default(), |tick, scope| {
            Box::pin(async move {
                assert_eq!(tick.0, 7);
                let envelope = scope.envelope().unwrap().unwrap();
                let firing = RecurringOccurrence::from_envelope(&envelope).unwrap();
                assert_eq!(firing.schedule, "manual-cron");
                sqlx::query("INSERT INTO manual_effects VALUES($1,$2)")
                    .bind(firing.id)
                    .bind(firing.occurred_at)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 2);
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
    let effects: Vec<(Uuid, DateTime<Utc>)> = sqlx::query_as("SELECT * FROM manual_effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects.len(), 2);
    assert!(effects.contains(&(queued_id, requested)));
    assert!(
        effects
            .iter()
            .all(|(id, at)| *id != booked_envelope.id() && *at < due)
    );
    let future = store
        .inspect(schedule_key.tenant(), booked.pending_jobs[0])
        .await
        .unwrap()
        .unwrap();
    assert_eq!((future.status, future.attempts), (JobStatus::Ready, 0));

    let mut pause = store.begin().await.unwrap();
    assert!(pause.pause_recurring(&schedule_key).await.unwrap());
    pause.commit(Utc::now()).await.unwrap();
    let mut paused = store.begin().await.unwrap();
    assert!(matches!(
        paused.stage_manual_cron_occurrence(&schedule_key).await,
        Err(Error::SchedulePaused)
    ));
    paused.rollback().await.unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn zoned_cron_keeps_its_cursor_and_identity_across_restart_pause_and_dst(pool: PgPool) {
    let time = |value: &str| value.parse::<DateTime<Utc>>().unwrap();
    let start = time("2026-03-08T06:00:00Z");
    let spring = time("2026-03-08T08:00:00Z");
    let fall = time("2026-11-01T06:30:00Z");
    let store = Store::new(pool.clone());
    let spring_key = key("calendar", "spring");
    let fall_key = key("calendar", "fall");
    let route = Delivery::new(DeliveryKind::Local, "ticks", start);
    let definition = |key, expression, after| {
        RecurringSchedule::cron(
            key,
            after,
            CronSchedule::new(expression, Some("America/Chicago")).unwrap(),
            &Tick(7),
            std::slice::from_ref(&route),
        )
        .unwrap()
        .prescheduled()
        .unwrap()
    };
    register(&store, &definition(spring_key.clone(), "30 2 * * *", start)).await;
    let first = RecurringScheduler::new(store.clone());
    assert_eq!(first.run_at(10, 10, start).await.unwrap().occurrences, 1);
    let tracked = store.recurring_state(&spring_key).await.unwrap().unwrap();
    assert_eq!(tracked.next_due, Some(spring));
    let job = store
        .inspect(spring_key.tenant(), tracked.pending_jobs[0])
        .await
        .unwrap()
        .unwrap();
    let available: DateTime<Utc> =
        sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id=$1")
            .bind(job.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(available, spring);
    drop(first);

    let restarted_pool = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let restarted = Store::new(restarted_pool.clone());
    let scheduler = RecurringScheduler::new(restarted.clone());
    register(
        &restarted,
        &definition(spring_key.clone(), "30 2 * * *", spring),
    )
    .await;
    assert_eq!(
        scheduler.run_at(10, 10, start).await.unwrap().occurrences,
        0
    );
    assert_eq!(
        restarted
            .recurring_state(&spring_key)
            .await
            .unwrap()
            .unwrap()
            .pending_jobs,
        [job.id]
    );
    let mut control = restarted.begin().await.unwrap();
    assert_eq!(
        control
            .cancel_pending_recurring_occurrence(&spring_key)
            .await
            .unwrap(),
        1
    );
    control.commit(start).await.unwrap();
    assert_eq!(
        scheduler.run_at(10, 10, start).await.unwrap().occurrences,
        1
    );
    let repaired = restarted
        .recurring_state(&spring_key)
        .await
        .unwrap()
        .unwrap()
        .pending_jobs[0];
    assert_eq!(
        restarted
            .inspect(spring_key.tenant(), repaired)
            .await
            .unwrap()
            .unwrap()
            .message_id,
        job.message_id,
    );
    let mut control = restarted.begin().await.unwrap();
    assert!(control.cancel_recurring(&spring_key).await.unwrap());
    control.commit(start).await.unwrap();
    assert!(
        restarted
            .inspect(spring_key.tenant(), repaired)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        scheduler.run_at(10, 10, spring).await.unwrap().occurrences,
        0
    );

    let before_fall = time("2026-11-01T00:00:00Z");
    register(
        &restarted,
        &definition(fall_key.clone(), "30 1 * * *", before_fall),
    )
    .await;
    assert_eq!(
        scheduler
            .run_at(10, 10, before_fall)
            .await
            .unwrap()
            .occurrences,
        1
    );
    assert_eq!(
        restarted
            .recurring_state(&fall_key)
            .await
            .unwrap()
            .unwrap()
            .next_due,
        Some(fall)
    );
    let mut control = store.begin().await.unwrap();
    assert!(control.pause_recurring(&fall_key).await.unwrap());
    control.commit(before_fall).await.unwrap();
    let mut control = restarted.begin().await.unwrap();
    assert!(control.resume_recurring_at(&fall_key, fall).await.unwrap());
    control.commit(fall).await.unwrap();
    let next = time("2026-11-02T07:30:00Z");
    assert_eq!(
        restarted
            .recurring_state(&fall_key)
            .await
            .unwrap()
            .unwrap()
            .next_due,
        Some(next)
    );
    assert_eq!(scheduler.run_at(10, 10, fall).await.unwrap().occurrences, 1);
    let messages = envelopes(&pool).await;
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].created_at(), next);

    // Same source, schedule name, payload and UTC firing in a different
    // tenant must not adopt the first tenant's jobs or inherit its controls.
    let other_key = key("other-calendar", "fall");
    register(
        &restarted,
        &definition(other_key.clone(), "30 1 * * *", fall),
    )
    .await;
    assert_eq!(scheduler.run_at(10, 10, fall).await.unwrap().occurrences, 1);
    let other = restarted
        .recurring_state(&other_key)
        .await
        .unwrap()
        .unwrap();
    let other_job = restarted
        .inspect(other_key.tenant(), other.pending_jobs[0])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(other.next_due, Some(next));
    assert_ne!(other_job.message_id, messages[0].id());
    let mut control = restarted.begin().await.unwrap();
    assert!(control.pause_recurring(&fall_key).await.unwrap());
    control.commit(fall).await.unwrap();
    assert!(
        restarted
            .inspect(other_key.tenant(), other_job.id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        restarted
            .recurring_state(&other_key)
            .await
            .unwrap()
            .unwrap()
            .paused_at
            .is_none()
    );
    restarted_pool.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn oldest_cadence_and_renewed_manual_triggers_make_progress_with_a_one_occurrence_page(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    let scheduler = RecurringScheduler::new(store.clone());
    let anchor: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let first = anchor - TimeDelta::minutes(30);
    let interval = TimeDelta::minutes(15);
    let through = anchor + TimeDelta::hours(1);
    let key = key("a-owner", "cadence");
    let definition = RecurringSchedule::new(
        key.clone(),
        first,
        interval.to_std().unwrap(),
        MissedTickPolicy::CatchUp {
            max_occurrences: 256,
        },
        &Tick(7),
        &[Delivery::new(DeliveryKind::Local, "ticks", first)],
    )
    .unwrap();
    register(&store, &definition).await;
    register(
        &store,
        &schedule("b-neighbor", "healthy", first, MissedTickPolicy::SkipMissed),
    )
    .await;
    let request = || async {
        let mut scope = store.begin().await.unwrap();
        assert!(scope.trigger_recurring(&key).await.unwrap());
        scope.commit(anchor).await.unwrap();
        sqlx::query_scalar::<_, Uuid>("SELECT trigger_id FROM raddle_recurring WHERE tenant=$1")
            .bind(key.tenant())
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let tick = || async {
        let page = scheduler.run_at(10, 1, through).await.unwrap();
        assert!(page.failures.is_empty(), "{:?}", page.failures);
        assert_eq!(page.occurrences, 1);
    };
    let state = || async { store.recurring_state(&key).await.unwrap().unwrap() };
    let manual = request().await;
    // Exact tie without waiting on wall-clock precision; the token and normal
    // trigger admission above are unchanged.
    sqlx::query("UPDATE raddle_recurring SET trigger_requested_at=$1 WHERE tenant=$2")
        .bind(anchor)
        .bind(key.tenant())
        .execute(&pool)
        .await
        .unwrap();

    tick().await;
    assert_eq!(state().await.next_due, Some(first + interval));
    tick().await;
    let neighbor_jobs: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE tenant='b-neighbor'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(neighbor_jobs, 1);
    assert_eq!(state().await.next_due, Some(first + interval));
    tick().await;
    assert_eq!(state().await.next_due, Some(anchor));
    tick().await;
    assert_eq!(state().await.next_due, Some(anchor + interval));
    assert_eq!(state().await.trigger_requested_at, Some(anchor));
    let retained: Uuid =
        sqlx::query_scalar("SELECT trigger_id FROM raddle_recurring WHERE tenant=$1")
            .bind(key.tenant())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(retained, manual);
    tick().await;
    assert!(state().await.trigger_requested_at.is_none());
    assert_eq!(state().await.next_due, Some(anchor + interval));

    let renewed = request().await;
    assert_ne!(renewed, manual);
    tick().await;
    assert!(state().await.trigger_requested_at.is_none());
    assert_eq!(state().await.next_due, Some(anchor + interval));
    tick().await;
    assert_eq!(state().await.next_due, Some(anchor + interval * 2));

    let delivered: Vec<(Uuid, DateTime<Utc>)> = sqlx::query_as(
        "SELECT message_id,available_at FROM raddle_jobs WHERE tenant=$1 ORDER BY available_at,message_id",
    ).bind(key.tenant()).fetch_all(&pool).await.unwrap();
    assert_eq!(delivered.len(), 6);
    assert!(
        delivered
            .iter()
            .any(|(id, time)| *id == manual && *time == anchor)
    );
    assert!(delivered.iter().any(|(id, _)| *id == renewed));
    assert_eq!(
        delivered
            .iter()
            .filter(|(id, _)| *id != manual && *id != renewed)
            .map(|(_, time)| *time)
            .collect::<Vec<_>>(),
        [first, first + interval, anchor, anchor + interval],
    );
    assert_eq!(
        delivered
            .iter()
            .map(|(id, _)| id)
            .collect::<std::collections::HashSet<_>>()
            .len(),
        6
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn two_pollers_adopt_and_repair_one_prescheduled_occurrence(pool: PgPool) {
    let producer = Store::new(pool.clone());
    let successor_pool = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let successor = Store::new(successor_pool.clone());
    let start = now();
    let due = start + TimeDelta::hours(1);
    let key = key("tracked", "clock");
    let definition = schedule("tracked", "clock", due, MissedTickPolicy::SkipMissed)
        .prescheduled()
        .unwrap();
    register(&producer, &definition).await;

    let first = RecurringScheduler::new(producer.clone());
    let replacement = RecurringScheduler::new(successor.clone());
    let (left, right) = tokio::join!(first.run_at(1, 1, start), replacement.run_at(1, 1, start));
    let original = producer.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(original.next_due, Some(due));
    assert_eq!(original.pending_jobs.len(), 1);
    let scheduled = envelopes(&pool).await;
    assert_eq!(scheduled.len(), 1);
    assert_eq!(scheduled[0].created_at(), due);
    assert_eq!(
        left.unwrap().occurrences + right.unwrap().occurrences,
        1,
        "only one poller may count the scheduled job for {due}"
    );
    let original_job = original.pending_jobs[0];
    let logical = producer
        .inspect(key.tenant(), original_job)
        .await
        .unwrap()
        .unwrap()
        .message_id;
    drop(first);
    register(&successor, &definition).await;
    assert_eq!(
        replacement.run_at(1, 1, start).await.unwrap().occurrences,
        0
    );
    assert_eq!(
        successor
            .recurring_state(&key)
            .await
            .unwrap()
            .unwrap()
            .pending_jobs,
        [original_job]
    );

    let mut operation = successor.begin().await.unwrap();
    assert_eq!(
        operation
            .cancel_pending_recurring_occurrence(&key)
            .await
            .unwrap(),
        1
    );
    operation.commit(start).await.unwrap();
    assert!(
        producer
            .inspect(key.tenant(), original_job)
            .await
            .unwrap()
            .is_none()
    );
    let mut operation = successor.begin().await.unwrap();
    assert!(operation.trigger_recurring(&key).await.unwrap());
    operation.commit(start).await.unwrap();
    let requested = successor
        .recurring_state(&key)
        .await
        .unwrap()
        .unwrap()
        .trigger_requested_at;
    assert_eq!(
        replacement.run_at(1, 1, start).await.unwrap().occurrences,
        1
    );
    let repaired = successor.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(repaired.next_due, Some(due));
    assert_eq!(repaired.trigger_requested_at, requested);
    let repaired_job = repaired.pending_jobs[0];
    assert_ne!(repaired_job, original_job);
    assert_eq!(
        successor
            .inspect(key.tenant(), repaired_job)
            .await
            .unwrap()
            .unwrap()
            .message_id,
        logical
    );
    assert_eq!(
        replacement.run_at(1, 1, start).await.unwrap().occurrences,
        1
    );
    assert!(
        successor
            .recurring_state(&key)
            .await
            .unwrap()
            .unwrap()
            .trigger_requested_at
            .is_none()
    );
    let manual_claim = successor
        .claim_for(
            DeliveryKind::Local,
            "ticks",
            1,
            Duration::from_secs(30),
            start,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_ne!(manual_claim.id(), repaired_job);
    successor
        .execution(&manual_claim, start)
        .await
        .unwrap()
        .commit(start)
        .await
        .unwrap();
    let claim = successor
        .claim_for(
            DeliveryKind::Local,
            "ticks",
            1,
            Duration::from_secs(30),
            due,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.id(), repaired_job);
    assert_eq!(claim.envelope().unwrap().created_at(), due);
    successor
        .execution(&claim, due)
        .await
        .unwrap()
        .commit(due)
        .await
        .unwrap();
    let cutoff = due + TimeDelta::minutes(1);
    assert_eq!(
        successor
            .prune_completed(key.tenant(), cutoff, 10)
            .await
            .unwrap(),
        1
    );
    let next = due + TimeDelta::seconds(1);
    let producer = RecurringScheduler::new(producer);
    let (left, right) = tokio::join!(producer.run_at(1, 1, due), replacement.run_at(1, 1, due),);
    let state = successor.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(state.next_due, Some(next));
    assert_eq!(state.pending_jobs.len(), 1);
    assert_eq!(left.unwrap().occurrences + right.unwrap().occurrences, 1);
    assert_eq!(
        successor
            .prune_completed(key.tenant(), cutoff, 10)
            .await
            .unwrap(),
        1
    );
    let remaining = envelopes(&pool).await;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].created_at(), next);
    assert_ne!(remaining[0].id(), logical);
    assert!(
        successor
            .claim_for(
                DeliveryKind::Local,
                "ticks",
                1,
                Duration::from_secs(30),
                due
            )
            .await
            .unwrap()
            .is_empty()
    );
    let next_claim = successor
        .claim_for(
            DeliveryKind::Local,
            "ticks",
            1,
            Duration::from_secs(30),
            next,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(next_claim.id(), state.pending_jobs[0]);
    successor
        .execution(&next_claim, next)
        .await
        .unwrap()
        .commit(next)
        .await
        .unwrap();
    successor_pool.close().await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn recurring_cron_migrates_a_live_interval_cursor_and_refuses_lossy_downgrade(pool: PgPool) {
    const WORK_ORDER_VERSION: i64 = 20261203055000;
    const CRON_VERSION: i64 = 20261203060000;
    let mut predecessor = sqlx::migrate!();
    predecessor.migrations = std::borrow::Cow::Owned(
        predecessor
            .iter()
            .filter(|migration| migration.version != CRON_VERSION)
            .cloned()
            .collect(),
    );
    predecessor.run(&pool).await.unwrap();

    let start = now();
    sqlx::query(
        "INSERT INTO raddle_recurring
         (tenant,source,name,incarnation,definition_hash,next_due,interval_us,catch_up,envelope,
          deliveries,paused_at)
         VALUES ('legacy','test','cursor',gen_random_uuid(),$1,$2,1000000,0,$3,'[]',$2)",
    )
    .bind([1_u8].as_slice())
    .bind(start)
    .bind([2_u8].as_slice())
    .execute(&pool)
    .await
    .unwrap();

    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let interval_key = ScheduleKey::new("legacy", "test", "cursor").unwrap();
    let interval = store.recurring_state(&interval_key).await.unwrap().unwrap();
    assert_eq!(interval.next_due, None);
    assert_eq!(interval.paused_at, Some(start));

    let migrations = sqlx::migrate!();
    migrations.undo(&pool, WORK_ORDER_VERSION).await.unwrap();
    store.migrate().await.unwrap();
    let cron_key = key("calendar", "retained");
    let cron = RecurringSchedule::cron(
        cron_key.clone(),
        start,
        CronSchedule::new("30 2 * * *", Some("America/Chicago")).unwrap(),
        &Tick(7),
        &[Delivery::new(DeliveryKind::Local, "ticks", start)],
    )
    .unwrap();
    register(&store, &cron).await;
    let error = migrations
        .undo(&pool, WORK_ORDER_VERSION)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("cannot remove recurring cron"));
    assert!(store.recurring_state(&cron_key).await.unwrap().is_some());
    let interval = store.recurring_state(&interval_key).await.unwrap().unwrap();
    assert_eq!(interval.next_due, None);
    assert_eq!(interval.paused_at, Some(start));
    // The public view hides a paused cursor; the stored interval retains it.
    let stored_cursor: DateTime<Utc> = sqlx::query_scalar(
        "SELECT next_due FROM raddle_recurring
         WHERE tenant='legacy' AND source='test' AND name='cursor'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored_cursor, start);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn recurring_controls_migrate_a_live_legacy_cursor_and_refuse_lossy_downgrade(pool: PgPool) {
    const CONTROLS_VERSION: i64 = 20261203050000;
    let mut legacy = sqlx::migrate!();
    // The public store has already applied migrations newer than the incoming
    // controls and cron migrations. Keep those public migrations in this upgrade.
    legacy.migrations = std::borrow::Cow::Owned(
        legacy
            .iter()
            .filter(|migration| !(CONTROLS_VERSION..=20261203060000).contains(&migration.version))
            .cloned()
            .collect(),
    );
    legacy.run(&pool).await.unwrap();
    let start = now();
    sqlx::query(
        "INSERT INTO raddle_recurring
         (tenant,source,name,incarnation,definition_hash,next_due,interval_us,catch_up,envelope,deliveries)
         VALUES ('legacy','test','cursor',gen_random_uuid(),$1,$2,1000000,0,$3,'[]')",
    )
    .bind([1_u8].as_slice()).bind(start).bind([2_u8].as_slice()).execute(&pool).await.unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let key = ScheduleKey::new("legacy", "test", "cursor").unwrap();
    let state = store.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(state.next_due, Some(start));
    assert!(state.paused_at.is_none() && state.trigger_requested_at.is_none());
    let back_to = legacy
        .iter()
        .map(|migration| migration.version)
        .filter(|version| *version < CONTROLS_VERSION)
        .max()
        .unwrap();
    let migrations = sqlx::migrate!();
    migrations.undo(&pool, back_to).await.unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    assert!(scope.pause_recurring(&key).await.unwrap());
    scope.commit(start).await.unwrap();
    assert!(migrations.undo(&pool, back_to).await.is_err());
    assert!(
        store
            .recurring_state(&key)
            .await
            .unwrap()
            .unwrap()
            .paused_at
            .is_some()
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn recurring_occurrence_runs_through_the_exclusive_inbox(pool: PgPool) {
    let store = Store::new(pool.clone());
    sqlx::query("CREATE TABLE effects (value integer NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let due: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let queue = "exclusive-ticks";
    let definition = RecurringSchedule::new(
        key("scheduled", "exclusive"),
        due,
        Duration::from_secs(60),
        MissedTickPolicy::SkipMissed,
        &Tick(7),
        &[Delivery::new(DeliveryKind::ExclusiveInbox, queue, due)],
    )
    .unwrap();
    register(&store, &definition).await;
    let page = RecurringScheduler::new(store.clone())
        .run_at(1, 1, due)
        .await
        .unwrap();
    assert!(page.failures.is_empty());
    assert_eq!(page.occurrences, 1);
    assert_eq!(envelopes(&pool).await[0].created_at(), due);
    assert!(
        store
            .claim_for(DeliveryKind::Local, queue, 1, Duration::from_secs(30), due)
            .await
            .unwrap()
            .is_empty()
    );
    let mut worker = Worker::new(store, RetryPolicy::default());
    worker
        .handle::<Tick, _>(queue, Codecs::default(), |Tick(value), scope| {
            Box::pin(async move {
                assert_eq!(scope.tenant(), Some("scheduled"));
                sqlx::query("INSERT INTO effects VALUES ($1)")
                    .bind(value as i32)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    let mut listener = worker.into_exclusive_inbox("scheduled", queue).unwrap();
    assert!(listener.run_once().await.unwrap());
    assert!(!listener.run_once().await.unwrap());
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT value FROM effects")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [7]
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pause_is_durable_manual_requests_coalesce_and_committed_custody_is_unchanged(
    pool: PgPool,
) {
    let first = Store::new(pool.clone());
    let peer_pool = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let peer = Store::new(peer_pool.clone());
    let database_now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let due = database_now + TimeDelta::hours(1);
    let key = key("tracked", "clock");
    let definition = RecurringSchedule::new(
        key.clone(),
        due,
        Duration::from_secs(60),
        MissedTickPolicy::SkipMissed,
        &Tick(7),
        &[
            Delivery::new(DeliveryKind::Local, "ticks", due),
            Delivery::new(DeliveryKind::Local, "other", due),
        ],
    )
    .unwrap()
    .prescheduled()
    .unwrap();
    register(&first, &definition).await;
    let scheduler = RecurringScheduler::new(first.clone());
    assert_eq!(
        scheduler
            .run_at(10, 10, database_now)
            .await
            .unwrap()
            .occurrences,
        1
    );
    let before = first.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(before.pending_jobs.len(), 2);
    assert_eq!(
        before.next_due,
        Some(DateTime::from_timestamp_micros(due.timestamp_micros()).unwrap())
    );

    let request = |store: Store, key: ScheduleKey| async move {
        let mut command = store.begin().await.unwrap();
        let recorded = command.trigger_recurring(&key).await.unwrap();
        command.commit(database_now).await.unwrap();
        recorded
    };
    let (a, b) = tokio::join!(
        request(first.clone(), key.clone()),
        request(peer.clone(), key.clone())
    );
    assert_ne!(a, b);
    let manual_at = first
        .recurring_state(&key)
        .await
        .unwrap()
        .unwrap()
        .trigger_requested_at
        .unwrap();

    let running = first
        .claim_for(
            DeliveryKind::Local,
            "ticks",
            1,
            Duration::from_secs(30),
            due,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(running.id(), before.pending_jobs[0]);
    let executing = first.execution(&running, due).await.unwrap();
    let mut operation = peer.begin().await.unwrap();
    assert!(operation.pause_recurring(&key).await.unwrap());
    assert!(!operation.pause_recurring(&key).await.unwrap());
    operation.commit(database_now).await.unwrap();
    let paused = first.recurring_state(&key).await.unwrap().unwrap();
    assert!(paused.paused_at.is_some());
    assert_eq!(paused.next_due, None);
    assert_eq!(paused.trigger_requested_at, Some(manual_at));
    assert!(paused.pending_jobs.is_empty());
    assert!(
        first
            .inspect(key.tenant(), before.pending_jobs[1])
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        first
            .inspect(key.tenant(), running.id())
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Active
    );
    executing.commit(due).await.unwrap();
    assert_eq!(
        first
            .inspect(key.tenant(), running.id())
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );

    let mut operation = peer.begin().await.unwrap();
    assert!(!operation.pause_recurring(&key).await.unwrap());
    operation.commit(database_now).await.unwrap();
    assert_eq!(
        peer.recurring_state(&key).await.unwrap().unwrap().paused_at,
        paused.paused_at
    );
    let mut command = peer.begin().await.unwrap();
    assert!(matches!(
        command.trigger_recurring(&key).await,
        Err(Error::SchedulePaused)
    ));
    assert!(matches!(
        command.commit(database_now).await,
        Err(Error::RollbackOnly)
    ));

    drop(scheduler);
    register(&peer, &definition).await;
    register(
        &peer,
        &schedule("neighbor", "healthy", due, MissedTickPolicy::SkipMissed),
    )
    .await;
    let scheduler = RecurringScheduler::new(peer.clone());
    let resume_at = due + TimeDelta::minutes(2);
    let page = scheduler.run_at(10, 10, resume_at).await.unwrap();
    assert_eq!(page.occurrences, 1);
    assert!(page.failures.is_empty());
    assert_eq!(
        peer.recurring_state(&key)
            .await
            .unwrap()
            .unwrap()
            .trigger_requested_at,
        Some(manual_at)
    );
    let mut command = peer.begin().await.unwrap();
    assert!(command.resume_recurring_at(&key, resume_at).await.unwrap());
    command.commit(resume_at).await.unwrap();
    let resumed = peer
        .recurring_state(&key)
        .await
        .unwrap()
        .unwrap()
        .next_due
        .unwrap();
    assert!(resumed > resume_at);
    assert_eq!(resumed, before.next_due.unwrap() + TimeDelta::minutes(3));
    assert_eq!(
        scheduler
            .run_at(10, 10, resume_at)
            .await
            .unwrap()
            .occurrences,
        1
    );
    let after = peer.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(after.next_due, Some(resumed));
    assert!(after.trigger_requested_at.is_none());
    assert_eq!(
        envelopes(&pool)
            .await
            .iter()
            .filter(|message| message.created_at() == manual_at)
            .count(),
        2
    );
    assert_eq!(
        scheduler
            .run_at(10, 10, resume_at)
            .await
            .unwrap()
            .occurrences,
        1
    );
    assert_eq!(
        peer.recurring_state(&key)
            .await
            .unwrap()
            .unwrap()
            .pending_jobs
            .len(),
        2
    );
    assert_eq!(
        scheduler
            .run_at(10, 10, resume_at)
            .await
            .unwrap()
            .occurrences,
        0
    );
    peer_pool.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn unknown_recurring_controls_are_typed_errors(pool: PgPool) {
    let store = Store::new(pool);
    let unknown = key("tenant", "missing");
    let mut tx = store.begin().await.unwrap();
    assert!(matches!(
        tx.pause_recurring(&unknown).await,
        Err(Error::UnknownSchedule)
    ));
    tx.rollback().await.unwrap();
    let mut tx = store.begin().await.unwrap();
    assert!(matches!(
        tx.resume_recurring(&unknown).await,
        Err(Error::UnknownSchedule)
    ));
    tx.rollback().await.unwrap();
    let mut tx = store.begin().await.unwrap();
    assert!(matches!(
        tx.trigger_recurring(&unknown).await,
        Err(Error::UnknownSchedule)
    ));
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn run_once_uses_database_clock_and_respects_future_occurrences(pool: PgPool) {
    let store = Store::new(pool.clone());
    let database_now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    register(
        &store,
        &schedule(
            "a",
            "due",
            database_now - TimeDelta::seconds(2),
            MissedTickPolicy::SkipMissed,
        ),
    )
    .await;
    register(
        &store,
        &schedule(
            "a",
            "future",
            database_now + TimeDelta::days(1),
            MissedTickPolicy::SkipMissed,
        ),
    )
    .await;
    let page = RecurringScheduler::new(store)
        .run_once(10, 10)
        .await
        .unwrap();
    assert_eq!(page.schedules, 1);
    assert_eq!(page.occurrences, 1);
    assert!(envelopes(&pool).await[0].created_at() < database_now);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn skip_missed_jumps_arithmetically_and_preserves_original_occurrence(pool: PgPool) {
    let store = Store::new(pool.clone());
    let first = now() - TimeDelta::days(3650);
    let definition = RecurringSchedule::new(
        key("a", "fast"),
        first,
        Duration::from_millis(1),
        MissedTickPolicy::SkipMissed,
        &Tick(3),
        &[Delivery::new(DeliveryKind::Local, "ticks", first)],
    )
    .unwrap();
    register(&store, &definition).await;
    let scheduler = RecurringScheduler::new(store);
    let page = scheduler
        .run_at(10, 100, now() + TimeDelta::microseconds(500))
        .await
        .unwrap();
    assert_eq!(page.occurrences, 1);
    assert!(page.failures.is_empty());
    let messages = envelopes(&pool).await;
    assert_eq!(messages[0].created_at(), first);
    assert_eq!(messages[0].decode::<Tick>().unwrap().0, 3);
    let next: DateTime<Utc> = sqlx::query_scalar("SELECT next_due FROM raddle_recurring")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(next, now() + TimeDelta::milliseconds(1));
    assert_eq!(
        scheduler.run_at(10, 100, now()).await.unwrap().occurrences,
        0
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn bounded_catch_up_respects_total_page_and_idempotent_registration(pool: PgPool) {
    let store = Store::new(pool.clone());
    let definition = schedule(
        "a",
        "backlog",
        now() - TimeDelta::seconds(20),
        MissedTickPolicy::CatchUp { max_occurrences: 3 },
    );
    register(&store, &definition).await;
    let scheduler = RecurringScheduler::new(store.clone());
    assert_eq!(
        scheduler.run_at(256, 2, now()).await.unwrap().occurrences,
        2
    );
    register(&store, &definition).await;
    let page = scheduler.run_at(256, 100, now()).await.unwrap();
    assert_eq!(page.schedules, 1);
    assert_eq!(page.occurrences, 3);
    let messages = envelopes(&pool).await;
    assert_eq!(messages.len(), 5);
    assert_eq!(messages[4].created_at(), now() - TimeDelta::seconds(16));
    let mut scope = store.begin().await.unwrap();
    assert!(matches!(
        scope
            .register_recurring(&schedule(
                "a",
                "backlog",
                now(),
                MissedTickPolicy::SkipMissed
            ))
            .await,
        Err(Error::IdentityConflict)
    ));
    assert!(matches!(
        scope.commit(now()).await,
        Err(Error::RollbackOnly)
    ));
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn failed_schedule_rolls_back_whole_catch_up_and_other_tenants_continue(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.set_capacity("blocked", 1).await.unwrap();
    register(
        &store,
        &schedule(
            "blocked",
            "blocked",
            now() - TimeDelta::seconds(2),
            MissedTickPolicy::CatchUp { max_occurrences: 3 },
        ),
    )
    .await;
    register(
        &store,
        &schedule(
            "before",
            "valid",
            now() - TimeDelta::seconds(3),
            MissedTickPolicy::SkipMissed,
        ),
    )
    .await;
    register(
        &store,
        &schedule(
            "after",
            "valid",
            now() - TimeDelta::seconds(1),
            MissedTickPolicy::SkipMissed,
        ),
    )
    .await;
    let original_incarnation: Uuid =
        sqlx::query_scalar("SELECT incarnation FROM raddle_recurring WHERE tenant='blocked'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let scheduler = RecurringScheduler::new(store.clone());
    let page = scheduler.run_at(10, 20, now()).await.unwrap();
    assert_eq!(page.schedules, 3);
    assert_eq!(page.occurrences, 2);
    assert_eq!(page.failures.len(), 1);
    assert_eq!(page.failures[0].classification, "capacity");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE tenant='blocked'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, DateTime<Utc>>(
            "SELECT next_due FROM raddle_recurring WHERE tenant='blocked'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        now() - TimeDelta::seconds(2)
    );
    store.set_capacity("blocked", 100).await.unwrap();
    let retry = scheduler
        .run_at(10, 20, now() + TimeDelta::seconds(31))
        .await
        .unwrap();
    assert!(retry.failures.is_empty());
    let bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT envelope FROM raddle_jobs WHERE tenant='blocked' ORDER BY available_at LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let message = Envelope::from_slice(&bytes, Default::default()).unwrap();
    let occurrence = now() - TimeDelta::seconds(2);
    assert_eq!(message.created_at(), occurrence);
    let mut digest = Sha256::new();
    digest.update(original_incarnation.as_bytes());
    digest.update(occurrence.timestamp_micros().to_be_bytes());
    let digest = digest.finalize();
    let mut id = [0; 16];
    id.copy_from_slice(&digest[..16]);
    id[6] = (id[6] & 15) | 128;
    id[8] = (id[8] & 63) | 128;
    assert_eq!(message.id(), Uuid::from_bytes(id));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_jobs WHERE tenant='before' AND available_at=$1"
        )
        .bind(now() - TimeDelta::seconds(3))
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn skip_missed_retry_keeps_original_due_when_clock_advances(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.set_capacity("a", 1).await.unwrap();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage(
            "seed",
            "a",
            &Envelope::encode(&Tick(0)).unwrap(),
            &[Delivery::new(DeliveryKind::Remote, "seed", now())],
        )
        .await
        .unwrap();
    scope.commit(now()).await.unwrap();
    let first = now() - TimeDelta::days(1);
    register(
        &store,
        &schedule("a", "skip", first, MissedTickPolicy::SkipMissed),
    )
    .await;
    let scheduler = RecurringScheduler::new(store.clone());
    assert_eq!(
        scheduler.run_at(1, 1, now()).await.unwrap().failures.len(),
        1
    );
    store.set_capacity("a", 2).await.unwrap();
    let retry = scheduler
        .run_at(1, 1, now() + TimeDelta::seconds(31))
        .await
        .unwrap();
    assert_eq!(retry.occurrences, 1);
    let bytes: Vec<u8> =
        sqlx::query_scalar("SELECT envelope FROM raddle_jobs WHERE source='clock'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        Envelope::from_slice(&bytes, Default::default())
            .unwrap()
            .created_at(),
        first
    );
    assert_eq!(
        sqlx::query_scalar::<_, DateTime<Utc>>("SELECT next_due FROM raddle_recurring")
            .fetch_one(&pool)
            .await
            .unwrap(),
        now() + TimeDelta::seconds(32)
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn malformed_schedule_is_isolated_with_retry_diagnostics(pool: PgPool) {
    let store = Store::new(pool.clone());
    for name in ["a.bad", "b.good", "c.bad"] {
        register(
            &store,
            &schedule("same", name, now(), MissedTickPolicy::SkipMissed),
        )
        .await;
    }
    sqlx::query("UPDATE raddle_recurring SET deliveries='{}' WHERE name <> 'b.good'")
        .execute(&pool)
        .await
        .unwrap();
    let scheduler = RecurringScheduler::new(store.clone());
    let page = scheduler.run_at(3, 3, now()).await.unwrap();
    assert_eq!(page.schedules, 3);
    assert_eq!(page.occurrences, 1);
    assert_eq!(page.failures.len(), 2);
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_recurring WHERE last_error='invalid-schedule' AND retry_after IS NOT NULL").fetch_one(&pool).await.unwrap(), 2);
    // Fixing only failed definitions never resets the successful occurrence.
    let mut scope = store.begin().await.unwrap();
    for name in ["a.bad", "c.bad"] {
        assert!(
            scope
                .update_recurring(&schedule("same", name, now(), MissedTickPolicy::SkipMissed))
                .await
                .unwrap()
        );
    }
    scope.commit(now()).await.unwrap();
    assert_eq!(scheduler.run_at(3, 3, now()).await.unwrap().occurrences, 2);
    assert_eq!(envelopes(&pool).await.len(), 3);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn cancellation_replacement_and_registration_share_application_transaction(pool: PgPool) {
    let store = Store::new(pool.clone());
    let definition = schedule("a", "clock", now(), MissedTickPolicy::SkipMissed);
    let mut scope = store.begin().await.unwrap();
    scope.register_recurring(&definition).await.unwrap();
    scope.rollback().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_recurring")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    register(&store, &definition).await;
    let scheduler = RecurringScheduler::new(store.clone());
    assert_eq!(scheduler.run_at(1, 1, now()).await.unwrap().occurrences, 1);
    let mut scope = store.begin().await.unwrap();
    assert!(scope.cancel_recurring(&key("a", "clock")).await.unwrap());
    scope.commit(now()).await.unwrap();
    register(&store, &definition).await;
    assert_eq!(
        scheduler
            .run_at(1, 1, now() + TimeDelta::seconds(10))
            .await
            .unwrap()
            .occurrences,
        0
    );
    let mut scope = store.begin().await.unwrap();
    assert!(scope.update_recurring(&definition).await.unwrap());
    scope.commit(now()).await.unwrap();
    assert_eq!(scheduler.run_at(1, 1, now()).await.unwrap().occurrences, 1);
    let messages = envelopes(&pool).await;
    assert_eq!(messages.len(), 2);
    assert_ne!(messages[0].id(), messages[1].id());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn concurrent_schedulers_and_locked_updates_do_not_duplicate_occurrences(pool: PgPool) {
    let store = Store::new(pool.clone());
    register(
        &store,
        &schedule("a", "clock", now(), MissedTickPolicy::SkipMissed),
    )
    .await;
    let scheduler = RecurringScheduler::new(store.clone());
    let (a, b) = tokio::join!(scheduler.run_at(1, 1, now()), scheduler.run_at(1, 1, now()));
    assert_eq!(a.unwrap().occurrences + b.unwrap().occurrences, 1);
    let mut update = store.begin().await.unwrap();
    update
        .update_recurring(&schedule(
            "a",
            "clock",
            now() + TimeDelta::seconds(1),
            MissedTickPolicy::SkipMissed,
        ))
        .await
        .unwrap();
    // A dispatch page never waits behind configuration locks.
    assert_eq!(
        scheduler
            .run_at(10, 10, now() + TimeDelta::seconds(2))
            .await
            .unwrap()
            .schedules,
        0
    );
    update.cancel_recurring(&key("a", "clock")).await.unwrap();
    update.commit(now()).await.unwrap();
    assert_eq!(
        scheduler
            .run_at(10, 10, now() + TimeDelta::seconds(2))
            .await
            .unwrap()
            .schedules,
        0
    );
    assert_eq!(envelopes(&pool).await.len(), 1);
}

#[test]
fn invalid_intervals_policies_and_overflow_fail_closed() {
    let routes = [Delivery::new(DeliveryKind::Local, "ticks", now())];
    for interval in [
        Duration::ZERO,
        Duration::from_nanos(1_000_001),
        Duration::MAX,
    ] {
        assert!(
            RecurringSchedule::new(
                key("a", "clock"),
                now(),
                interval,
                MissedTickPolicy::SkipMissed,
                &Tick(1),
                &routes
            )
            .is_err()
        );
    }
    assert!(
        RecurringSchedule::new(
            key("a", "clock"),
            DateTime::<Utc>::MAX_UTC,
            Duration::from_secs(1),
            MissedTickPolicy::SkipMissed,
            &Tick(1),
            &routes
        )
        .is_err()
    );
    assert!(
        RecurringSchedule::new(
            key("a", "clock"),
            now(),
            Duration::from_secs(1),
            MissedTickPolicy::CatchUp { max_occurrences: 0 },
            &Tick(1),
            &routes
        )
        .is_err()
    );
    assert!(
        RecurringSchedule::new(
            key("a", "clock"),
            now(),
            Duration::from_secs(1),
            MissedTickPolicy::SkipMissed,
            &Tick(1),
            &[]
        )
        .is_err()
    );
    assert!(ScheduleKey::new("", "clock", "x").is_err());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn cancelling_registration_during_hash_verification_poisoned_the_borrowed_scope(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    let definition = schedule("a", "clock", now(), MissedTickPolicy::SkipMissed);
    register(&store, &definition).await;
    sqlx::query("CREATE TABLE recurring_business_effects(value integer)")
        .execute(&pool)
        .await
        .unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("SELECT name FROM raddle_recurring WHERE tenant='a' FOR UPDATE")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    let backend: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(scope.connection())
        .await
        .unwrap();
    sqlx::query("INSERT INTO recurring_business_effects VALUES(1)")
        .execute(scope.connection())
        .await
        .unwrap();
    // ON CONFLICT DO NOTHING completes against the committed tuple. The second
    // statement, SELECT definition_hash ... FOR UPDATE, waits on our row lock.
    assert!(
        tokio::time::timeout(
            Duration::from_secs(1),
            scope.register_recurring(&definition)
        )
        .await
        .is_err()
    );
    let (query, waiting): (String, Option<String>) =
        sqlx::query_as("SELECT query,wait_event_type FROM pg_stat_activity WHERE pid=$1")
            .bind(backend)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        query.starts_with("SELECT definition_hash"),
        "cancellation must reach the hash-verification statement"
    );
    assert_eq!(waiting.as_deref(), Some("Lock"));
    blocker.rollback().await.unwrap();
    assert!(matches!(
        scope.commit(now()).await,
        Err(Error::RollbackOnly)
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM recurring_business_effects")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_recurring")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

fn assert_serialization_failure(error: Error) {
    match error {
        Error::Database(sqlx::Error::Database(error)) => {
            assert_eq!(error.code().as_deref(), Some("40001"));
        }
        error => panic!("expected PostgreSQL serialization failure, got {error:?}"),
    }
}

async fn configuration(pool: &PgPool, key: &ScheduleKey) -> (Uuid, DateTime<Utc>, bool, Vec<u8>) {
    sqlx::query_as("SELECT incarnation,next_due,cancelled,definition_hash FROM raddle_recurring WHERE tenant=$1 AND source=$2 AND name=$3")
        .bind(key.tenant()).bind(key.source()).bind(key.name())
        .fetch_one(pool).await.unwrap()
}

async fn register_read_committed(pool: &PgPool, definition: &RecurringSchedule) {
    let transaction = pool
        .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap();
    let mut retry = Scope::enroll(transaction);
    retry.register_recurring(definition).await.unwrap();
    retry.commit(now()).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn repeatable_read_registration_rejects_an_identity_inserted_after_its_snapshot(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    let definition = schedule(
        "a",
        "clock",
        now() - TimeDelta::seconds(5),
        MissedTickPolicy::SkipMissed,
    );
    let transaction = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap();
    let mut stale = Scope::enroll(transaction);
    let existed: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM raddle_recurring WHERE tenant='a' AND name='clock')",
    )
    .fetch_one(stale.connection())
    .await
    .unwrap();
    assert!(!existed);

    register(&store, &definition).await;
    let scheduler = RecurringScheduler::new(store.clone());
    assert_eq!(scheduler.run_at(1, 1, now()).await.unwrap().occurrences, 1);
    let advanced = configuration(&pool, &key("a", "clock")).await;
    assert_eq!(advanced.1, now() + TimeDelta::seconds(1));
    register(
        &store,
        &schedule("other", "healthy", now(), MissedTickPolicy::SkipMissed),
    )
    .await;

    assert_serialization_failure(stale.register_recurring(&definition).await.unwrap_err());
    assert!(matches!(
        stale.commit(now()).await,
        Err(Error::RollbackOnly)
    ));
    assert_eq!(configuration(&pool, &key("a", "clock")).await, advanced);
    // Retry the whole transaction at Read Committed, not the failed statement.
    register_read_committed(&pool, &definition).await;
    assert_eq!(configuration(&pool, &key("a", "clock")).await, advanced);
    let page = scheduler.run_at(10, 10, now()).await.unwrap();
    assert_eq!(page.schedules, 1);
    assert_eq!(page.occurrences, 1);
    assert!(page.failures.is_empty());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE tenant='a'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE tenant='other'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn repeatable_read_stale_configuration_commands_cannot_mutate_a_new_incarnation(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    let scheduler = RecurringScheduler::new(store.clone());
    sqlx::query("CREATE TABLE recurring_configuration_effects(operation text)")
        .execute(&pool)
        .await
        .unwrap();
    for (index, operation) in ["register", "replace", "cancel"].into_iter().enumerate() {
        let schedule_key = key("a", operation);
        let original = schedule(
            "a",
            operation,
            now() - TimeDelta::seconds(30),
            MissedTickPolicy::CatchUp { max_occurrences: 2 },
        );
        register(&store, &original).await;
        let transaction = pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await
            .unwrap();
        let mut stale = Scope::enroll(transaction);
        // This read fixes the snapshot but deliberately takes no row lock.
        let original_incarnation: Uuid = sqlx::query_scalar(
            "SELECT incarnation FROM raddle_recurring WHERE tenant='a' AND name=$1",
        )
        .bind(operation)
        .fetch_one(stale.connection())
        .await
        .unwrap();
        sqlx::query("INSERT INTO recurring_configuration_effects VALUES($1)")
            .bind(operation)
            .execute(stale.connection())
            .await
            .unwrap();

        let replacement = schedule(
            "a",
            operation,
            now() - TimeDelta::seconds(5),
            MissedTickPolicy::SkipMissed,
        );
        let mut concurrent = store.begin().await.unwrap();
        assert!(concurrent.update_recurring(&replacement).await.unwrap());
        concurrent.commit(now()).await.unwrap();
        assert_eq!(
            scheduler.run_at(10, 10, now()).await.unwrap().occurrences,
            1
        );
        let advanced = configuration(&pool, &schedule_key).await;
        assert_ne!(advanced.0, original_incarnation);
        assert_eq!(advanced.1, now() + TimeDelta::seconds(1));
        assert!(!advanced.2);
        register(
            &store,
            &schedule("other", operation, now(), MissedTickPolicy::SkipMissed),
        )
        .await;

        let failure = match operation {
            "register" => stale.register_recurring(&original).await.unwrap_err(),
            "replace" => stale.update_recurring(&original).await.unwrap_err(),
            "cancel" => stale.cancel_recurring(&schedule_key).await.unwrap_err(),
            _ => unreachable!(),
        };
        assert_serialization_failure(failure);
        assert!(matches!(
            stale.commit(now()).await,
            Err(Error::RollbackOnly)
        ));
        assert_eq!(configuration(&pool, &schedule_key).await, advanced);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM recurring_configuration_effects")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        // Equivalent fresh registration preserves the new definition's progress;
        // a caller must not blindly replay the stale replacement/cancellation.
        register_read_committed(&pool, &replacement).await;
        assert_eq!(configuration(&pool, &schedule_key).await, advanced);
        let page = scheduler.run_at(10, 10, now()).await.unwrap();
        assert_eq!(page.schedules, 1);
        assert_eq!(page.occurrences, 1);
        assert!(page.failures.is_empty());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE tenant='a'")
                .fetch_one(&pool)
                .await
                .unwrap(),
            (index + 1) as i64
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE tenant='other'")
                .fetch_one(&pool)
                .await
                .unwrap(),
            (index + 1) as i64
        );
    }
}
