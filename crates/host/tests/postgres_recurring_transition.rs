//! Rolling a persisted cron from scheduled custody to a leased timer.
#![allow(clippy::unwrap_used)]

use std::{borrow::Cow, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, HostError, RuntimeMode, ServiceFailure};
use raddle_postgres::{
    CronExecutionPath, CronSchedule, Delivery, DeliveryKind, Error, RecurringOccurrence,
    RecurringSchedule, RecurringScheduler, ScheduleKey, Store,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, Node},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgListener};
use tokio::time::timeout;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(20);
const AGENT: &str = "timer.rollup";

#[derive(Serialize, Deserialize)]
struct Tick(u32);
impl WireMessage for Tick {
    const NAME: &'static str = "rollup.tick";
    const VERSION: u32 = 1;
}

async fn coordinator(pool: &PgPool) -> (Cluster, Node, Node) {
    let options = ClusterOptions::new(
        "transition",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new(AGENT, "worker").unwrap(),
            AgentSpec::new("other", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(10),
    )
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let leader = cluster.register("leader", &["worker"]).await.unwrap();
    let member = cluster.register("serving", &["worker"]).await.unwrap();
    (cluster, leader, member)
}

fn definition(key: &ScheduleKey, after: DateTime<Utc>) -> RecurringSchedule {
    RecurringSchedule::cron(
        key.clone(),
        after,
        CronSchedule::new("*/5 * * * * *", None).unwrap(),
        &Tick(7),
        &[Delivery::new(DeliveryKind::Local, "ticks", after)],
    )
    .unwrap()
    .prescheduled()
    .unwrap()
    .with_occurrence_attribution()
    .unwrap()
}

async fn register(store: &Store, definition: &RecurringSchedule) {
    let mut scope = store.begin().await.unwrap();
    scope.register_recurring(definition).await.unwrap();
    scope.commit(Utc::now()).await.unwrap();
}

// Previous scheduler's candidate predicate, restricted to this fixture's
// single key and first page. Manual dispatch still decodes a non-null next_due.
async fn previous_candidate(
    pool: &PgPool,
    now: DateTime<Utc>,
) -> Option<(DateTime<Utc>, Option<Uuid>)> {
    sqlx::query_as(
        "SELECT next_due,trigger_id FROM raddle_recurring r
         CROSS JOIN LATERAL (
            SELECT preschedule AND EXISTS (
                SELECT 1 FROM unnest(pending_jobs) AS pending(job_id)
                 WHERE NOT EXISTS (SELECT 1 FROM raddle_jobs j WHERE j.id=pending.job_id)
            ) AS missing
         ) inventory
         CROSS JOIN LATERAL (
            SELECT CASE
                WHEN preschedule AND (cardinality(pending_jobs)=0 OR pending_needs_repair OR inventory.missing)
                    THEN LEAST(next_due,pending_work_at,$1)
                WHEN next_due <= $1 THEN next_due
            END AS cadence_at,
            CASE WHEN trigger_requested_at <= $1 THEN trigger_requested_at END AS manual_at
         ) work
         WHERE NOT cancelled AND paused_at IS NULL
           AND (work.cadence_at IS NOT NULL OR work.manual_at IS NOT NULL)
           AND (retry_after IS NULL OR retry_after <= $1)
           AND tenant='north' AND source='app' AND name='rollup'
         LIMIT 1 FOR UPDATE OF r SKIP LOCKED",
    ).bind(now).fetch_optional(pool).await.unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn balanced_start_withdraws_the_old_booking_and_preserves_the_manual_identity(pool: PgPool) {
    let mut old = sqlx::migrate!("../postgres/migrations");
    old.migrations = Cow::Owned(
        old.iter()
            .filter(|m| m.version < 20261229020000)
            .cloned()
            .collect(),
    );
    old.run(&pool).await.unwrap();
    let key = ScheduleKey::new("north", "app", "rollup").unwrap();
    let store = Store::new(pool.clone());
    let definition = definition(&key, Utc::now() + TimeDelta::seconds(6));
    register(&store, &definition).await;
    let due: DateTime<Utc> = sqlx::query_scalar("SELECT next_due FROM raddle_recurring")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut old_scope = store.begin().await.unwrap();
    let booked = old_scope.recurring_timer_envelope(&key, due).await.unwrap();
    let jobs = old_scope
        .stage(
            key.source(),
            key.tenant(),
            &booked,
            &[Delivery::new(DeliveryKind::Local, "ticks", due)],
        )
        .await
        .unwrap();
    sqlx::query("UPDATE raddle_recurring SET pending_jobs=$1,pending_work_at=NULL")
        .bind(&jobs)
        .execute(old_scope.connection())
        .await
        .unwrap();
    assert!(old_scope.trigger_recurring(&key).await.unwrap());
    old_scope.commit(Utc::now()).await.unwrap();
    let (requested, id): (DateTime<Utc>, Uuid) =
        sqlx::query_as("SELECT trigger_requested_at,trigger_id FROM raddle_recurring")
            .fetch_one(&pool)
            .await
            .unwrap();
    store.migrate().await.unwrap();
    let (cluster, operator, member) = coordinator(&pool).await;
    let leader = cluster
        .acquire_leadership(&operator)
        .await
        .unwrap()
        .unwrap();
    let peer = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let scheduler = RecurringScheduler::new(Store::new(peer.clone()));
    let mut listener = PgListener::connect_with(&peer).await.unwrap();
    listener.listen("adopted").await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE effects(id uuid, due timestamptz, observed timestamptz DEFAULT clock_timestamp());
         CREATE FUNCTION adopted() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_notify('adopted',''); RETURN NEW; END; $$;
         CREATE TRIGGER adopted AFTER UPDATE ON raddle_recurring FOR EACH ROW
         WHEN (OLD.timer_after IS NULL AND NEW.timer_after IS NOT NULL) EXECUTE FUNCTION adopted();"
    ).execute(&pool).await.unwrap();
    let mut solo = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
    assert!(matches!(
        solo.postgres_startable_recurring_timer(
            cluster.clone(),
            member.clone(),
            AGENT,
            key.clone(),
            store.clone(),
            |_, _| Box::pin(async { Ok(()) })
        ),
        Err(HostError::ModeDisallows { .. })
    ));
    let mut host = Host::new(WAIT).unwrap();
    let (done, mut fired) = tokio::sync::mpsc::unbounded_channel();
    let start = host
        .postgres_startable_recurring_timer(
            cluster.clone(),
            member.clone(),
            AGENT,
            key.clone(),
            store.clone(),
            move |envelope, scope| {
                let done = done.clone();
                Box::pin(async move {
                    let occurrence = RecurringOccurrence::from_envelope(&envelope).unwrap();
                    sqlx::query("INSERT INTO effects(id,due) VALUES($1,$2)")
                        .bind(occurrence.id)
                        .bind(occurrence.occurred_at)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    done.send(envelope).unwrap();
                    Ok(())
                })
            },
        )
        .unwrap();
    let stop = host.handle();
    let run = tokio::spawn(host.run());
    let mut locked = pool.begin().await.unwrap();
    sqlx::query("SELECT name FROM raddle_recurring FOR UPDATE")
        .execute(&mut *locked)
        .await
        .unwrap();
    assert!(start.request(&leader).await.unwrap());
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().schedules, 0);
    locked.commit().await.unwrap();
    timeout(WAIT, listener.recv()).await.unwrap().unwrap();
    assert!(Utc::now() < due);
    register(&store, &definition).await;
    let state = store.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(state.execution_path, CronExecutionPath::Timer);
    assert_eq!(state.timer_agent.as_deref(), Some(AGENT));
    assert_eq!(state.next_due, Some(due));
    assert_eq!(state.trigger_requested_at, Some(requested));
    assert!(state.pending_jobs.is_empty());
    assert_eq!(previous_candidate(&peer, due).await.unwrap().1, Some(id));
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    let rows: Vec<(Uuid, DateTime<Utc>)> =
        sqlx::query_as("SELECT message_id,available_at FROM raddle_jobs")
            .fetch_all(&peer)
            .await
            .unwrap();
    assert_eq!(rows, [(id, requested)]);
    assert!(
        previous_candidate(&peer, due + TimeDelta::days(1))
            .await
            .is_none()
    );
    assert_eq!(
        scheduler
            .run_at(1, 1, due + TimeDelta::days(1))
            .await
            .unwrap()
            .schedules,
        0
    );
    let tick: Envelope = timeout(WAIT, fired.recv()).await.unwrap().unwrap();
    assert_eq!(tick.to_vec().unwrap(), booked.to_vec().unwrap());
    stop.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();
    let effects: Vec<(Uuid, DateTime<Utc>, DateTime<Utc>)> =
        sqlx::query_as("SELECT * FROM effects")
            .fetch_all(&peer)
            .await
            .unwrap();
    assert_eq!(effects.len(), 1);
    assert_eq!((effects[0].0, effects[0].1), (booked.id(), due));
    assert!(effects[0].2 >= due);
    eprintln!(
        "timer SQL effect {} ms after the registered due time",
        (effects[0].2 - due).num_milliseconds()
    );
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().schedules, 0);
    let remaining: Vec<Uuid> = sqlx::query_scalar("SELECT message_id FROM raddle_jobs")
        .fetch_all(&peer)
        .await
        .unwrap();
    assert_eq!(remaining, [id]);
    drop(listener);
    peer.close().await;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn shutdown_observes_a_failed_adoption_commit(pool: PgPool) {
    let key = ScheduleKey::new("north", "app", "rollup").unwrap();
    let store = Store::new(pool.clone());
    register(
        &store,
        &definition(&key, Utc::now() + TimeDelta::minutes(1)),
    )
    .await;
    let scheduler = RecurringScheduler::new(store.clone());
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    let booked = store.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(booked.pending_jobs.len(), 1);
    let (cluster, operator, member) = coordinator(&pool).await;
    let leader = cluster
        .acquire_leadership(&operator)
        .await
        .unwrap()
        .unwrap();
    // A deferred trigger blocks only after PostgreSQL has received COMMIT.
    sqlx::raw_sql(
        "CREATE FUNCTION reject_adoption() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(3402);
             RAISE EXCEPTION 'adoption commit refused';
         END; $$;
         CREATE CONSTRAINT TRIGGER reject_adoption AFTER UPDATE ON raddle_recurring
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
         WHEN (NEW.timer_after IS NOT NULL) EXECUTE FUNCTION reject_adoption();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(3402)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let mut host = Host::new(WAIT).unwrap();
    let start = host
        .postgres_startable_recurring_timer(
            cluster,
            member,
            AGENT,
            key.clone(),
            store.clone(),
            |_, _| Box::pin(async { Ok(()) }),
        )
        .unwrap();
    let stop = host.handle();
    let mut run = tokio::spawn(host.run());
    assert!(start.request(&leader).await.unwrap());
    timeout(WAIT, async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory'
                 AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))",
            )
            .fetch_one(&mut *gate)
            .await
            .unwrap();
            if blocked {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stop.shutdown();
    assert!(timeout(Duration::from_millis(100), &mut run).await.is_err());
    gate.rollback().await.unwrap();
    assert!(matches!(
        timeout(WAIT, run).await.unwrap().unwrap(),
        Err(HostError::ServiceFailed {
            failure: ServiceFailure::Transient,
            ..
        })
    ));
    let state = store.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(state.execution_path, CronExecutionPath::ScheduledMessages);
    assert_eq!(state.pending_jobs, booked.pending_jobs);
    assert_eq!(state.next_due, booked.next_due);
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().schedules, 0);
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn a_committed_tick_fences_duplicate_callbacks_for_the_same_assignment(pool: PgPool) {
    let key = ScheduleKey::new("north", "app", "rollup").unwrap();
    let store = Store::new(pool.clone());
    let (cluster, _, member) = coordinator(&pool).await;
    let lease = cluster.acquire(&member, AGENT).await.unwrap().unwrap();
    assert!(matches!(
        store.adopt_recurring_timer(&key, &cluster, &lease).await,
        Err(Error::UnknownSchedule)
    ));
    register(
        &store,
        &definition(&key, Utc::now() + TimeDelta::seconds(1)),
    )
    .await;
    let timer = store
        .adopt_recurring_timer(&key, &cluster, &lease)
        .await
        .unwrap();
    let duplicate = store
        .adopt_recurring_timer(&key, &cluster, &lease)
        .await
        .unwrap();
    let due = timer.first_due();
    assert_eq!(due, duplicate.first_due());
    let early = timer.begin_occurrence(due);
    tokio::pin!(early);
    assert!(
        timeout(Duration::from_millis(100), &mut early)
            .await
            .is_err()
    );
    // Neither the schedule nor the namespace stays locked during the wait.
    let mut competing = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM raddle_cluster_namespaces, raddle_recurring FOR UPDATE NOWAIT")
        .execute(&mut *competing)
        .await
        .unwrap();
    competing.rollback().await.unwrap();
    let (first, mut transaction) = timeout(WAIT, early).await.unwrap().unwrap().unwrap();
    let observed: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(transaction.connection())
        .await
        .unwrap();
    assert!(observed >= due);
    assert_eq!(
        RecurringOccurrence::from_envelope(&first)
            .unwrap()
            .occurred_at,
        due
    );
    transaction.rollback().await.unwrap();
    let mut busy = store.begin().await.unwrap();
    busy.enforce_agent(&cluster, &lease).await.unwrap();
    let retry = duplicate.begin_occurrence(due);
    tokio::pin!(retry);
    assert!(
        timeout(Duration::from_millis(100), &mut retry)
            .await
            .is_err()
    );
    busy.rollback().await.unwrap();
    let (second, transaction) = timeout(WAIT, retry).await.unwrap().unwrap().unwrap();
    assert_eq!(first.id(), second.id());
    transaction.commit(Utc::now()).await.unwrap();
    assert!(timer.begin_occurrence(due).await.unwrap().is_none());
    let mut scope = store.begin().await.unwrap();
    scope.cancel_recurring(&key).await.unwrap();
    scope.commit(Utc::now()).await.unwrap();
    assert!(matches!(
        timer.begin_occurrence(due).await,
        Err(Error::ScheduleCancelled)
    ));
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn adoption_preserves_due_repairs_until_the_scheduler_restores_custody(pool: PgPool) {
    let key = ScheduleKey::new("north", "app", "rollup").unwrap();
    let store = Store::new(pool.clone());
    let (cluster, _, member) = coordinator(&pool).await;
    let lease = cluster.acquire(&member, AGENT).await.unwrap().unwrap();
    register(
        &store,
        &definition(&key, Utc::now() - TimeDelta::seconds(10)),
    )
    .await;
    let scheduler = RecurringScheduler::new(store.clone());
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    let booking = || {
        sqlx::query_as::<_, (Uuid, DateTime<Utc>)>(
            "SELECT message_id,available_at FROM raddle_jobs",
        )
        .fetch_all(&pool)
    };
    let original = booking().await.unwrap();
    assert_eq!(original.len(), 1);
    for explicit in [true, false] {
        let mut scope = store.begin().await.unwrap();
        if explicit {
            assert_eq!(
                scope
                    .cancel_pending_recurring_occurrence(&key)
                    .await
                    .unwrap(),
                1
            );
        } else {
            sqlx::query("DELETE FROM raddle_jobs")
                .execute(scope.connection())
                .await
                .unwrap();
        }
        scope.commit(Utc::now()).await.unwrap();
        assert!(matches!(
            store.adopt_recurring_timer(&key, &cluster, &lease).await,
            Err(Error::Invalid(
                "repair due recurring booking before timer adoption"
            ))
        ));
        let state = store.recurring_state(&key).await.unwrap().unwrap();
        assert_eq!(state.execution_path, CronExecutionPath::ScheduledMessages);
        assert_eq!(state.next_due, Some(original[0].1));
        assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
        assert_eq!(booking().await.unwrap(), original);
    }
    let timer = store
        .adopt_recurring_timer(&key, &cluster, &lease)
        .await
        .unwrap();
    assert!(timer.first_due() > original[0].1);
    assert_eq!(booking().await.unwrap(), original);
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn timer_keeps_started_custody_and_rechecks_assignment_pause_and_replacement(pool: PgPool) {
    let key = ScheduleKey::new("north", "app", "rollup").unwrap();
    let store = Store::new(pool.clone());
    let definition = definition(&key, Utc::now() - TimeDelta::seconds(10));
    register(&store, &definition).await;
    let scheduler = RecurringScheduler::new(store.clone());
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    let active = store
        .claim(DeliveryKind::Local, 1, WAIT, Utc::now())
        .await
        .unwrap()
        .pop()
        .unwrap();
    // Move the scheduler's authoritative clock forward so the successor
    // cannot become due while this test is acquiring the lease.
    assert_eq!(
        scheduler
            .run_at(1, 1, Utc::now() + TimeDelta::minutes(2))
            .await
            .unwrap()
            .occurrences,
        1
    );
    let (cluster, operator, member) = coordinator(&pool).await;
    let leader = cluster
        .acquire_leadership(&operator)
        .await
        .unwrap()
        .unwrap();
    let acquire = || cluster.acquire_for_start(&leader, &member, AGENT);
    let lease = acquire().await.unwrap().unwrap();
    assert!(matches!(
        store.adopt_recurring_timer(&key, &cluster, &leader).await,
        Err(Error::Invalid(_))
    ));
    let timer = store
        .adopt_recurring_timer(&key, &cluster, &lease)
        .await
        .unwrap();
    let jobs: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM raddle_jobs")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(jobs, [active.id()]);
    store.complete(&active, Utc::now()).await.unwrap();
    let other = cluster
        .acquire_for_start(&leader, &member, "other")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.adopt_recurring_timer(&key, &cluster, &other).await,
        Err(Error::IdentityConflict)
    ));
    cluster.release(&lease).await.unwrap();
    let successor = acquire().await.unwrap().unwrap();
    assert!(successor.epoch() > lease.epoch());
    assert!(matches!(
        timer.begin_occurrence(timer.first_due()).await,
        Err(Error::Cluster(ClusterError::StaleLease))
    ));
    let mut pause = store.begin().await.unwrap();
    assert!(pause.pause_recurring(&key).await.unwrap());
    pause.commit(Utc::now()).await.unwrap();
    let timer = store
        .adopt_recurring_timer(&key, &cluster, &successor)
        .await
        .unwrap();
    assert!(
        store
            .recurring_state(&key)
            .await
            .unwrap()
            .unwrap()
            .next_due
            .is_none()
    );
    let mut resume = store.begin().await.unwrap();
    let resumed = timer.first_due() + TimeDelta::seconds(15);
    assert!(resume.resume_recurring_at(&key, resumed).await.unwrap());
    resume.commit(Utc::now()).await.unwrap();
    assert!(
        store
            .recurring_state(&key)
            .await
            .unwrap()
            .unwrap()
            .next_due
            .unwrap()
            > resumed
    );
    // A previous control client only writes the original columns.
    sqlx::query("UPDATE raddle_recurring SET paused_at=clock_timestamp()")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE raddle_recurring SET paused_at=NULL,next_due=next_due,pending_work_at=NULL",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(previous_candidate(&pool, resumed).await.is_none());
    let mut replace = store.begin().await.unwrap();
    assert!(replace.update_recurring(&definition).await.unwrap());
    replace.commit(Utc::now()).await.unwrap();
    assert!(matches!(
        timer.begin_occurrence(timer.first_due()).await,
        Err(Error::ScheduleCancelled)
    ));
    assert_eq!(
        store
            .recurring_state(&key)
            .await
            .unwrap()
            .unwrap()
            .execution_path,
        CronExecutionPath::ScheduledMessages
    );
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    let mut cancel = store.begin().await.unwrap();
    cancel.cancel_recurring(&key).await.unwrap();
    cancel.commit(Utc::now()).await.unwrap();
    assert!(matches!(
        store
            .adopt_recurring_timer(&key, &cluster, &successor)
            .await,
        Err(Error::ScheduleCancelled)
    ));
}
