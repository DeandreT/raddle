//! Optional observation on both Balanced START routes.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::WireMessage;
use raddle_host::{Host, PostgresAgentStart};
use raddle_postgres::{
    CronSchedule, Delivery, DeliveryKind, HandlerFailure, RecurringSchedule, ScheduleKey, Store,
    cluster::{AgentSpec, Cluster, ClusterOptions, Lease, Node},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    sync::{Notify, mpsc},
    time::{sleep, timeout},
};

const AGENT: &str = "timer.work";
const WAIT: Duration = Duration::from_secs(20);
const TWO_TICKS: Duration = Duration::from_millis(2200);

fn cron() -> CronSchedule {
    CronSchedule::new("* * * * * *", None).unwrap()
}

async fn coordinator(pool: &PgPool) -> (Cluster, Lease, Node) {
    let options = ClusterOptions::new(
        "timer-observation",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new(AGENT, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let operator = cluster.register("leader", &["worker"]).await.unwrap();
    let member = cluster.register("member", &["worker"]).await.unwrap();
    let leader = cluster
        .acquire_leadership(&operator)
        .await
        .unwrap()
        .unwrap();
    (cluster, leader, member)
}

fn install(
    host: &mut Host,
    cluster: &Cluster,
    member: Node,
    store: Store,
    release: Arc<Notify>,
    calls: mpsc::UnboundedSender<DateTime<Utc>>,
) -> PostgresAgentStart {
    host.postgres_startable_cron_timer(
        cluster.clone(),
        member,
        AGENT,
        cron(),
        store,
        move |due, scope| {
            let release = release.clone();
            let calls = calls.clone();
            Box::pin(async move {
                calls.send(due).unwrap();
                release.notified().await;
                sqlx::query("INSERT INTO completed VALUES ($1)")
                    .bind(due)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        },
    )
    .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn direct_timer_observation_stays_with_its_registration_and_stops_on_drain(pool: PgPool) {
    sqlx::query("CREATE TABLE completed(due timestamptz PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let (cluster, leader, member) = coordinator(&pool).await;
    let peer = cluster.register("peer", &["worker"]).await.unwrap();
    let store = Store::new(pool.clone());
    let (calls, mut seen) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let mut first = Host::new(WAIT).unwrap();
    let mut next = Host::new(WAIT).unwrap();
    let a = install(
        &mut first,
        &cluster,
        member,
        store.clone(),
        release.clone(),
        calls.clone(),
    );
    let b = install(&mut next, &cluster, peer, store, release.clone(), calls);
    let mut observed = a.observe_timer_skips().unwrap();
    let same = a.clone().observe_timer_skips().unwrap();
    let mut successor = b.observe_timer_skips().unwrap();
    assert_eq!((observed.count(), successor.count()), (0, 0));
    let stop = next.handle();
    let first_run = tokio::spawn(first.run());
    let next_run = tokio::spawn(next.run());
    assert!(a.request(&leader).await.unwrap());
    let due = timeout(WAIT, seen.recv()).await.unwrap().unwrap();
    let count = timeout(WAIT, observed.changed()).await.unwrap().unwrap();
    assert_eq!(count, 1);
    assert_eq!(same.count(), count);
    assert_eq!(successor.count(), 0);
    assert!(seen.try_recv().is_err());
    release.notify_one();
    // Pause waits behind the callback's SQL fence. The old loop must lose
    // its assignment before the second registration can take it.
    cluster.pause_agent(&leader, AGENT).await.unwrap();
    timeout(WAIT, first_run).await.unwrap().unwrap().unwrap();
    let final_count = observed.count();
    sleep(TWO_TICKS).await;
    assert_eq!(observed.count(), final_count);
    assert_eq!(successor.count(), 0);
    cluster.resume_agent(&leader, AGENT).await.unwrap();
    let resumed = Utc::now();
    assert!(b.request(&leader).await.unwrap());
    let other = timeout(WAIT, seen.recv()).await.unwrap().unwrap();
    assert!(other > resumed);
    assert_eq!(timeout(WAIT, successor.changed()).await.unwrap(), Some(1));
    stop.shutdown();
    sleep(TWO_TICKS).await;
    assert_eq!(successor.count(), 1);
    assert!(!next_run.is_finished());
    release.notify_one();
    timeout(WAIT, next_run).await.unwrap().unwrap().unwrap();
    assert_eq!(timeout(WAIT, successor.changed()).await.unwrap(), None);
    assert_eq!(observed.count(), final_count);
    let committed: Vec<DateTime<Utc>> =
        sqlx::query_scalar("SELECT due FROM completed ORDER BY due")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(committed, [due, other]);
}

#[derive(Serialize, Deserialize)]
struct Tick(u8);
impl WireMessage for Tick {
    const NAME: &'static str = "test.observed.tick";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn adopted_timer_excludes_pause_manual_late_admission_and_slow_commit(pool: PgPool) {
    // A separate observation connection during the callback would starve.
    let single = PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let (cluster, leader, member) = coordinator(&single).await;
    let store = Store::new(single.clone());
    let key = ScheduleKey::new("tenant", "orders", "work").unwrap();
    let now = Utc::now();
    let definition = RecurringSchedule::cron(
        key.clone(),
        now,
        cron(),
        &Tick(1),
        &[Delivery::new(DeliveryKind::Local, "ticks", now)],
    )
    .unwrap()
    .prescheduled()
    .unwrap();
    let mut scope = store.begin().await.unwrap();
    scope.register_recurring(&definition).await.unwrap();
    assert!(scope.pause_recurring(&key).await.unwrap());
    scope.commit(now).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE completed(due timestamptz PRIMARY KEY);
         CREATE FUNCTION slow_tick() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_sleep(2.1); RETURN NEW; END $$;
         CREATE TRIGGER late BEFORE UPDATE OF timer_after ON raddle_recurring
           FOR EACH ROW WHEN (OLD.timer_after IS NOT NULL AND OLD.paused_at IS NULL)
           EXECUTE FUNCTION slow_tick();
         CREATE FUNCTION record_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_sleep(2.1); INSERT INTO completed VALUES (NEW.timer_after); RETURN NEW; END $$;
         CREATE CONSTRAINT TRIGGER settling AFTER UPDATE ON raddle_recurring DEFERRABLE INITIALLY DEFERRED
           FOR EACH ROW WHEN (OLD.timer_after IS NOT NULL AND OLD.timer_after IS DISTINCT FROM NEW.timer_after
                              AND OLD.paused_at IS NULL) EXECUTE FUNCTION record_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut host = Host::new(WAIT).unwrap();
    let (sent, mut seen) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let gate = release.clone();
    let first = std::sync::atomic::AtomicBool::new(true);
    let start = host
        .postgres_startable_recurring_timer(
            cluster,
            member,
            AGENT,
            key.clone(),
            store.clone(),
            move |envelope, scope| {
                let first = first.swap(false, std::sync::atomic::Ordering::Relaxed);
                let gate = gate.clone();
                let sent = sent.clone();
                Box::pin(async move {
                    let due = envelope.created_at();
                    if first {
                        let admitted: DateTime<Utc> =
                            sqlx::query_scalar("SELECT clock_timestamp()")
                                .fetch_one(scope.connection())
                                .await
                                .unwrap();
                        sent.send((due, Some(admitted))).unwrap();
                        gate.notified().await;
                        return Err(HandlerFailure::Reject);
                    }
                    // Complete on the first poll; only COMMIT is slow.
                    sent.send((due, None)).unwrap();
                    Ok(())
                })
            },
        )
        .unwrap();
    let mut skips = start.observe_timer_skips().unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    assert!(start.request(&leader).await.unwrap());
    timeout(WAIT, async {
        while !stop.snapshot().ready {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    sleep(TWO_TICKS).await;
    assert!(seen.try_recv().is_err());
    assert_eq!(skips.count(), 0);
    let mut scope = store.begin().await.unwrap();
    assert!(scope.resume_recurring(&key).await.unwrap());
    assert_eq!(
        scope
            .stage_manual_cron_occurrence(&key)
            .await
            .unwrap()
            .len(),
        1
    );
    scope.commit(Utc::now()).await.unwrap();
    let (due, admitted) = timeout(WAIT, seen.recv()).await.unwrap().unwrap();
    let admitted = admitted.unwrap();
    assert!(admitted >= due + chrono::TimeDelta::seconds(2));
    assert_eq!(skips.count(), 0);
    assert_eq!(timeout(WAIT, skips.changed()).await.unwrap(), Some(1));
    assert_eq!(timeout(WAIT, skips.changed()).await.unwrap(), Some(2));
    assert!(seen.try_recv().is_err());
    release.notify_one();
    let (successful, _) = timeout(WAIT, seen.recv()).await.unwrap().unwrap();
    assert!(successful > admitted);
    let (following, _) = timeout(WAIT, seen.recv()).await.unwrap().unwrap();
    stop.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    assert_eq!(skips.count(), 2);
    let committed: Vec<DateTime<Utc>> =
        sqlx::query_scalar("SELECT due FROM completed ORDER BY due")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(committed, [successful, following]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    single.close().await;
}
