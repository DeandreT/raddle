//! Real process loss and database-clock expiry for a persisted Balanced timer.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::WireMessage;
use raddle_host::{Host, PostgresAgentStart, RuntimeMode};
use raddle_postgres::{
    CronSchedule, Delivery, DeliveryKind, Error, RecurringOccurrence, RecurringSchedule,
    RecurringScheduler, ScheduleKey, Store,
    cluster::{AgentSpec, Assignment, Cluster, ClusterError, ClusterOptions, LEADER_AGENT, Node},
};
use serde::{Deserialize, Serialize};
use sqlx::{ConnectOptions, PgPool, postgres::PgListener};
use tokio::{process::Command, time::timeout};
use uuid::Uuid;

const NS: &str = "timer-loss";
const AGENT: &str = "timer.rollup";
const CHILD_DB: &str = "RADDLE_TIMER_LOSS_DATABASE";
const LOST_DURING_WRITE: i32 = 29;
const WAIT: Duration = Duration::from_secs(30);

#[derive(sqlx::FromRow)]
struct Effect {
    id: Uuid,
    due: DateTime<Utc>,
    owner: Uuid,
    epoch: i64,
    expires: DateTime<Utc>,
    observed: DateTime<Utc>,
    finished: DateTime<Utc>,
}

async fn effects(pool: &PgPool) -> Vec<Effect> {
    sqlx::query_as("SELECT * FROM effects ORDER BY due")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[derive(Serialize, Deserialize)]
struct Tick(u32);

impl WireMessage for Tick {
    const NAME: &'static str = "rollup.tick";
    const VERSION: u32 = 1;
}

fn key() -> ScheduleKey {
    ScheduleKey::new("north", "app", "rollup").unwrap()
}

fn grid() -> CronSchedule {
    CronSchedule::new("@EVERY_SECOND", None).unwrap()
}

async fn coordinator(pool: &PgPool, ttl: u64) -> Cluster {
    let options = ClusterOptions::new(
        NS,
        &["control", "worker"],
        vec![
            AgentSpec::leader("control").unwrap(),
            AgentSpec::new(AGENT, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(90),
        Duration::from_secs(ttl),
        Duration::from_secs(5),
    )
    .unwrap();
    Cluster::connect(pool.clone(), options).await.unwrap()
}

async fn register(store: &Store) {
    let now = Utc::now();
    let schedule = RecurringSchedule::cron(
        key(),
        now,
        grid(),
        &Tick(7),
        &[Delivery::new(DeliveryKind::Local, "ticks", now)],
    )
    .unwrap()
    .prescheduled()
    .unwrap()
    .with_occurrence_attribution()
    .unwrap();
    let mut scope = store.begin().await.unwrap();
    scope.register_recurring(&schedule).await.unwrap();
    scope.commit(now).await.unwrap();
}

async fn assignment(cluster: &Cluster, name: &str) -> Assignment {
    cluster
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.agent == name)
        .unwrap()
}

// Keep the membership live. Only the recorded assignment deadline can admit a
// successor. Align just inside a fresh second to observe the next grid boundary.
async fn wait_for_expiry(pool: &PgPool, deadline: DateTime<Utc>) {
    sqlx::query(
        "SELECT pg_sleep_until(date_trunc('second', $1::timestamptz) + interval '1.05 seconds')",
    )
    .bind(deadline)
    .execute(pool)
    .await
    .unwrap();
}

fn start_route(
    host: &mut Host,
    cluster: &Cluster,
    node: &Node,
    store: &Store,
    incumbent: bool,
) -> PostgresAgentStart {
    let owner = node.instance();
    host.postgres_startable_recurring_timer(
        cluster.clone(),
        node.clone(),
        AGENT,
        key(),
        store.clone(),
        move |envelope, scope| {
            Box::pin(async move {
                let tick = RecurringOccurrence::from_envelope(&envelope).unwrap();
                assert_eq!(tick.schedule, "rollup");
                assert_eq!(envelope.decode::<Tick>().unwrap().0, 7);
                // Read the actual assignment inside the same fenced transaction.
                // No uniqueness constraint can mask an extra invocation.
                let prior: i64 = sqlx::query_scalar("SELECT count(*) FROM effects WHERE owner=$1")
                    .bind(owner)
                    .fetch_one(scope.connection())
                    .await
                    .unwrap();
                let inserted = sqlx::query(
                    "INSERT INTO effects(id,due,owner,epoch,expires,observed)
                 SELECT $1,$2,a.owner,a.epoch,a.lease_until,clock_timestamp()
                 FROM raddle_cluster_agents a JOIN raddle_recurring r
                   ON (r.timer_namespace,r.timer_agent)=(a.namespace,a.name)
                 WHERE a.namespace=$3 AND a.name=$4 AND a.owner=$5
                   AND a.lease_until>clock_timestamp() AND r.timer_after=$2",
                )
                .bind(tick.id)
                .bind(tick.occurred_at)
                .bind(NS)
                .bind(AGENT)
                .bind(owner)
                .execute(scope.connection())
                .await
                .unwrap();
                assert_eq!(inserted.rows_affected(), 1);
                if incumbent && prior == 1 {
                    // Abrupt process exit: neither the staged second effect nor
                    // its cursor can commit. No Host drain or assignment release.
                    std::process::exit(LOST_DURING_WRITE);
                }
                if !incumbent && prior == 0 {
                    sqlx::query("SELECT pg_sleep(1.25)")
                        .execute(scope.connection())
                        .await
                        .unwrap();
                }
                sqlx::query("UPDATE effects SET finished=clock_timestamp() WHERE id=$1")
                    .bind(tick.id)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                sqlx::query("NOTIFY timer_committed")
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        },
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "child of lost_timer_process_skips_outage_and_resumes_on_the_original_grid"]
async fn timer_owner_child() {
    let Ok(url) = std::env::var(CHILD_DB) else {
        return;
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let cluster = coordinator(&pool, 9).await;
    let node = cluster
        .register("incumbent", &["control", "worker"])
        .await
        .unwrap();
    let leader = cluster.acquire_leadership(&node).await.unwrap().unwrap();
    let mut host = Host::with_mode(RuntimeMode::Balanced, WAIT).unwrap();
    let start = start_route(&mut host, &cluster, &node, &Store::new(pool), true);
    assert!(start.request(&leader).await.unwrap());
    host.run().await.unwrap();
    panic!("incumbent exited normally");
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn lost_timer_process_skips_outage_and_resumes_on_the_original_grid(pool: PgPool) {
    let store = Store::new(pool.clone());
    register(&store).await;
    sqlx::query(
        "CREATE TABLE effects(id uuid, due timestamptz, owner uuid, epoch bigint,
            expires timestamptz, observed timestamptz, finished timestamptz)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let incarnation: Uuid = sqlx::query_scalar("SELECT incarnation FROM raddle_recurring")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "timer_owner_child", "--nocapture"])
        .env(CHILD_DB, pool.connect_options().to_url_lossy().as_str())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let status = timeout(WAIT, child.wait()).await.unwrap().unwrap();
    assert_eq!(status.code(), Some(LOST_DURING_WRITE));

    let cluster = coordinator(&pool, 9).await;
    let old = assignment(&cluster, AGENT).await;
    let former_leader = assignment(&cluster, LEADER_AGENT).await;
    assert!(old.live && former_leader.live);
    assert_eq!(old.owner, former_leader.owner);
    let original = old.owner.unwrap();
    let deadline = old.lease_until.unwrap();
    let prior = effects(&pool).await;
    assert_eq!(prior.len(), 1);
    let first = prior[0].due;
    assert_eq!(
        (prior[0].owner, prior[0].epoch, prior[0].expires),
        (original, old.epoch, deadline)
    );
    let successor = cluster
        .register("successor", &["control", "worker"])
        .await
        .unwrap();
    assert_ne!(successor.instance(), original);
    assert!(cluster.acquire(&successor, AGENT).await.unwrap().is_none());
    assert!(
        cluster
            .acquire_leadership(&successor)
            .await
            .unwrap()
            .is_none()
    );
    wait_for_expiry(&pool, deadline.max(former_leader.lease_until.unwrap())).await;
    let expired = assignment(&cluster, AGENT).await;
    assert!(!expired.live);
    assert_eq!(
        (expired.owner, expired.epoch, expired.lease_until),
        (old.owner, old.epoch, Some(deadline))
    );
    assert!(
        cluster
            .members(8)
            .await
            .unwrap()
            .iter()
            .any(|member| member.instance == original)
    );
    let cursor: DateTime<Utc> = sqlx::query_scalar("SELECT timer_after FROM raddle_recurring")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cursor, first);
    assert_eq!(
        RecurringScheduler::new(store.clone())
            .run_once(1, 1)
            .await
            .unwrap()
            .schedules,
        0
    );

    let leader = cluster
        .acquire_leadership(&successor)
        .await
        .unwrap()
        .unwrap();
    assert!(leader.epoch() > former_leader.epoch);
    let ineligible = cluster
        .register("control-only", &["control"])
        .await
        .unwrap();
    assert!(matches!(
        cluster.acquire_for_start(&leader, &ineligible, AGENT).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(matches!(
        cluster
            .acquire_for_start_from(original, former_leader.epoch, &successor, AGENT)
            .await,
        Err(ClusterError::StaleLease)
    ));
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    listener.listen("timer_committed").await.unwrap();
    let mut host = Host::with_mode(RuntimeMode::Balanced, WAIT).unwrap();
    let start = start_route(&mut host, &cluster, &successor, &store, false);
    let stop = host.handle();
    let before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(before > deadline && before > first + TimeDelta::seconds(2));
    assert!(start.request(&leader).await.unwrap());
    let run = tokio::spawn(host.run());
    for _ in 0..3 {
        timeout(WAIT, listener.recv()).await.unwrap().unwrap();
    }
    stop.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();
    drop(listener);
    let current = assignment(&cluster, AGENT).await;
    assert!(current.live && current.epoch > old.epoch);
    assert_eq!(current.owner, Some(successor.instance()));
    let effects = effects(&pool).await;
    assert_eq!(effects.len(), 4);
    let mut check = store.begin().await.unwrap();
    let mut after = before;
    let mut seen = std::collections::BTreeSet::new();
    for (index, effect) in effects.iter().enumerate() {
        assert!(seen.insert(effect.id));
        assert_eq!(
            check
                .recurring_timer_envelope(&key(), effect.due)
                .await
                .unwrap()
                .id(),
            effect.id
        );
        assert!(effect.observed >= effect.due && effect.finished >= effect.observed);
        assert!(effect.observed < effect.due + TimeDelta::seconds(1));
        if index == 0 {
            assert_eq!(
                (effect.owner, effect.epoch, effect.due),
                (original, old.epoch, first)
            );
        } else {
            assert_eq!(
                (effect.owner, effect.epoch),
                (successor.instance(), current.epoch)
            );
            assert_eq!(Some(effect.expires), current.lease_until);
            assert_eq!(grid().next_after(after).unwrap(), Some(effect.due));
            after = effect.finished;
        }
    }
    check.rollback().await.unwrap();
    assert!(effects[2].due >= effects[1].due + TimeDelta::seconds(2));
    assert_eq!(effects[3].due, effects[2].due + TimeDelta::seconds(1));
    let state: (Uuid, DateTime<Utc>, i64) = sqlx::query_as(
        "SELECT incarnation,timer_after,(SELECT count(*) FROM raddle_jobs) FROM raddle_recurring",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(state, (incarnation, effects[3].due, 0));
}

// A Lease is deliberately not serializable. Keep a real capability here to
// test a late owner after natural expiry, separately from the dead process.
#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn expired_timer_cannot_fence_or_advance_a_successor_tick(pool: PgPool) {
    let store = Store::new(pool.clone());
    register(&store).await;
    let cluster = coordinator(&pool, 4).await;
    let first = cluster.register("late", &["worker"]).await.unwrap();
    let next = cluster.register("next", &["worker"]).await.unwrap();
    let old = cluster.acquire(&first, AGENT).await.unwrap().unwrap();
    let stale = store
        .adopt_recurring_timer(&key(), &cluster, &old)
        .await
        .unwrap();
    let current = assignment(&cluster, AGENT).await;
    assert!(current.live);
    assert_eq!(
        (current.owner, current.epoch),
        (Some(old.owner()), old.epoch())
    );
    wait_for_expiry(&pool, current.lease_until.unwrap()).await;
    let new = cluster.acquire(&next, AGENT).await.unwrap().unwrap();
    assert_ne!(new.owner(), old.owner());
    assert!(new.epoch() > old.epoch());
    let timer = store
        .adopt_recurring_timer(&key(), &cluster, &new)
        .await
        .unwrap();
    let due = timer.first_due();
    assert!(due > stale.first_due());
    assert!(matches!(
        cluster.renew(&old).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        stale.begin_occurrence(due).await,
        Err(Error::Cluster(ClusterError::StaleLease))
    ));
    let (_, scope) = timeout(WAIT, timer.begin_occurrence(due))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    assert!(timer.begin_occurrence(due).await.unwrap().is_none());
}
