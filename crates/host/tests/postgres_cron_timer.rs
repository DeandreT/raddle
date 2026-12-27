//! Real-clock timer takeover using the public host and SQL lease fence.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::{DateTime, Utc};
use raddle_host::{Host, HostError, PostgresAgentStart, RuntimeMode};
use raddle_postgres::{
    CronSchedule, HandlerFailure, Store,
    cluster::{AgentSpec, Cluster, ClusterOptions, Node},
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

const AGENT: &str = "rollup";
const WAIT: Duration = Duration::from_secs(15);

fn cron() -> CronSchedule {
    CronSchedule::new("* * * * * *", Some("America/Chicago")).unwrap()
}

fn install(
    host: &mut Host,
    store: Store,
    cluster: Cluster,
    member: Node,
    effects: mpsc::UnboundedSender<(Uuid, DateTime<Utc>, bool)>,
    reject_first: bool,
) -> PostgresAgentStart {
    let owner = member.instance();
    let reject = Arc::new(AtomicBool::new(reject_first));
    host.postgres_startable_cron_timer(cluster, member, AGENT, cron(), store, move |due, scope| {
        let rejected = reject.swap(false, Ordering::Relaxed);
        let effects = effects.clone();
        Box::pin(async move {
            sqlx::query("INSERT INTO timer_effects VALUES($1,$2)")
                .bind(due)
                .bind(owner)
                .execute(scope.connection())
                .await
                .unwrap();
            effects.send((owner, due, rejected)).unwrap();
            if rejected {
                return Err(HandlerFailure::Reject);
            }
            Ok(())
        })
    })
    .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn balanced_timer_changes_owner_without_replaying_paused_ticks(pool: PgPool) {
    sqlx::query("CREATE TABLE timer_effects(due timestamptz PRIMARY KEY, owner uuid NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let independent = PgPoolOptions::new()
        .max_connections(4)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let options = ClusterOptions::new(
        "cron-timer",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new(AGENT, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let first_cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let next_cluster = Cluster::connect(independent.clone(), options)
        .await
        .unwrap();
    let operator = first_cluster
        .register("operator", &["worker"])
        .await
        .unwrap();
    let first = first_cluster.register("first", &["worker"]).await.unwrap();
    let next = next_cluster.register("next", &["worker"]).await.unwrap();
    let leader = first_cluster
        .acquire_leadership(&operator)
        .await
        .unwrap()
        .unwrap();

    let mut solo = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
    assert!(matches!(
        solo.postgres_startable_cron_timer(
            first_cluster.clone(),
            first.clone(),
            AGENT,
            cron(),
            Store::new(pool.clone()),
            |_, _| Box::pin(async { Ok(()) }),
        ),
        Err(HostError::ModeDisallows {
            mode: RuntimeMode::Solo,
            service_kind: "cluster"
        })
    ));
    let mut wrong_pool = Host::new(WAIT).unwrap();
    assert!(matches!(
        wrong_pool.postgres_startable_cron_timer(
            first_cluster.clone(),
            first.clone(),
            AGENT,
            cron(),
            Store::new(independent.clone()),
            |_, _| Box::pin(async { Ok(()) }),
        ),
        Err(HostError::Invalid(
            "cron timer requires its coordinator's store pool"
        ))
    ));
    assert!(wrong_pool.handle().snapshot().services.is_empty());
    let (fired, mut observed) = mpsc::unbounded_channel();
    let mut first_host = Host::new(WAIT).unwrap();
    let first_start = install(
        &mut first_host,
        Store::new(pool.clone()),
        first_cluster.clone(),
        first.clone(),
        fired.clone(),
        true,
    );
    let first_run = tokio::spawn(first_host.run());
    let mut next_host = Host::new(WAIT).unwrap();
    let next_start = install(
        &mut next_host,
        Store::new(independent.clone()),
        next_cluster.clone(),
        next.clone(),
        fired,
        false,
    );
    let next_stop = next_host.handle();
    let next_run = tokio::spawn(next_host.run());

    assert!(first_start.request(&leader).await.unwrap());
    assert!(!next_start.request(&leader).await.unwrap());
    let (owner, rejected, failed) = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    assert_eq!(owner, first.instance());
    assert!(failed);
    let (owner, first_due, failed) = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    assert_eq!(owner, first.instance());
    assert!(!failed && first_due > rejected);
    first_cluster.pause_agent(&leader, AGENT).await.unwrap();
    let paused = Utc::now();
    assert!(!next_start.request(&leader).await.unwrap());
    timeout(WAIT, first_run).await.unwrap().unwrap().unwrap();
    assert!(next_cluster.is_agent_paused(AGENT).await.unwrap());
    while let Ok((owner, due, _)) = observed.try_recv() {
        assert_eq!(owner, first.instance());
        assert!(due <= paused);
    }

    first_cluster.resume_agent(&leader, AGENT).await.unwrap();
    let resumed = Utc::now();
    assert!(next_start.request(&leader).await.unwrap());
    let (owner, next_due, failed) = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    assert_eq!(owner, next.instance());
    assert!(!failed && next_due > resumed);
    assert_eq!(next_due.timestamp_subsec_nanos(), 0);
    next_stop.shutdown();
    timeout(WAIT, next_run).await.unwrap().unwrap().unwrap();

    let effects: Vec<(DateTime<Utc>, Uuid)> =
        sqlx::query_as("SELECT due,owner FROM timer_effects ORDER BY due")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert!(effects.contains(&(first_due, first.instance())));
    assert!(effects.contains(&(next_due, next.instance())));
    assert!(!effects.iter().any(|(due, _)| *due == rejected));
    assert!(effects.iter().all(|(due, owner)| {
        (*owner == first.instance() && *due >= first_due && *due <= paused)
            || (*owner == next.instance() && *due >= next_due)
    }));
    next_cluster.leave(&next).await.unwrap();
    first_cluster.leave(&first).await.unwrap();
    first_cluster.leave(&operator).await.unwrap();
    independent.close().await;
}
