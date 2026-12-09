//! A configured Balanced host places its cron timer through ordinary START.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, Timelike, Utc};
use raddle_host::{ApplicationBuilder, PostgresAgentPlacement, RestartPolicy, ServiceFailure};
use raddle_postgres::{
    CronExecutionOptions, CronExecutionPath, CronSchedule, HandlerFailure, Store,
    cluster::{AgentSpec, Cluster, ClusterOptions},
};
use sqlx::PgPool;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const AGENT: &str = "rollup";
const WAIT: Duration = Duration::from_secs(15);

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn balanced_startup_places_the_configured_timer_through_ordinary_start(pool: PgPool) {
    sqlx::query("CREATE TABLE rollups(due timestamptz PRIMARY KEY, owner uuid NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let options = ClusterOptions::new(
        "configured-cron",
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
    let member = cluster.register("host", &["worker"]).await.unwrap();
    let owner = member.instance();
    let store = Store::new(pool.clone());
    let schedule = CronSchedule::new("* * * * * *", None).unwrap();
    let mut builder = ApplicationBuilder::new(WAIT).unwrap();
    let configured_cluster = cluster.clone();
    let configured_member = member.clone();

    builder.include_async("rollup", move |config| {
        Box::pin(async move {
            assert_eq!(
                schedule.execution_path(CronExecutionOptions::default())?,
                CronExecutionPath::Timer,
            );
            let route = config.host.postgres_startable_cron_timer(
                configured_cluster.clone(),
                configured_member.clone(),
                AGENT,
                schedule,
                store,
                move |due, scope| {
                    Box::pin(async move {
                        sqlx::query("INSERT INTO rollups VALUES ($1, $2)")
                            .bind(due)
                            .bind(owner)
                            .execute(scope.connection())
                            .await
                            .map_err(|_| HandlerFailure::Retry)?;
                        Ok(())
                    })
                },
            )?;
            config.host.cluster_service(
                "placement",
                RestartPolicy::NEVER,
                move |mut context| {
                    let mut placement = PostgresAgentPlacement::new(
                        configured_cluster.clone(),
                        configured_member.clone(),
                        vec![route.clone()],
                    );
                    async move {
                        let pass = placement
                            .tick()
                            .await
                            .map_err(|_| ServiceFailure::Transient)?;
                        assert!(pass.leader && pass.queued == 1 && pass.unconfirmed.is_empty());
                        context.set_ready(true);
                        context.cancelled().await;
                        Ok(())
                    }
                },
            )?;
            Ok(())
        })
    });
    let application = builder.build(|_| Ok(())).await.unwrap();
    let assignments = cluster.assignments(8).await.unwrap();
    assert!(!assignments.iter().any(|row| row.agent == AGENT && row.live));
    assert!(first_rollup(&pool).await.is_none());

    let control = application.host.handle();
    let started = Utc::now();
    let host = tokio::spawn(application.host.run());
    let (due, actual_owner) = timeout(WAIT, async {
        loop {
            if let Some(row) = first_rollup(&pool).await {
                break row;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(due > started);
    assert_eq!(due.nanosecond(), 0);
    assert_eq!(actual_owner, owner);
    let assignments = cluster.assignments(8).await.unwrap();
    let assignment = assignments.iter().find(|row| row.agent == AGENT).unwrap();
    assert!(assignment.live);
    assert_eq!(assignment.owner, Some(owner));

    control.shutdown();
    timeout(WAIT, host).await.unwrap().unwrap().unwrap();
    cluster.leave(&member).await.unwrap();
}

async fn first_rollup(pool: &PgPool) -> Option<(DateTime<Utc>, Uuid)> {
    sqlx::query_as("SELECT due, owner FROM rollups ORDER BY due LIMIT 1")
        .fetch_optional(pool)
        .await
        .unwrap()
}
