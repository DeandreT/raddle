//! A lost policy worker cannot report the outcome of its open transaction.
use super::uncertainty_isolation::tainted;
use super::*;
use raddle_postgres::endpoint_policies::PolicyRecovery;
use sqlx::ConnectOptions;
use std::process::{self, Command};

const QUEUE: &str = "policy-process-loss";
const CHILD_URL: &str = "RADDLE_POLICY_PROCESS_LOSS_URL";
const EXIT_IN_HANDLER: i32 = 23;

fn receiver(store: &Store, handler: Arc<Handler>) -> DurableEndpoint {
    endpoint(
        store,
        QUEUE,
        1,
        handler,
        policies(Action::Requeue),
        Arc::new(LocalOnlyFlush),
    )
}

#[tokio::test]
#[ignore = "child of process_loss::lost_attempt_requires_audited_recovery"]
async fn exit_during_handler() {
    let Ok(url) = std::env::var(CHILD_URL) else {
        return;
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let mut handler = Handler::new(-1);
    handler.block = true;
    let handler = Arc::new(handler);
    let worker = receiver(&Store::new(pool), handler.clone());
    // The handler signals after its INSERT, then stays pending. Exit without
    // dropping the scope, running cleanup or reporting a rollback.
    tokio::select! {
        () = handler.entered.notified() => process::exit(EXIT_IN_HANDLER),
        result = worker.run_once() => panic!("attempt unexpectedly ended: {result:?}"),
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn lost_attempt_requires_audited_recovery(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let lost = stage(&store, QUEUE, 1).await;
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "process_loss::exit_during_handler", "--ignored"])
        .env(CHILD_URL, pool.connect_options().to_url_lossy().as_str())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(EXIT_IN_HANDLER));
    tainted(&pool, lost).await;

    // Wait for PostgreSQL to release the child's INSERT lock. This fixture
    // has no external effects, so the missing row proves rollback to us.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE business IN SHARE MODE")
        .execute(&mut *tx)
        .await
        .unwrap();
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM business")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(rows, 0);
    tx.rollback().await.unwrap();

    // Expire only the abandoned lease. The replacement has no knowledge of
    // our rollback proof and must still skip this original.
    sqlx::query("UPDATE raddle_jobs SET lease_until=$2 WHERE id=$1")
        .bind(lost)
        .bind(Utc::now() - chrono::TimeDelta::seconds(1))
        .execute(&pool)
        .await
        .unwrap();
    let sibling = stage(&store, QUEUE, 2).await;
    let handler = Arc::new(Handler::new(-1));
    let worker = receiver(&store, handler.clone());
    assert_eq!(worker.run_once().await.unwrap(), 1);
    assert_eq!(worker.run_once().await.unwrap(), 0);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .inspect("tenant", sibling)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    tainted(&pool, lost).await;

    assert!(
        store
            .recover_policy_uncertain(
                "tenant",
                lost,
                PolicyRecovery::RolledBack,
                "operator",
                "verified SQL rollback",
                Utc::now(),
            )
            .await
            .unwrap()
    );
    // Reconciliation clears the guard. The next attempt registers its own
    // guard; the completed job then establishes the durable outcome.
    let recovered: (i64, bool) =
        sqlx::query_as("SELECT handling, uncertain FROM raddle_policy_attempts WHERE job_id=$1")
            .bind(lost)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(recovered, (1, false));
    assert_eq!(worker.run_once().await.unwrap(), 1);
    assert_eq!(worker.run_once().await.unwrap(), 0);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        store.inspect("tenant", lost).await.unwrap().unwrap().status,
        JobStatus::Completed
    );
    let attempts: (i64, i32) =
        sqlx::query_as("SELECT p.handling, j.attempts FROM raddle_policy_attempts p JOIN raddle_jobs j ON j.id=p.job_id WHERE j.id=$1")
            .bind(lost)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(attempts, (2, 2));
    let audit: Vec<(String, String)> =
        sqlx::query_as("SELECT actor, reason FROM raddle_replay_audit WHERE job_id=$1")
            .bind(lost)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(audit, [("operator".into(), "verified SQL rollback".into())]);
    let committed: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(committed, [1, 2]);
}
