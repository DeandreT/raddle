use chrono::TimeDelta;
use sqlx::postgres::PgConnectOptions;

use super::*;

const WINDOW: Duration = Duration::from_secs(60);
const OWNER: Uuid = Uuid::from_u128(1);

fn mode(name: &str) -> LogicalDeduplicationMode {
    match name {
        "hash" => LogicalDeduplicationMode::CompareByHash,
        "string" => LogicalDeduplicationMode::CompareByString,
        _ => panic!("invalid fixture mode"),
    }
}

fn worker_for(store: Store, destination: &str, stop: bool) -> Worker {
    let mut worker = Worker::new(
        store,
        RetryPolicy::try_new(
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(1),
        )
        .unwrap(),
    );
    worker
        .handle_deduplicated::<Payment, _>(
            destination,
            Codecs::default(),
            WINDOW,
            move |p, scope| {
                Box::pin(async move {
                    record_effect(None)(p, scope).await?;
                    if stop {
                        std::process::exit(63);
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
}

async fn stage_owner(store: &Store, destination: &str) {
    let envelope = Envelope::with_identity(OWNER, DateTime::UNIX_EPOCH, &Payment("owner".into()))
        .unwrap()
        .with_header("deduplication-id".into(), KEY.into())
        .unwrap();
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage(
            "test",
            "tenant",
            &envelope,
            &[Delivery::new(DeliveryKind::Local, destination, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
}

#[tokio::test]
async fn logical_owner_subprocess() {
    let Ok(database) = std::env::var("RADDLE_PG_LOGICAL_CRASH_DATABASE") else {
        return;
    };
    let options: PgConnectOptions = std::env::var("DATABASE_URL").unwrap().parse().unwrap();
    let pool = PgPool::connect_with(options.database(&database))
        .await
        .unwrap();
    let name = std::env::var("RADDLE_PG_LOGICAL_CRASH_MODE").unwrap();
    let store = Store::new(pool).with_logical_deduplication_mode(mode(&name));
    assert!(
        store
            .reserve_logical_claim(KEY, OWNER, Utc::now() + TimeDelta::seconds(30))
            .await
            .unwrap()
    );
    worker_for(store, "owner", true).run_once(1).await.unwrap();
    panic!("owner did not reach its registered handler");
}

async fn effects(pool: &PgPool) -> Vec<Uuid> {
    sqlx::query_scalar("SELECT envelope_id FROM effects")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn registered_workers_recover_hash_reservations(pool: PgPool) {
    recover(pool, "hash").await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn registered_workers_recover_string_reservations(pool: PgPool) {
    recover(pool, "string").await;
}

async fn recover(pool: PgPool, name: &str) {
    create_effects_table(&pool).await;
    let store = Store::new(pool.clone()).with_logical_deduplication_mode(mode(name));
    store.enable_logical_deduplication().await.unwrap();
    assert!(
        store
            .reserve_logical_claim("legacy", OWNER, Utc::now() + TimeDelta::minutes(5))
            .await
            .unwrap()
    );
    store.enable_logical_claim_recovery().await.unwrap();
    stage_owner(&store, "owner").await;
    let database = pool.connect_options();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "worker_recovery::logical_owner_subprocess",
            "--nocapture",
        ])
        .env(
            "RADDLE_PG_LOGICAL_CRASH_DATABASE",
            database.get_database().unwrap(),
        )
        .env("RADDLE_PG_LOGICAL_CRASH_MODE", name)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(63),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(effects(&pool).await.is_empty());
    assert!(store.logical_claim_exists(KEY).await.unwrap());

    stage_to(&store, "tenant", "duplicates", "competitor", Some(KEY)).await;
    stage_to(&store, "tenant", "duplicates", "legacy", Some("legacy")).await;
    let duplicate = worker_for(store.clone(), "duplicates", false);
    assert_eq!(duplicate.run_once(2).await.unwrap(), 2);
    assert!(effects(&pool).await.is_empty());

    let retry = worker_for(store.clone(), "owner", false);
    time::timeout(WAIT, async {
        while retry.run_once(1).await.unwrap() == 0 {
            time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(effects(&pool).await, [OWNER]);
    stage_owner(&store, "duplicates").await;
    assert_eq!(duplicate.run_once(1).await.unwrap(), 1);
    assert_eq!(effects(&pool).await, [OWNER]);
    assert_eq!(retry.run_once(1).await.unwrap(), 0);
    println!(
        "{name}: owner exited mid-handler; persisted reservation adopted once after lease recovery"
    );
}
