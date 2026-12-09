use chrono::{TimeDelta, Utc};
use raddle::wire::Codecs;
use raddle_mysql::{
    durable::{HandlerFailure, Outcome, Worker},
    logical_claims::{ClaimKey, Mode},
};
use sha2::{Digest, Sha256};

use super::{Envelope, Order, Store, Uuid, WAIT, database};

const OWNER_KEY: &str = "Invoice|José";
const OWNER: Uuid = Uuid::from_u128(1);

fn mode(name: &str) -> Mode {
    match name {
        "hash" => Mode::Hash,
        "string" => Mode::String,
        _ => panic!("unknown fixture mode"),
    }
}

fn recovery_worker(queue: &raddle_mysql::outbox::NativeQueue, mode: Mode, stop: bool) -> Worker {
    let mut worker = Worker::for_native_queue(queue, WAIT).unwrap();
    worker
        .handle::<Order, _>(Codecs::default(), move |order, mut scope| {
            Box::pin(async move {
                let key = if order.0 == 3 { "ownerless" } else { OWNER_KEY };
                if scope
                    .claim_logical(mode, "orders", key, Utc::now() + TimeDelta::minutes(1))
                    .await?
                {
                    sqlx::query("INSERT INTO logical_effects VALUES(?)")
                        .bind(order.0)
                        .execute(scope.connection())
                        .await?;
                    if stop {
                        std::process::exit(63);
                    }
                }
                Ok(())
            })
        })
        .unwrap();
    worker
}

#[tokio::test]
async fn logical_owner_subprocess() {
    let Ok(database) = std::env::var("RADDLE_MARIA_LOGICAL_CRASH_DATABASE") else {
        return;
    };
    let options = super::MySqlConnectOptions::new()
        .socket(std::env::var("RADDLE_MARIADB_SOCKET").unwrap())
        .username(&std::env::var("USER").unwrap())
        .database(&database);
    let pool = super::MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool);
    let name = std::env::var("RADDLE_MARIA_LOGICAL_CRASH_MODE").unwrap();
    let mode = mode(&name);
    assert!(
        store
            .logical_claims(mode)
            .claim(
                ClaimKey::new("tenant-a", "orders", OWNER_KEY).unwrap(),
                Some(OWNER),
                Utc::now() + TimeDelta::seconds(30),
            )
            .await
            .unwrap()
    );
    let queue = store.native_queue("tenant-a", "owner").unwrap();
    recovery_worker(&queue, mode, true)
        .run_once()
        .await
        .unwrap();
    panic!("owner did not reach the registered handler");
}

async fn admit(store: &Store, destination: &'static str, id: Uuid, value: u32) {
    let envelope =
        Envelope::with_identity(id, chrono::DateTime::UNIX_EPOCH, &Order(value)).unwrap();
    store
        .outbox_transaction("tenant-a", |mut scope| {
            Box::pin(async move { scope.stage_native(destination, &envelope).await })
        })
        .await
        .unwrap();
    let queue = store.native_queue("tenant-a", destination).unwrap();
    assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
    assert_eq!(queue.admit_once().await.unwrap(), Some(id));
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn registered_worker_recovers_an_abandoned_reservation_after_process_exit() {
    for name in ["hash", "string"] {
        let pool = database().await;
        let mode = mode(name);
        sqlx::query("ALTER DATABASE CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
            .execute(&pool)
            .await
            .unwrap();
        let store = Store::new(pool.clone());
        store.migrate().await.unwrap();
        sqlx::query("CREATE TABLE logical_effects(value INT NOT NULL) ENGINE=InnoDB")
            .execute(&pool)
            .await
            .unwrap();
        let claims = store.logical_claims(mode);
        claims.provision().await.unwrap();
        assert!(
            claims
                .claim(
                    ClaimKey::new("tenant-a", "orders", "ownerless").unwrap(),
                    None,
                    Utc::now() + TimeDelta::minutes(5),
                )
                .await
                .unwrap()
        );
        let owner = store.native_queue("tenant-a", "owner").unwrap();
        let duplicates = store.native_queue("tenant-a", "duplicates").unwrap();
        owner.provision().await.unwrap();
        duplicates.provision().await.unwrap();
        admit(&store, "owner", OWNER, 1).await;

        let database = pool.connect_options();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "logical_claims::logical_owner_subprocess",
                "--nocapture",
            ])
            .env(
                "RADDLE_MARIA_LOGICAL_CRASH_DATABASE",
                database.get_database().unwrap(),
            )
            .env("RADDLE_MARIA_LOGICAL_CRASH_MODE", name)
            .output()
            .unwrap();
        assert_eq!(
            child.status.code(),
            Some(63),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        let effects = || async {
            sqlx::query_scalar::<_, i32>("SELECT value FROM logical_effects")
                .fetch_all(&pool)
                .await
                .unwrap()
        };
        assert!(effects().await.is_empty());
        assert!(
            claims
                .contains(ClaimKey::new("tenant-a", "orders", OWNER_KEY).unwrap())
                .await
                .unwrap()
        );

        let duplicate = recovery_worker(&duplicates, mode, false);
        for value in [2, 3] {
            let id = Uuid::from_u128(u128::from(value));
            admit(&store, "duplicates", id, value).await;
            assert_eq!(duplicate.run_once().await.unwrap(), Outcome::Completed(id));
            assert!(effects().await.is_empty());
        }
        let retry = recovery_worker(&owner, mode, false);
        tokio::time::timeout(WAIT, async {
            loop {
                match retry.run_once().await.unwrap() {
                    Outcome::Idle => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
                    outcome => {
                        assert_eq!(outcome, Outcome::Completed(OWNER));
                        break;
                    }
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(effects().await, [1]);
        admit(&store, "duplicates", OWNER, 1).await;
        assert_eq!(
            duplicate.run_once().await.unwrap(),
            Outcome::Completed(OWNER)
        );
        assert_eq!(effects().await, [1]);
        assert_eq!(retry.run_once().await.unwrap(), Outcome::Idle);
        println!(
            "{name}: disconnected owner rolled back its effect; independent worker recovered the exact envelope once"
        );
        pool.close().await;
    }
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn claims_respect_comparison_mode_and_guard_owner_under_contention() {
    let pool = database().await;
    sqlx::query("ALTER DATABASE CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        .execute(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let hash = store.logical_claims(Mode::Hash);
    let string = store.logical_claims(Mode::String);
    let table_count = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=database()
             AND table_name IN ('raddle_mysql_logical_hash','raddle_mysql_logical_string')",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    assert_eq!(table_count().await, 0);
    hash.provision().await.unwrap();
    hash.provision().await.unwrap();
    assert_eq!(table_count().await, 1);
    let key = |id| ClaimKey::new("tenant-a", "orders", id).unwrap();
    let now = Utc::now();
    let expired = now - TimeDelta::hours(1);
    let live = now + TimeDelta::hours(1);
    assert!(hash.claim(key("José"), None, live).await.unwrap());
    assert!(!hash.claim(key("José"), None, live).await.unwrap());
    assert!(hash.claim(key("jose"), None, live).await.unwrap());
    let persisted: Vec<u8> = sqlx::query_scalar(
        "SELECT claim_key FROM raddle_mysql_logical_hash WHERE BINARY readable_id=?",
    )
    .bind("José")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(persisted, Sha256::digest("José".as_bytes()).to_vec());
    assert!(hash.release(key("jose"), None).await.unwrap());
    assert!(hash.contains(key("José")).await.unwrap());
    assert!(!hash.contains(key("jose")).await.unwrap());

    string.provision().await.unwrap();
    assert_eq!(table_count().await, 2);
    assert!(string.claim(key("José"), None, live).await.unwrap());
    assert!(!string.claim(key("jose"), None, live).await.unwrap());
    assert!(string.contains(key("JOSE")).await.unwrap());
    assert!(string.release(key("JOSE"), None).await.unwrap());
    assert!(hash.contains(key("José")).await.unwrap());

    for mode in [hash, string] {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let (a_won, b_won) = tokio::join!(
            mode.claim(key("same"), Some(a), expired),
            mode.claim(key("same"), Some(b), expired)
        );
        let (winner, loser) = match (a_won.unwrap(), b_won.unwrap()) {
            (true, false) => (a, b),
            (false, true) => (b, a),
            results => panic!("expected one winner: {results:?}"),
        };
        assert!(!mode.claim(key("same"), None, live).await.unwrap());
        assert!(mode.claim(key("same"), Some(winner), live).await.unwrap());
        assert!(!mode.release(key("same"), Some(loser)).await.unwrap());
        assert!(!mode.release(key("same"), None).await.unwrap());
        for id in ["expired-1", "expired-2"] {
            assert!(mode.claim(key(id), None, expired).await.unwrap());
        }
        let neighbor = ClaimKey::new("Tenant-a", "orders", "expired-1").unwrap();
        let separate = ClaimKey::new("tenant-a", "Orders", "expired-1").unwrap();
        assert!(mode.claim(neighbor, None, expired).await.unwrap());
        assert!(mode.claim(separate, None, expired).await.unwrap());
        for count in [1, 1, 0] {
            assert_eq!(
                mode.reap("tenant-a", "orders", now, 1).await.unwrap(),
                count
            );
        }
        assert!(mode.contains(key("same")).await.unwrap());
        assert!(
            mode.contains(ClaimKey::new("Tenant-a", "orders", "expired-1").unwrap())
                .await
                .unwrap()
        );
        assert!(
            mode.contains(ClaimKey::new("tenant-a", "Orders", "expired-1").unwrap())
                .await
                .unwrap()
        );
        assert!(mode.release(key("same"), Some(winner)).await.unwrap());
        assert!(mode.claim(key("same"), Some(loser), live).await.unwrap());
    }
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn worker_claim_commits_with_business_and_custody_after_a_rolled_back_attempt() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE logical_effects (value INT NOT NULL) ENGINE=InnoDB")
        .execute(&pool)
        .await
        .unwrap();

    for (mode, namespace) in [(Mode::Hash, "hash-orders"), (Mode::String, "string-orders")] {
        let claims = store.logical_claims(mode);
        claims.provision().await.unwrap();
        let key = || ClaimKey::new("tenant-a", namespace, "external-order-14").unwrap();
        let queue = store.native_queue("tenant-a", namespace).unwrap();
        queue.provision().await.unwrap();
        let mut worker = Worker::for_native_queue(&queue, WAIT).unwrap();
        worker
            .handle::<Order, _>(Codecs::default(), move |order, mut scope| {
                Box::pin(async move {
                    if scope
                        .claim_logical(
                            mode,
                            namespace,
                            "external-order-14",
                            Utc::now() + TimeDelta::hours(1),
                        )
                        .await?
                    {
                        sqlx::query("INSERT INTO logical_effects VALUES (?)")
                            .bind(order.0)
                            .execute(scope.connection())
                            .await?;
                    }
                    if order.0 == 1 {
                        return Err(HandlerFailure::Reject);
                    }
                    Ok(())
                })
            })
            .unwrap();
        for value in [1, 2, 3] {
            let envelope = Envelope::encode(&Order(value)).unwrap();
            let id = envelope.id();
            store
                .outbox_transaction("tenant-a", |mut scope| {
                    Box::pin(async move { scope.stage_native(namespace, &envelope).await })
                })
                .await
                .unwrap();
            assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
            assert_eq!(queue.admit_once().await.unwrap(), Some(id));
            let outcome = worker.run_once().await.unwrap();
            if value == 1 {
                assert_eq!(outcome, Outcome::DeadLettered(id));
                assert!(!claims.contains(key()).await.unwrap());
            } else {
                assert_eq!(outcome, Outcome::Completed(id));
                assert!(claims.contains(key()).await.unwrap());
            }
        }
    }
    let committed: Vec<i32> =
        sqlx::query_scalar("SELECT value FROM logical_effects ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(committed, [2, 2]);
    pool.close().await;
}
