use std::borrow::Cow;

use chrono::Utc;
use raddle_mysql::outbox::NativeQueue;
use sqlx::migrate::Migrator;

use super::{BusinessError, Envelope, Error, MySqlPool, Order, Store, Uuid, database};

#[path = "native/rebuild.rs"]
mod rebuild;

async fn stage(
    store: &Store,
    tenant: &str,
    destination: &'static str,
    envelope: Envelope,
    decision: Result<(), Error>,
) -> Result<(), Error> {
    store
        .outbox_transaction(tenant, |mut scope| {
            Box::pin(async move {
                scope.stage_native(destination, &envelope).await?;
                decision
            })
        })
        .await
}

async fn staged(pool: &MySqlPool, tenant: &str, destination: &str, id: Uuid) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT CAST(delivery AS CHAR) FROM raddle_mysql_outbox
         WHERE tenant=? AND destination=? AND envelope_id=? ORDER BY delivery",
    )
    .bind(tenant.as_bytes())
    .bind(destination.as_bytes())
    .bind(id)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn received(queue: &NativeQueue, id: Uuid) -> Vec<u8> {
    queue.received(id).await.unwrap().unwrap().to_vec().unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn native_handoff_rolls_back_both_sides_and_retries_after_restart() {
    static MIGRATIONS: Migrator = sqlx::migrate!();
    let pool = database().await;
    // Start with the exact preceding outbox schema and a pending legacy row.
    let legacy_outbox = MIGRATIONS
        .migrations
        .iter()
        .filter(|migration| [202612030001, 202612030002, 202612030003].contains(&migration.version))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(legacy_outbox.len(), 3);
    Migrator {
        migrations: Cow::Owned(legacy_outbox),
        ..Migrator::DEFAULT
    }
    .run(&pool)
    .await
    .unwrap();
    let envelope = Envelope::encode(&Order(8))
        .unwrap()
        .with_header("tenant".into(), "tenant-b".into())
        .unwrap()
        .with_header("destination".into(), "returns".into())
        .unwrap();
    let id = envelope.id();
    let bytes = envelope.to_vec().unwrap();
    sqlx::query(
        "INSERT INTO raddle_mysql_outbox (tenant, destination, envelope_id, envelope)
         VALUES ('tenant-a', 'orders', ?, ?)",
    )
    .bind(id)
    .bind(&bytes)
    .execute(&pool)
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let primary = store.native_queue("tenant-a", "orders").unwrap();
    primary.provision().await.unwrap();
    primary.provision().await.unwrap();
    assert_eq!(primary.handoff_once().await.unwrap(), None);
    assert_eq!(staged(&pool, "tenant-a", "orders", id).await, ["remote"]);

    // Catching refusal in the business callback cannot authorize a different tenant.
    let wrong_tenant = envelope.clone();
    let refused = store
        .outbox_transaction("tenant-b", |mut scope| {
            Box::pin(async move {
                assert!(matches!(
                    scope.stage_native("orders", &wrong_tenant).await,
                    Err(Error::UnregisteredQueue)
                ));
                Ok::<_, Error>(())
            })
        })
        .await;
    assert!(matches!(refused, Err(Error::StagingFailed)));
    assert!(staged(&pool, "tenant-b", "orders", id).await.is_empty());

    sqlx::query("CREATE TABLE purchases (quantity INT) ENGINE=InnoDB")
        .execute(&pool)
        .await
        .unwrap();
    for decision in [Err(BusinessError::Declined), Ok(())] {
        let message = envelope.clone();
        let should_commit = decision.is_ok();
        let result = store
            .outbox_transaction("tenant-a", |mut scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO purchases VALUES (8)")
                        .execute(scope.connection())
                        .await?;
                    scope.stage_native("orders", &message).await?;
                    decision
                })
            })
            .await;
        assert_eq!(result.is_ok(), should_commit);
        let purchases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM purchases")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(purchases, i64::from(should_commit));
        let modes = if should_commit {
            &["remote", "native"][..]
        } else {
            &["remote"][..]
        };
        assert_eq!(staged(&pool, "tenant-a", "orders", id).await, modes);
    }

    let other_destination = store.native_queue("tenant-a", "returns").unwrap();
    let other_tenant = store.native_queue("tenant-b", "orders").unwrap();
    for (queue, tenant, destination) in [
        (&other_destination, "tenant-a", "returns"),
        (&other_tenant, "tenant-b", "orders"),
    ] {
        queue.provision().await.unwrap();
        assert!(queue.received(id).await.unwrap().is_none());
        stage(&store, tenant, destination, envelope.clone(), Ok(()))
            .await
            .unwrap();
    }
    // Reject deletion after recipient insertion. Both changes must roll back.
    sqlx::query(
        "CREATE TRIGGER refuse_native_removal BEFORE DELETE ON raddle_mysql_outbox
         FOR EACH ROW BEGIN
             IF OLD.tenant='tenant-a' AND OLD.destination='orders' AND OLD.delivery='native' THEN
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses native removal';
             END IF;
         END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let Err(Error::Database(sqlx::Error::Database(refusal))) = primary.handoff_once().await else {
        panic!("the sender's removal must fail matching the trigger");
    };
    assert_eq!(refusal.code().as_deref(), Some("45000"));
    assert_eq!(other_destination.handoff_once().await.unwrap(), Some(id));
    assert_eq!(other_tenant.handoff_once().await.unwrap(), Some(id));
    assert_eq!(received(&other_destination, id).await, bytes);
    assert_eq!(received(&other_tenant, id).await, bytes);

    let options = pool.connect_options().as_ref().clone();
    pool.close().await;
    let fresh = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(fresh.clone());
    let primary = store.native_queue("tenant-a", "orders").unwrap();
    assert!(primary.received(id).await.unwrap().is_none());
    assert_eq!(
        staged(&fresh, "tenant-a", "orders", id).await,
        ["remote", "native"]
    );
    assert!(staged(&fresh, "tenant-a", "returns", id).await.is_empty());
    assert!(staged(&fresh, "tenant-b", "orders", id).await.is_empty());
    sqlx::query("DROP TRIGGER refuse_native_removal")
        .execute(&fresh)
        .await
        .unwrap();

    assert_eq!(primary.handoff_once().await.unwrap(), Some(id));
    assert_eq!(received(&primary, id).await, bytes);
    assert_eq!(primary.handoff_once().await.unwrap(), None);
    assert_eq!(staged(&fresh, "tenant-a", "orders", id).await, ["remote"]);
    fresh.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn native_queue_accepts_exact_duplicates_and_retains_conflicting_rows() {
    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    queue.provision().await.unwrap();
    let id = Uuid::new_v4();
    let now = Utc::now();
    let envelope = Envelope::with_identity(id, now, &Order(8)).unwrap();
    for _ in 0..2 {
        stage(&store, "tenant-a", "orders", envelope.clone(), Ok(()))
            .await
            .unwrap();
        assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
        assert_eq!(queue.handoff_once().await.unwrap(), None);
    }
    let changed = Envelope::with_identity(id, now, &Order(9)).unwrap();
    stage(&store, "tenant-a", "orders", changed, Ok(()))
        .await
        .unwrap();
    assert!(matches!(
        queue.handoff_once().await,
        Err(Error::QueueConflict)
    ));
    assert_eq!(staged(&pool, "tenant-a", "orders", id).await, ["native"]);
    assert_eq!(received(&queue, id).await, envelope.to_vec().unwrap());
    pool.close().await;
}
