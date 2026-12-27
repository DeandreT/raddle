use raddle_mysql::QueueRebuildError;

use super::{Envelope, MySqlPool, Order, Store, database, received, stage};

const QUEUE_TABLES: [&str; 3] = [
    "raddle_mysql_native_queues",
    "raddle_mysql_native_queue_items",
    "raddle_mysql_native_replay_audit",
];

async fn definitions(pool: &MySqlPool) -> Vec<(String, String)> {
    let mut definitions = Vec::new();
    for table in QUEUE_TABLES {
        definitions.push(
            sqlx::query_as(&format!("SHOW CREATE TABLE {table}"))
                .fetch_one(pool)
                .await
                .unwrap(),
        );
    }
    definitions
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn rebuild_restores_missing_queue_tables_without_reapplying_migrations() {
    let pool = database().await;
    let catalog = pool.connect_options().get_database().unwrap().to_owned();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let original_definitions = definitions(&pool).await;
    let history_query = "SELECT version, success, checksum, execution_time
                         FROM _sqlx_migrations ORDER BY version";
    let history: Vec<(i64, bool, Vec<u8>, i64)> = sqlx::query_as(history_query)
        .fetch_all(&pool)
        .await
        .unwrap();
    let expected = sqlx::migrate!();
    assert!(
        history
            .iter()
            .map(|(version, success, checksum, _)| {
                assert!(*success);
                (*version, checksum.as_slice())
            })
            .eq(expected
                .iter()
                .map(|migration| { (migration.version, migration.checksum.as_ref()) }))
    );
    assert!(history.iter().any(|(version, ..)| *version == 202612030014));
    for (table, definition) in &original_definitions {
        println!("initial_schema={table}\n{definition}");
    }
    for (version, _, checksum, _) in &history {
        println!("initial_sqlx_version={version} checksum={checksum:02x?}");
    }

    let tenant = "north";
    let queue = store.native_queue(tenant, "orders").unwrap();
    queue.provision().await.unwrap();
    let pending = Envelope::encode(&Order(17)).unwrap();
    stage(&store, tenant, "orders", pending.clone(), Ok(()))
        .await
        .unwrap();
    sqlx::query("CREATE TABLE business_marker (quantity INT) ENGINE=InnoDB")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO business_marker VALUES (17)")
        .execute(&pool)
        .await
        .unwrap();
    for table in QUEUE_TABLES.into_iter().rev() {
        sqlx::query(&format!("DROP TABLE {table}"))
            .execute(&pool)
            .await
            .unwrap();
    }

    assert!(queue.provision().await.is_err());
    assert!(matches!(
        store.rebuild_native_queue_storage("not_this_catalog").await,
        Err(QueueRebuildError::WrongDatabase)
    ));
    // A dirty ledger cannot establish what schema the empty tables require.
    sqlx::query("UPDATE _sqlx_migrations SET success=0 ORDER BY version DESC LIMIT 1")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        store.rebuild_native_queue_storage(&catalog).await,
        Err(QueueRebuildError::MigrationHistory)
    ));
    assert!(queue.provision().await.is_err());
    sqlx::query("UPDATE _sqlx_migrations SET success=1 WHERE success=0")
        .execute(&pool)
        .await
        .unwrap();

    let (first, second) = tokio::join!(
        store.rebuild_native_queue_storage(&catalog),
        store.rebuild_native_queue_storage(&catalog)
    );
    first.unwrap();
    second.unwrap();
    assert_eq!(definitions(&pool).await, original_definitions);
    assert!(queue.received(pending.id()).await.unwrap().is_none());
    queue.provision().await.unwrap();
    assert_eq!(queue.handoff_once().await.unwrap(), Some(pending.id()));
    assert_eq!(
        received(&queue, pending.id()).await,
        pending.to_vec().unwrap()
    );

    // A missing child table can also be repaired without clearing surviving work.
    sqlx::query("DROP TABLE raddle_mysql_native_replay_audit")
        .execute(&pool)
        .await
        .unwrap();
    store.rebuild_native_queue_storage(&catalog).await.unwrap();
    assert_eq!(definitions(&pool).await, original_definitions);
    assert_eq!(
        received(&queue, pending.id()).await,
        pending.to_vec().unwrap()
    );
    let next = Envelope::encode(&Order(18)).unwrap();
    stage(&store, tenant, "orders", next.clone(), Ok(()))
        .await
        .unwrap();
    assert_eq!(queue.handoff_once().await.unwrap(), Some(next.id()));
    assert_eq!(received(&queue, next.id()).await, next.to_vec().unwrap());
    assert_eq!(queue.handoff_once().await.unwrap(), None);

    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT quantity FROM business_marker")
            .fetch_one(&pool)
            .await
            .unwrap(),
        17
    );
    let after: Vec<(i64, bool, Vec<u8>, i64)> = sqlx::query_as(history_query)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(after, history);
    println!(
        "native queue repair preserved all {} installed SQLx versions and checksums, including 202612030014",
        history.len()
    );
    pool.close().await;
}
