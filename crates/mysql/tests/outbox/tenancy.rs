use chrono::{TimeDelta, Utc};
use raddle::wire::Codecs;
use raddle_mysql::durable::{Outcome, Worker};
use raddle_mysql::tenancy::{Error, Registry};

use super::{Envelope, Order, WAIT, database};

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn failed_registration_publishes_neither_key_nor_database_binding() {
    let master = database().await;
    let master_db: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&master)
        .await
        .unwrap();
    let registrar = Registry::open(master.clone(), 1).await.unwrap();
    let reader = Registry::open(master, 1).await.unwrap();
    assert!(matches!(
        registrar.register("red", &master_db, &[]).await,
        Err(Error::Invalid)
    ));
    let missing = format!("missing_{}", uuid::Uuid::new_v4().simple());
    assert!(matches!(
        registrar.register("red", &missing, &[]).await,
        Err(Error::Database(_))
    ));
    assert!(reader.resolve("red").await.unwrap().is_none());
    assert!(reader.tenants_after(None, 1).await.unwrap().is_empty());
    let target = database().await;
    let db: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&target)
        .await
        .unwrap();
    registrar.register("red", &db, &["orders"]).await.unwrap();
    assert_eq!(reader.resolve("red").await.unwrap().unwrap().key(), "red");
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn registry_routes_existing_and_new_tenants_to_disjoint_databases() {
    let master = database().await;
    let red = database().await;
    let blue = database().await;
    let red_db: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&red)
        .await
        .unwrap();
    let blue_db: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&blue)
        .await
        .unwrap();
    for pool in [&red, &blue] {
        sqlx::query(
            "CREATE TABLE effects (number INT UNSIGNED, scope VARBINARY(128)) ENGINE=InnoDB",
        )
        .execute(pool)
        .await
        .unwrap();
    }
    let registrar = Registry::open(master.clone(), 2).await.unwrap();
    let reader = Registry::open(master, 2).await.unwrap();
    registrar
        .register("red", &red_db, &["orders"])
        .await
        .unwrap();
    assert!(reader.resolve("blue").await.unwrap().is_none());
    assert_eq!(reader.tenants_after(None, 1).await.unwrap(), ["red"]);
    let first = reader.resolve("red").await.unwrap().unwrap();
    let origin = Envelope::encode(&Order(42))
        .unwrap()
        .with_header("tenant-id".into(), "blue".into())
        .unwrap();
    let id = origin.id();
    let message = origin.clone();
    first
        .store()
        .outbox_transaction(first.key(), |mut scope| {
            Box::pin(async move {
                scope
                    .stage_native_at("orders", &message, Utc::now() - TimeDelta::minutes(1))
                    .await
            })
        })
        .await
        .unwrap();
    registrar
        .register("blue", &blue_db, &["orders"])
        .await
        .unwrap();
    let second = reader.resolve("blue").await.unwrap().unwrap();
    assert_eq!(
        reader.tenants_after(None, 2).await.unwrap(),
        ["blue", "red"]
    );
    assert!(matches!(
        registrar.register("blue", &red_db, &["orders"]).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        registrar.register("alias", &red_db, &["orders"]).await,
        Err(Error::Conflict)
    ));
    assert_eq!(
        second
            .native_queue("orders")
            .unwrap()
            .handoff_once()
            .await
            .unwrap(),
        None
    );
    second
        .store()
        .outbox_transaction(second.key(), |mut scope| {
            Box::pin(async move { scope.stage_native("orders", &origin).await })
        })
        .await
        .unwrap();
    for (tenant, db) in [(first, red), (second, blue)] {
        let queue = tenant.native_queue("orders").unwrap();
        assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        let mut worker = Worker::for_native_queue(&queue, WAIT).unwrap();
        worker
            .handle::<Order, _>(Codecs::default(), |order, mut scope| {
                Box::pin(async move {
                    let tenant = scope.tenant().as_bytes().to_vec();
                    sqlx::query("INSERT INTO effects VALUES (?, ?)")
                        .bind(order.0)
                        .bind(tenant)
                        .execute(scope.connection())
                        .await?;
                    Ok(())
                })
            })
            .unwrap();
        assert_eq!(worker.run_once().await.unwrap(), Outcome::Completed(id));
        assert_eq!(worker.run_once().await.unwrap(), Outcome::Idle);
        let effects: Vec<(u32, Vec<u8>)> = sqlx::query_as("SELECT number, scope FROM effects")
            .fetch_all(&db)
            .await
            .unwrap();
        assert_eq!(effects, [(42, tenant.key().as_bytes().to_vec())]);
    }
}
