//! Hosted outbox custody on a task-owned socket-only MariaDB fixture.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_mysql::{
    Store,
    durable::{Error, HandlerFailure, NativeDeliveryState as State, Outcome, Scope, Worker},
    outbox::NativeQueue,
};
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, mysql::MySqlConnectOptions};
use uuid::Uuid;

#[path = "mysql_outbox_hosted/recipient.rs"]
mod recipient;
#[path = "mysql_outbox_hosted/scheduled.rs"]
mod scheduled;

const WAIT: Duration = Duration::from_secs(15);

#[cfg(feature = "mysql-http-outbox-fixture")]
#[path = "mysql_outbox_hosted/http_split.rs"]
mod http_split;

#[derive(Deserialize, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.mysql-outbox-order";
    const VERSION: u32 = 1;
}

async fn database() -> MySqlPool {
    let options = MySqlConnectOptions::new()
        .socket(std::env::var("RADDLE_MARIADB_SOCKET").unwrap())
        .username(&std::env::var("USER").unwrap());
    let admin = MySqlPool::connect_with(options.clone()).await.unwrap();
    let (version, socket_only): (String, i32) =
        sqlx::query_as("SELECT VERSION(), @@skip_networking")
            .fetch_one(&admin)
            .await
            .unwrap();
    assert!(version.starts_with("13.1.2-MariaDB"), "{version}");
    assert_eq!(socket_only, 1);
    let database = format!("raddle_outbox_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE `{database}`"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
    MySqlPool::connect_with(options.database(&database))
        .await
        .unwrap()
}

async fn send(store: &Store, tenant: &str, destination: &'static str, envelope: Envelope) -> Uuid {
    let id = envelope.id();
    store
        .outbox_transaction(tenant, |mut scope| {
            Box::pin(async move { scope.stage_native(destination, &envelope).await })
        })
        .await
        .unwrap();
    let queue = store.native_queue(tenant, destination).unwrap();
    assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
    id
}

async fn create_effects(pool: &MySqlPool) {
    sqlx::query(
        "CREATE TABLE native_effects (
            tenant VARBINARY(128), destination VARBINARY(128), envelope_id BINARY(16),
            quantity INT UNSIGNED NOT NULL, PRIMARY KEY (tenant, destination, envelope_id)
         ) ENGINE=InnoDB",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn installed_migrations(pool: &MySqlPool) -> Vec<(i64, bool, Vec<u8>)> {
    sqlx::query_as("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn write_effect(scope: &mut Scope<'_>, order: Order) -> Result<(), HandlerFailure> {
    let query = sqlx::query("INSERT INTO native_effects VALUES (?, ?, ?, ?)")
        .bind(scope.tenant().as_bytes().to_vec())
        .bind(scope.native_destination().unwrap().as_bytes().to_vec())
        .bind(scope.envelope().id())
        .bind(order.0);
    query.execute(scope.connection()).await?;
    Ok(())
}

async fn quantity(pool: &MySqlPool, tenant: &str, destination: &str, id: Uuid) -> Option<u32> {
    sqlx::query_scalar(
        "SELECT quantity FROM native_effects WHERE tenant=? AND destination=? AND envelope_id=?",
    )
    .bind(tenant.as_bytes())
    .bind(destination.as_bytes())
    .bind(id)
    .fetch_optional(pool)
    .await
    .unwrap()
}

fn worker(
    queue: &NativeQueue,
    tenant: &'static str,
    destination: &'static str,
    expected: Envelope,
    reject: bool,
) -> Worker {
    let bytes: Arc<[u8]> = expected.to_vec().unwrap().into();
    let mut worker = Worker::for_native_queue(queue, WAIT).unwrap();
    worker
        .handle::<Order, _>(Codecs::default(), move |order, mut scope| {
            let bytes = Arc::clone(&bytes);
            Box::pin(async move {
                assert_eq!(scope.tenant(), tenant);
                assert_eq!(scope.native_destination(), Some(destination));
                assert_eq!(scope.envelope().to_vec().unwrap(), bytes.as_ref());
                write_effect(&mut scope, order).await?;
                if reject {
                    return Err(HandlerFailure::Reject);
                }
                Ok(())
            })
        })
        .unwrap();
    worker
}

fn misleading(id: Uuid, quantity: u32) -> Envelope {
    Envelope::with_identity(id, Utc::now(), &Order(quantity))
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap()
        .with_header("destination".into(), "untrusted".into())
        .unwrap()
}
