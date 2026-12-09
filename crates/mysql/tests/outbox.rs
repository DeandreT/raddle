//! Native and remote outbox custody on a disposable MariaDB database.
#![allow(clippy::unwrap_used)]

#[path = "outbox/listener_registry.rs"]
mod listener_registry;
#[path = "outbox/logical_claims.rs"]
mod logical_claims;
#[path = "outbox/native.rs"]
mod native;
#[path = "outbox/recipient.rs"]
mod recipient;
#[path = "outbox/remote.rs"]
mod remote;
#[path = "outbox/responses.rs"]
mod responses;
#[path = "outbox/saga.rs"]
mod saga;
#[path = "outbox/scheduled.rs"]
mod scheduled;

use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use raddle_mysql::{Store, outbox::Error};
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, mysql::MySqlConnectOptions};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Deserialize, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.mysql-outbox-order";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
enum BusinessError {
    #[error("fixture declined the order")]
    Declined,
    #[error(transparent)]
    Outbox(#[from] Error),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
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
