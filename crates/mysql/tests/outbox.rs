//! Native and remote outbox custody on a disposable MariaDB database.
#![allow(clippy::unwrap_used)]

#[path = "outbox/database.rs"]
mod database_fixture;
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
#[cfg(feature = "wolverine-interop")]
#[path = "outbox/wolverine_ingress.rs"]
mod wolverine_ingress;

use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use raddle_mysql::{Store, outbox::Error};
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, mysql::MySqlConnectOptions};
use tokio::sync::Notify;
use uuid::Uuid;

use database_fixture::database;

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
