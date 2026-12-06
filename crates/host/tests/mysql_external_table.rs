//! Host-supervised intake on a disposable MariaDB Unix socket.
#![cfg(feature = "mysql-external-tables")]
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use raddle::wire::{Codecs, WireMessage};
use raddle_host::{Host, RestartPolicy, mysql_external_table};
use raddle_mysql::{
    Store,
    external_tables::{Aliases, Config, Listener, Options},
};
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, mysql::MySqlConnectOptions};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(20);
const INTERVAL: Duration = Duration::from_millis(15);

#[derive(Deserialize, Serialize)]
struct Order {
    quantity: u32,
}

impl WireMessage for Order {
    const NAME: &'static str = "orders.place";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Note {
    text: String,
}

impl WireMessage for Note {
    const NAME: &'static str = "orders.note";
    const VERSION: u32 = 1;
}

fn listener(pool: &MySqlPool, config: Config) -> Arc<Listener> {
    let mut aliases = Aliases::default();
    aliases.register::<Order>("order").unwrap();
    aliases.register::<Note>("note").unwrap();
    let options = Options {
        interval: INTERVAL,
        batch_size: 1,
        control_source: false,
        ..Options::default()
    };
    Arc::new(Listener::new(Store::new(pool.clone()), config, aliases, options).unwrap())
}

fn host(listener: Arc<Listener>) -> Host {
    let mut host = Host::new(WAIT).unwrap();
    host.service("external-source", RestartPolicy::NEVER, move |context| {
        let listener = listener.clone();
        async move { mysql_external_table(&listener, context).await }
    })
    .unwrap();
    host
}

async fn fixture() -> (MySqlPool, Config) {
    let socket = std::env::var("RADDLE_MARIADB_SOCKET").unwrap();
    let user = std::env::var("USER").unwrap();
    let connect = MySqlConnectOptions::new().socket(socket).username(&user);
    let admin = MySqlPool::connect_with(connect.clone()).await.unwrap();
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&admin)
        .await
        .unwrap();
    assert!(version.starts_with("13.1.2-MariaDB"), "{version}");
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT @@skip_networking")
            .fetch_one(&admin)
            .await
            .unwrap(),
        1
    );
    let nonce = Uuid::new_v4().simple();
    let inbox = format!("raddle_{nonce}");
    let source = format!("vendor_{nonce}");
    for schema in [&inbox, &source] {
        sqlx::query(&format!("CREATE DATABASE `{schema}`"))
            .execute(&admin)
            .await
            .unwrap();
    }
    admin.close().await;
    let pool = MySqlPool::connect_with(connect.database(&inbox))
        .await
        .unwrap();
    Store::new(pool.clone()).migrate().await.unwrap();
    let mut config = Config::new("tenant", "producer", &source, "incoming", "orders");
    config.default_alias = Some("order".into());
    config.id_column = "pk".into();
    config.body_column = "message_body".into();
    config.timestamp_column = "added".into();
    config.alias_column = Some("message_kind".into());
    (pool, config)
}

async fn count(pool: &MySqlPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn independent_hosts_transfer_external_rows_without_provisioning_source() {
    let (pool, config) = fixture().await;
    let independent = MySqlPool::connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let table = format!("`{}`.`{}`", config.schema, config.table);
    sqlx::query(&format!(
        "CREATE TABLE {table} (
            pk CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
            message_body LONGBLOB, added DATETIME(6), message_kind VARCHAR(80),
            vendor_note INT NOT NULL DEFAULT 17
         ) ENGINE=InnoDB"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let blocked = Uuid::from_u128(1);
    let malformed = Uuid::from_u128(2);
    let default = Uuid::from_u128(3);
    let custom = Uuid::from_u128(4);
    let trigger = format!("`{}`.`refuse_source_delete`", config.schema);
    sqlx::query(&format!(
        "CREATE TRIGGER {trigger} BEFORE DELETE ON {table} FOR EACH ROW
         BEGIN IF OLD.pk='{blocked}' THEN
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refuses delete';
         END IF; END"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let insert = format!(
        "INSERT INTO {table}(pk,message_body,added,message_kind) VALUES(?,?,'2020-01-02 03:04:05',?)"
    );
    for (id, body, alias) in [
        (blocked, br#"{"quantity":1}"#.as_slice(), None),
        (malformed, br#"{"quantity":"bad"}"#.as_slice(), None),
        (default, br#"{"quantity":3}"#.as_slice(), None),
        (custom, br#"{"text":"mapped"}"#.as_slice(), Some("note")),
    ] {
        sqlx::query(&insert)
            .bind(id.to_string())
            .bind(body)
            .bind(alias)
            .execute(&pool)
            .await
            .unwrap();
    }
    let left = listener(&pool, config.clone());
    let right = listener(&independent, config.clone());
    assert!(left.provision_source().await.is_err());
    let definition = format!("SHOW CREATE TABLE {table}");
    let before: (String, String) = sqlx::query_as(&definition).fetch_one(&pool).await.unwrap();
    let first = host(left.clone());
    let second = host(right.clone());
    let first_handle = first.handle();
    let second_handle = second.handle();
    let source = format!("SELECT count(*) FROM {table}");
    assert_eq!(count(&pool, &source).await, 4);
    let first_run = tokio::spawn(first.run());
    let second_run = tokio::spawn(second.run());
    tokio::time::timeout(WAIT, async {
        while !(first_handle.snapshot().ready
            && second_handle.snapshot().ready
            && count(&pool, &source).await == 1)
        {
            tokio::time::sleep(INTERVAL).await;
        }
    })
    .await
    .unwrap();

    let codecs = Codecs::default();
    assert!(left.admitted(blocked).await.unwrap().is_none());
    assert_eq!(
        codecs
            .decode::<Order>(&left.admitted(default).await.unwrap().unwrap())
            .unwrap()
            .quantity,
        3
    );
    assert_eq!(
        codecs
            .decode::<Note>(&right.admitted(custom).await.unwrap().unwrap())
            .unwrap()
            .text,
        "mapped"
    );
    assert_eq!(
        right.search_quarantine(0, 8).await.unwrap()[0].source_key,
        malformed.to_string()
    );
    let after: (String, String) = sqlx::query_as(&definition).fetch_one(&pool).await.unwrap();
    assert_eq!(before, after);
    first_handle.shutdown();
    tokio::time::timeout(WAIT, first_run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    sqlx::query(&format!("DROP TRIGGER {trigger}"))
        .execute(&pool)
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        while count(&pool, &source).await != 0 {
            tokio::time::sleep(INTERVAL).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        right.admitted(blocked).await.unwrap().unwrap().id(),
        blocked
    );
    assert_eq!(
        count(&pool, "SELECT count(*) FROM raddle_mysql_external_inbox").await,
        3
    );
    second_handle.shutdown();
    tokio::time::timeout(WAIT, second_run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let mut missing = config;
    missing.table = "not_managed".into();
    let absent = host(listener(&pool, missing.clone()));
    assert!(
        tokio::time::timeout(WAIT, absent.run())
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?"
        )
        .bind(&missing.schema)
        .bind(&missing.table)
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
}
