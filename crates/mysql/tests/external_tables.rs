//! Native MariaDB qualification over an explicitly admitted Unix socket.
#![allow(clippy::unwrap_used)]

#[path = "external_tables/durable.rs"]
mod durable;

use chrono::{Duration, Utc};
use raddle::wire::WireMessage;
use raddle_mysql::{
    Store,
    external_tables::{Aliases, Config, Correction, Error, Listener, Options, ReplayOutcome},
};
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, mysql::MySqlConnectOptions};
use uuid::Uuid;

#[derive(Debug, Deserialize, Serialize, PartialEq)]
struct Order {
    quantity: u32,
}

impl WireMessage for Order {
    const NAME: &'static str = "orders.place";
    const VERSION: u32 = 1;
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
struct Note {
    text: String,
}

impl WireMessage for Note {
    const NAME: &'static str = "orders.note";
    const VERSION: u32 = 1;
}

async fn fixture() -> (MySqlPool, Config) {
    let (pool, config) = empty_fixture().await;
    Store::new(pool.clone()).migrate().await.unwrap();
    (pool, config)
}

async fn empty_fixture() -> (MySqlPool, Config) {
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
        1,
    );
    let nonce = Uuid::new_v4().simple();
    let store = format!("raddle_{nonce}");
    let external = format!("external_{nonce}");
    for schema in [&store, &external] {
        sqlx::query(&format!("CREATE DATABASE `{schema}`"))
            .execute(&admin)
            .await
            .unwrap();
    }
    admin.close().await;
    let pool = MySqlPool::connect_with(connect.database(&store))
        .await
        .unwrap();
    let mut c = Config::new("tenant", "producer", &external, "incoming", "orders");
    c.default_alias = Some("order".into());
    (pool, c)
}

fn listener(pool: &MySqlPool, config: Config, options: Options) -> Listener {
    let mut aliases = Aliases::default();
    aliases.register::<Order>("order").unwrap();
    aliases.register::<Note>("note").unwrap();
    Listener::new(Store::new(pool.clone()), config, aliases, options).unwrap()
}

fn controlled() -> Options {
    Options {
        control_source: true,
        ..Options::default()
    }
}

async fn insert(pool: &MySqlPool, c: &Config, id: Uuid, body: &[u8], alias: Option<&str>) {
    let descriptor = c
        .alias_column
        .as_ref()
        .map(|name| format!(",`{name}`"))
        .unwrap_or_default();
    let extra = if c.alias_column.is_some() { ",?" } else { "" };
    let sql = format!(
        "INSERT INTO `{}`.`{}` (`{}`,`{}`,`{}`{descriptor}) VALUES (?,?,'2020-01-02 03:04:05'{extra})",
        c.schema, c.table, c.id_column, c.body_column, c.timestamp_column
    );
    let mut query = sqlx::query(&sql)
        .bind(id.to_string().to_ascii_uppercase())
        .bind(body);
    if c.alias_column.is_some() {
        query = query.bind(alias);
    }
    query.execute(pool).await.unwrap();
}

async fn source_count(pool: &MySqlPool, config: &Config) -> i64 {
    sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM `{}`.`{}`",
        config.schema, config.table
    ))
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn f18_basic_and_mapped_columns_reach_typed_custody() {
    let (pool, default) = fixture().await;
    let unmanaged = listener(&pool, default.clone(), Options::default());
    assert!(matches!(
        unmanaged.provision_source().await,
        Err(Error::Invalid(_))
    ));
    assert!(unmanaged.validate_source().await.is_err());
    let basic = listener(&pool, default.clone(), controlled());
    basic.provision_source().await.unwrap();
    let original = Uuid::new_v4();
    let now = Utc::now();
    insert(
        &pool,
        &default,
        original,
        br#"{"quantity":7,"tenant":"forged","destination":"forged","headers":{"auth":"forged"}}"#,
        None,
    )
    .await;
    assert_eq!(basic.poll_once(now).await.unwrap().accepted, 1);
    let accepted = basic.admitted(original).await.unwrap().unwrap();
    assert_eq!(accepted.id(), original);
    assert_eq!(accepted.created_at(), now);
    assert_eq!(accepted.decode::<Order>().unwrap(), Order { quantity: 7 });
    assert!(accepted.headers().is_empty());
    assert_eq!(source_count(&pool, &default).await, 0);

    let mut mapped = default;
    mapped.source = "mapped".into();
    mapped.table = "custom_table".into();
    mapped.id_column = "pk".into();
    mapped.body_column = "message_body".into();
    mapped.timestamp_column = "added".into();
    mapped.alias_column = Some("message_kind".into());
    listener(&pool, mapped.clone(), controlled())
        .provision_source()
        .await
        .unwrap();
    let external = listener(&pool, mapped.clone(), Options::default());
    external.validate_source().await.unwrap();
    let variable = Uuid::new_v4();
    insert(&pool, &mapped, original, br#"{"quantity":8}"#, None).await;
    insert(
        &pool,
        &mapped,
        variable,
        br#"{"text":"mapped"}"#,
        Some("note"),
    )
    .await;
    assert_eq!(external.poll_once(now).await.unwrap().accepted, 2);
    assert_eq!(
        external
            .admitted(original)
            .await
            .unwrap()
            .unwrap()
            .decode::<Order>()
            .unwrap(),
        Order { quantity: 8 },
    );
    assert_eq!(
        external
            .admitted(variable)
            .await
            .unwrap()
            .unwrap()
            .contract(),
        "orders.note"
    );
    assert_eq!(source_count(&pool, &mapped).await, 0);
    let mut wrong = mapped;
    wrong.tenant = "other".into();
    let other = listener(&pool, wrong, Options::default());
    assert!(other.admitted(variable).await.unwrap().is_none());
    assert!(matches!(other.poll_once(now).await, Err(Error::Schema)));
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn delete_refusal_and_replay_audit_roll_back_without_losing_healthy_work() {
    let (pool, config) = fixture().await;
    let test = listener(&pool, config.clone(), controlled());
    test.provision_source().await.unwrap();
    let now = Utc::now();
    let refused = Uuid::from_u128(1);
    let poison = Uuid::from_u128(2);
    let healthy = Uuid::from_u128(3);
    let bytes = br#"{"quantity":5}"#;
    insert(&pool, &config, refused, bytes, None).await;
    insert(&pool, &config, poison, b"malformed-json", None).await;
    insert(&pool, &config, healthy, bytes, None).await;
    let trigger = format!("`{}`.`hold_delete`", config.schema);
    sqlx::raw_sql(&format!(
        "CREATE TRIGGER {trigger} BEFORE DELETE ON `{}`.`incoming` FOR EACH ROW
         BEGIN IF OLD.id='{}' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refusal';
         END IF; END",
        config.schema, refused,
    ))
    .execute(&pool)
    .await
    .unwrap();
    let report = test.poll_once(now).await.unwrap();
    assert_eq!(
        (report.accepted, report.quarantined, report.deferred),
        (1, 1, 1)
    );
    assert_eq!(source_count(&pool, &config).await, 1);
    assert!(test.admitted(refused).await.unwrap().is_none());
    assert!(test.admitted(healthy).await.unwrap().is_some());
    let failed = test.search_quarantine(0, 10).await.unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].source_key, poison.to_string());
    assert_eq!(
        failed[0].body.as_deref(),
        Some(b"malformed-json".as_slice())
    );
    assert_eq!(failed[0].code, "invalid-body");
    assert_eq!(
        failed[0].diagnostic_time.as_deref(),
        Some("2020-01-02 03:04:05.000000")
    );
    assert!(test.search_quarantine(0, 11).await.is_err());
    sqlx::query(&format!("DROP TRIGGER {trigger}"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE TRIGGER hold_audit BEFORE UPDATE ON raddle_mysql_external_quarantine
         FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture audit refusal'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let correction = Correction {
        body: bytes.to_vec(),
        alias: None,
    };
    let replay = async || {
        test.replay_quarantined(
            failed[0].sequence,
            &correction,
            "operator",
            "fix",
            now + Duration::seconds(1),
        )
        .await
    };
    assert!(replay().await.is_err());
    assert!(test.admitted(poison).await.unwrap().is_none());
    assert_eq!(test.search_quarantine(0, 10).await.unwrap().len(), 1);
    sqlx::query("DROP TRIGGER hold_audit")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(replay().await.unwrap(), ReplayOutcome::Accepted);
    assert_eq!(replay().await.unwrap(), ReplayOutcome::AlreadyResolved);
    assert_eq!(test.admitted(poison).await.unwrap().unwrap().id(), poison);
    let audit: (Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT replay_actor, replay_reason FROM raddle_mysql_external_quarantine
         WHERE sequence_id=? AND replayed_at IS NOT NULL",
    )
    .bind(failed[0].sequence)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(audit, (b"operator".to_vec(), b"fix".to_vec()));
    insert(&pool, &config, poison, b"malformed-json", None).await;
    insert(&pool, &config, healthy, bytes, None).await;
    let report = test.poll_once(now).await.unwrap();
    assert_eq!((report.accepted, report.duplicates), (1, 2));
    assert!(test.search_quarantine(0, 10).await.unwrap().is_empty());
    assert_eq!(source_count(&pool, &config).await, 0);
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn a_locked_or_oversized_row_does_not_block_other_rows_or_sources() {
    let (pool, config) = fixture().await;
    let test = listener(
        &pool,
        config.clone(),
        Options {
            body_bytes: 32,
            ..controlled()
        },
    );
    test.provision_source().await.unwrap();
    let now = Utc::now();
    let held = Uuid::from_u128(1);
    let oversized = Uuid::from_u128(2);
    let healthy = Uuid::from_u128(3);
    let body = br#"{"quantity":5}"#;
    insert(&pool, &config, held, body, None).await;
    insert(&pool, &config, oversized, &[b'X'; 128], None).await;
    insert(&pool, &config, healthy, body, None).await;
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!(
        "SELECT id FROM `{}`.`incoming` WHERE id=? FOR UPDATE",
        config.schema
    ))
    .bind(held.to_string())
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let report = test.poll_once(now).await.unwrap();
    assert_eq!((report.accepted, report.deferred), (1, 2));
    assert_eq!(source_count(&pool, &config).await, 2);
    tx.commit().await.unwrap();

    let mut other = config.clone();
    other.source = "second".into();
    other.table = "second".into();
    let independent = listener(&pool, other.clone(), controlled());
    independent.provision_source().await.unwrap();
    insert(&pool, &other, healthy, body, None).await;
    let mut owner = pool.acquire().await.unwrap();
    let lock: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(SHA2(?, 256), 0)")
        .bind(format!("`{}`.`incoming`", config.schema))
        .fetch_one(&mut *owner)
        .await
        .unwrap();
    assert_eq!(lock, Some(1));
    assert!(test.poll_once(now).await.unwrap().busy);
    assert_eq!(independent.poll_once(now).await.unwrap().accepted, 1);
    owner.close().await.unwrap();
    assert_eq!(test.poll_once(now).await.unwrap().accepted, 1);
    assert_eq!(source_count(&pool, &config).await, 1);
    pool.close().await;
}
