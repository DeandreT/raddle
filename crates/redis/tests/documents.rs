//! Plain mapped documents against an isolated, real Redis server.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle_redis::{DocumentStore, MultiplexedConnection};
use serde::{Deserialize, Serialize};

const DATABASE: u8 = 3;
const TENANT: Option<&str> = Some("north");
const TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Quote {
    id: u32,
    amount: u32,
}

async fn connect(database: u8) -> MultiplexedConnection {
    let mut url = url::Url::parse(&std::env::var("RADDLE_REDIS_URL").unwrap()).unwrap();
    url.set_path(&format!("/{database}"));
    let config = redis::AsyncConnectionConfig::new()
        .set_connection_timeout(TIMEOUT)
        .set_response_timeout(TIMEOUT);
    redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection_with_config(&config)
        .await
        .unwrap()
}

fn key(prefix: &str, tenant: Option<&str>, id: u32) -> String {
    match tenant {
        Some(tenant) => format!("{prefix}:quote:tenant:{}:{tenant}:{id}", tenant.len()),
        None => format!("{prefix}:quote:unscoped:{id}"),
    }
}

fn mapping(connection: MultiplexedConnection, prefix: &str) -> DocumentStore<Quote, u32> {
    let prefix = prefix.to_owned();
    DocumentStore::from_connection(
        connection,
        TIMEOUT,
        |quote: &Quote| &quote.id,
        move |tenant, id| key(&prefix, tenant, *id),
    )
    .unwrap()
}

async fn ttl(connection: &mut MultiplexedConnection, key: &str) -> i64 {
    redis::cmd("PTTL")
        .arg(key)
        .query_async(connection)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires disposable standalone Redis with numbered databases"]
async fn typed_documents_are_visible_immediately_in_the_mapped_database_and_scope() {
    let prefix = uuid::Uuid::new_v4().simple().to_string();
    let writer = mapping(connect(DATABASE).await, &prefix)
        .with_expiry(Duration::from_secs(120))
        .unwrap();
    let mut observer_connection = connect(DATABASE).await;
    let observer = mapping(observer_connection.clone(), &prefix);
    let default_db = mapping(connect(0).await, &prefix);

    let mut quote = Quote { id: 17, amount: 40 };
    let independent = Quote { id: 17, amount: 99 };
    assert_eq!(observer.load(TENANT, &quote.id).await.unwrap(), None);
    assert_eq!(observer.load(None, &quote.id).await.unwrap(), None);
    writer.store(TENANT, &quote).await.unwrap();
    assert_eq!(
        observer.load(TENANT, &quote.id).await.unwrap().as_ref(),
        Some(&quote)
    );
    assert_eq!(default_db.load(TENANT, &quote.id).await.unwrap(), None);
    observer.store(None, &independent).await.unwrap();
    let mapped_key = key(&prefix, TENANT, quote.id);
    let independent_key = key(&prefix, None, independent.id);
    let kind: String = redis::cmd("TYPE")
        .arg(&mapped_key)
        .query_async(&mut observer_connection)
        .await
        .unwrap();
    assert_eq!(kind, "string");
    assert_eq!(ttl(&mut observer_connection, &independent_key).await, -1);
    assert!((90_000..=120_000).contains(&ttl(&mut observer_connection, &mapped_key).await));
    println!(
        "second client sees immediate JSON-string write in DB {DATABASE}; same key in DB 0 is absent"
    );

    let shortened: bool = redis::cmd("PEXPIRE")
        .arg(&mapped_key)
        .arg(30_000)
        .query_async(&mut observer_connection)
        .await
        .unwrap();
    assert!(shortened);
    quote.amount = 55;
    assert_eq!(
        observer
            .load(TENANT, &quote.id)
            .await
            .unwrap()
            .unwrap()
            .amount,
        40
    );
    assert!((1..=30_000).contains(&ttl(&mut observer_connection, &mapped_key).await));
    writer.store(TENANT, &quote).await.unwrap();
    assert_eq!(
        observer.load(TENANT, &quote.id).await.unwrap().as_ref(),
        Some(&quote)
    );
    assert!((90_000..=120_000).contains(&ttl(&mut observer_connection, &mapped_key).await));
    drop(writer);

    let reopened = mapping(connect(DATABASE).await, &prefix);
    assert_eq!(
        reopened.load(TENANT, &quote.id).await.unwrap().as_ref(),
        Some(&quote)
    );
    assert_eq!(
        reopened.load(None, &quote.id).await.unwrap().as_ref(),
        Some(&independent)
    );
    println!(
        "load did not refresh expiry; overwrite did; reopened mapping sees the new value and the unchanged unscoped value"
    );

    reopened.delete(TENANT, &quote).await.unwrap();
    assert_eq!(observer.load(TENANT, &quote.id).await.unwrap(), None);
    reopened.delete_by_id(TENANT, &quote.id).await.unwrap();
    assert_eq!(
        observer.load(None, &quote.id).await.unwrap().as_ref(),
        Some(&independent)
    );
    reopened.delete_by_id(None, &quote.id).await.unwrap();
    assert_eq!(observer.load(None, &quote.id).await.unwrap(), None);
    println!(
        "both delete forms remove immediately; a repeated delete succeeds, and the independent identity remains until explicitly deleted"
    );
}
