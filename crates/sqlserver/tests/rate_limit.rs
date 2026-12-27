//! SQL Server shared quota contract with a separately approved loopback fixture.
#![allow(clippy::unwrap_used)]

use std::{net::SocketAddr, num::NonZeroU32, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle_sqlserver::{Error, RateLimitBucket, RateLimitStore};
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use uuid::Uuid;

const TIMEOUT: Duration = Duration::from_secs(10);
const WIDTH: Duration = Duration::from_secs(7);

fn bucket(now: DateTime<Utc>, limit: u32) -> RateLimitBucket {
    RateLimitBucket::aligned(now, WIDTH, NonZeroU32::new(limit).unwrap()).unwrap()
}

#[tokio::test]
async fn identical_utc_buckets_and_failed_input_open_no_connection() {
    async fn unused_connection() -> Result<Client<Compat<TcpStream>>, Error> {
        panic!("must not open a connection for invalid input")
    }
    let origin = DateTime::parse_from_rfc3339("0001-01-01T00:00:00Z")
        .unwrap()
        .to_utc();
    assert_eq!(bucket(origin, 2), bucket(origin + TimeDelta::seconds(6), 2));
    assert_ne!(bucket(origin, 2), bucket(origin + TimeDelta::seconds(7), 2));
    assert!(matches!(
        RateLimitBucket::aligned(origin, Duration::from_nanos(99), NonZeroU32::MIN),
        Err(Error::Invalid)
    ));
    assert!(matches!(
        RateLimitBucket::aligned(origin - TimeDelta::seconds(1), WIDTH, NonZeroU32::MIN),
        Err(Error::Invalid)
    ));
    assert!(matches!(
        RateLimitStore::new(unused_connection, "x.y", "quota", TIMEOUT),
        Err(Error::Invalid)
    ));
    let store = RateLimitStore::new(unused_connection, "limits", "quota", TIMEOUT).unwrap();
    assert_eq!(
        store
            .try_acquire("", bucket(origin, 2), NonZeroU32::MIN)
            .await,
        Err(Error::Invalid)
    );
    assert_eq!(
        store
            .try_acquire(&"ü".repeat(251), bucket(origin, 2), NonZeroU32::MIN)
            .await,
        Err(Error::Invalid)
    );
}

#[tokio::test]
async fn unavailable_database_does_not_return_a_permit() {
    let connect = || async { Err::<Client<Compat<TcpStream>>, _>(Error::Uncertain) };
    let store = RateLimitStore::new(connect, "limits", "quota", TIMEOUT).unwrap();
    assert_eq!(
        store
            .try_acquire("orders", bucket(Utc::now(), 2), NonZeroU32::MIN)
            .await,
        Err(Error::Uncertain)
    );
}

#[tokio::test]
#[ignore = "requires approved SQL Server and a disposable raddle_rate_limit_test database"]
async fn shared_sqlserver_windows_count_weighted_grants_and_denials() {
    let connection = std::env::var("RADDLE_RATE_SQLSERVER_TEST_CONNECTION").unwrap();
    let config = Config::from_ado_string(&connection)
        .map_err(|_| Error::Invalid)
        .unwrap();
    let address: SocketAddr = config.get_addr().parse().unwrap();
    assert!(address.ip().is_loopback());
    let connect = || {
        let config = config.clone();
        async move {
            let tcp = TcpStream::connect(address)
                .await
                .map_err(|_| Error::Uncertain)?;
            Client::connect(config, tcp.compat_write())
                .await
                .map_err(|_| Error::Uncertain)
        }
    };
    let mut fixture = connect().await.unwrap();
    let db = fixture
        .simple_query("SELECT DB_NAME()")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(db.get::<&str, _>(0), Some("raddle_rate_limit_test"));
    let schema = format!("quota_{}", Uuid::new_v4().simple());
    let first = RateLimitStore::new(connect, &schema, "windows", TIMEOUT).unwrap();
    let second = RateLimitStore::new(connect, &schema, "windows", TIMEOUT).unwrap();
    let (a, b) = tokio::join!(first.provision(), second.provision());
    a.unwrap();
    b.unwrap();
    let now = Utc::now();
    let ones = bucket(now, 2);
    let (a, b, c) = tokio::join!(
        first.try_acquire("orders", ones, NonZeroU32::MIN),
        second.try_acquire("orders", ones, NonZeroU32::MIN),
        first.try_acquire("orders", ones, NonZeroU32::MIN),
    );
    let mut acquisitions = [a.unwrap(), b.unwrap(), c.unwrap()];
    acquisitions.sort_by_key(|case| case.current_count);
    assert_eq!(
        acquisitions.map(|case| (case.current_count, case.allowed)),
        [(1, true), (2, true), (3, false)]
    );
    assert!(acquisitions[2].retry_at.is_some());
    let next = bucket(now + TimeDelta::seconds(7), 2);
    assert_eq!(
        second
            .try_acquire("orders", next, NonZeroU32::MIN)
            .await
            .unwrap()
            .current_count,
        1
    );
    assert!(
        first
            .try_acquire("Orders", ones, NonZeroU32::MIN)
            .await
            .unwrap()
            .allowed
    );
    let weighted = bucket(now, 3);
    let quantity = NonZeroU32::new(2).unwrap();
    assert!(
        first
            .try_acquire("weighted", weighted, quantity)
            .await
            .unwrap()
            .allowed
    );
    let denied = second
        .try_acquire("weighted", weighted, quantity)
        .await
        .unwrap();
    assert_eq!((denied.allowed, denied.current_count), (false, 4));
    fixture
        .simple_query(format!(
            "DROP TABLE [{schema}].[windows]; DROP SCHEMA [{schema}];"
        ))
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
}
