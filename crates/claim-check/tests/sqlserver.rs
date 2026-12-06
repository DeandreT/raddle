//! SQL Server claim-check tests; the live case requires a disposable database.
#![cfg(feature = "sqlserver")]
#![allow(clippy::unwrap_used)]

use std::{net::SocketAddr, time::Duration};

use chrono::{TimeDelta, Utc};
use raddle_claim_check::{Authority, Error, Put, SqlServer, Store, Tenant};
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use uuid::Uuid;

const TIMEOUT: Duration = Duration::from_secs(10);

fn authority() -> Authority {
    Authority::new(Uuid::new_v4(), [91; 32], 1_048_576).unwrap()
}

#[tokio::test]
async fn invalid_configuration_and_scope_never_open_a_connection() {
    async fn never_connect() -> Result<Client<Compat<TcpStream>>, Error> {
        panic!("invalid inputs must be refused before opening a connection");
    }
    let auth = authority();
    for invalid in ["", "other.schema", "schema]", "0schema", "päyloads", "a b"] {
        assert!(matches!(
            SqlServer::new(never_connect, auth.clone(), invalid, "payloads", TIMEOUT),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            SqlServer::new(never_connect, auth.clone(), "claims", invalid, TIMEOUT),
            Err(Error::Invalid)
        ));
    }
    assert!(matches!(
        SqlServer::new(
            never_connect,
            auth.clone(),
            "claims",
            "payloads",
            Duration::ZERO
        ),
        Err(Error::Invalid)
    ));
    let store = SqlServer::new(never_connect, auth, "claims", "payloads", TIMEOUT).unwrap();
    let tenant = Tenant::new("north").unwrap();
    let bad_token = serde_json::from_str("\"wrong\"").unwrap();
    assert!(matches!(
        store.load(&tenant, &bad_token).await,
        Err(Error::Token)
    ));
    assert_eq!(store.delete(&tenant, &bad_token).await, Err(Error::Token));
    assert_eq!(
        store.sweep(&tenant, Utc::now(), 0).await,
        Err(Error::Invalid)
    );
}

#[tokio::test]
async fn a_failed_factory_does_not_mark_provisioning_complete() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let attempts = AtomicUsize::new(0);
    let connect = || async {
        attempts.fetch_add(1, Ordering::Relaxed);
        Err::<Client<Compat<TcpStream>>, _>(Error::Rejected)
    };
    let store = SqlServer::new(connect, authority(), "claims", "payloads", TIMEOUT).unwrap();
    assert_eq!(store.provision().await, Err(Error::Rejected));
    assert_eq!(store.provision().await, Err(Error::Rejected));
    assert_eq!(attempts.into_inner(), 2);
}

#[tokio::test]
#[ignore = "requires an approved, isolated SQL Server with the raddle_claim_test database"]
async fn sqlserver_immutable_lob_round_trip_and_bounded_cleanup() {
    let connection = std::env::var("RADDLE_CLAIM_SQLSERVER_TEST_CONNECTION").unwrap();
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
    let database = fixture
        .simple_query("SELECT DB_NAME()")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(database.get::<&str, _>(0), Some("raddle_claim_test"));
    let schema = format!("claims_{}", Uuid::new_v4().simple());
    let auth = authority();
    let first = SqlServer::new(connect, auth.clone(), &schema, "payloads", TIMEOUT).unwrap();
    let second = SqlServer::new(connect, auth.clone(), &schema, "payloads", TIMEOUT).unwrap();
    let north = Tenant::new("north").unwrap();
    let south = Tenant::new("south").unwrap();
    let bytes: Vec<_> = (0..65_536).map(|i| (i % 256) as u8).collect();
    let live = Put {
        id: Uuid::new_v4(),
        bytes: &bytes,
        content_type: "application/pdf",
        retain_until: Utc::now() + TimeDelta::days(1),
    };
    let (left, right) = tokio::join!(first.put(&north, live), second.put(&north, live));
    let token = left.unwrap();
    assert_eq!(token, right.unwrap());
    let index = fixture
        .query(
            "SELECT COUNT(*) FROM sys.indexes WHERE object_id = OBJECT_ID(@P1) AND name = N'payloads_expiry'",
            &[&format!("{schema}.payloads")],
        )
        .await.unwrap().into_row().await.unwrap().unwrap();
    assert_eq!(index.get::<i32, _>(0), Some(1));
    let old = Put {
        retain_until: Utc::now() - TimeDelta::days(1),
        ..live
    };
    let old_north = first.put(&north, old).await.unwrap();
    let old_south = first.put(&south, old).await.unwrap();
    let second_north = first
        .put(
            &north,
            Put {
                id: Uuid::new_v4(),
                ..old
            },
        )
        .await
        .unwrap();
    let reopened = SqlServer::new(connect, auth, &schema, "payloads", TIMEOUT).unwrap();
    let payload = reopened.load(&north, &token).await.unwrap();
    assert_eq!(payload.bytes, bytes);
    assert_eq!(payload.content_type, live.content_type);
    assert!(matches!(
        reopened.load(&south, &token).await,
        Err(Error::Token)
    ));
    let cutoff = Utc::now();
    let (left, right) = tokio::join!(
        reopened.sweep(&north, cutoff, 1),
        first.sweep(&north, cutoff, 1)
    );
    assert_eq!((left.unwrap(), right.unwrap()), (1, 1));
    assert_eq!(reopened.sweep(&north, cutoff, 1).await.unwrap(), 0);
    for expired in [&old_north, &second_north] {
        assert!(matches!(
            reopened.load(&north, expired).await,
            Err(Error::Expired)
        ));
    }
    assert_eq!(
        reopened.load(&south, &old_south).await.unwrap().bytes,
        bytes
    );
    assert_eq!(reopened.load(&north, &token).await.unwrap().bytes, bytes);
    reopened.delete(&north, &token).await.unwrap();
    reopened.delete(&north, &token).await.unwrap();
    assert!(matches!(
        reopened.load(&north, &token).await,
        Err(Error::Missing)
    ));
    fixture
        .simple_query(format!(
            "DROP TABLE [{schema}].[payloads]; DROP SCHEMA [{schema}];"
        ))
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
}
