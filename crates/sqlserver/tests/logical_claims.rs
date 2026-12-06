//! SQL Server logical claim checks; the live case requires explicit engine approval.
#![allow(clippy::unwrap_used)]

use std::{net::SocketAddr, time::Duration};

use chrono::{TimeDelta, Utc};
use raddle_sqlserver::logical_claims::{Claims, Error, Mode};
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn invalid_claims_are_local_and_unavailable_store_confirms_no_owner() {
    async fn no_connection() -> Result<Client<Compat<TcpStream>>, Error> {
        panic!("invalid claim opened a connection")
    }
    let claims = Claims::new(no_connection, "claims", Mode::Hash, WAIT).unwrap();
    assert_eq!(
        claims.reserve("", Some(Uuid::new_v4()), Utc::now()).await,
        Err(Error::Invalid)
    );
    assert_eq!(
        claims.reserve("name", Some(Uuid::nil()), Utc::now()).await,
        Err(Error::Invalid)
    );
    assert_eq!(claims.exists(&"𐐀".repeat(126)).await, Err(Error::Invalid));
    assert_eq!(claims.reap(Utc::now(), 0).await, Err(Error::Invalid));
    let connect = || async { Err::<Client<Compat<TcpStream>>, _>(Error::Uncertain) };
    let claims = Claims::new(connect, "claims", Mode::Hash, WAIT).unwrap();
    assert_eq!(
        claims
            .reserve("valid", Some(Uuid::new_v4()), Utc::now())
            .await,
        Err(Error::Uncertain)
    );
}

#[tokio::test]
#[ignore = "requires approved SQL Server and a disposable raddle_logical_claims_test database"]
async fn selected_modes_claim_and_recover_without_sharing_keys() {
    let config = Config::from_ado_string(
        &std::env::var("RADDLE_LOGICAL_SQLSERVER_TEST_CONNECTION").unwrap(),
    )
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
    let mut client = connect().await.unwrap();
    let database = client
        .simple_query("SELECT DB_NAME()")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        database.get::<&str, _>(0),
        Some("raddle_logical_claims_test")
    );
    let schema = format!("claims_{}", Uuid::new_v4().simple());
    client
        .simple_query(format!("CREATE SCHEMA [{schema}]"))
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    for mode in [Mode::Hash, Mode::String] {
        let claims = Claims::new(connect, &schema, mode, WAIT).unwrap();
        let rival = Claims::new(connect, &schema, mode, WAIT).unwrap();
        let (a, b) = tokio::join!(claims.provision(), rival.provision());
        a.unwrap();
        b.unwrap();
        let now = Utc::now();
        let early = now - TimeDelta::hours(1);
        let later = now + TimeDelta::hours(1);
        assert!(!claims.exists("José").await.unwrap());
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let (left, right) = tokio::join!(
            claims.reserve("José", Some(a), early),
            rival.reserve("José", Some(b), early)
        );
        let (winner, loser) = match (left.unwrap(), right.unwrap()) {
            (true, false) => (a, b),
            (false, true) => (b, a),
            result => panic!("expected one winning reservation: {result:?}"),
        };
        assert!(claims.reserve("José", Some(winner), later).await.unwrap());
        assert!(!rival.reserve("José", Some(loser), later).await.unwrap());
        assert!(!rival.release("José", None).await.unwrap());
        assert!(!rival.release("José", Some(loser)).await.unwrap());
        if mode == Mode::Hash {
            assert!(claims.reserve("jose", None, early).await.unwrap());
            assert_eq!(rival.reap(now, 1).await.unwrap(), 1);
        } else {
            let row = client
                .simple_query("SELECT CAST(CASE WHEN N'José'=N'jose' THEN 1 ELSE 0 END AS bit)")
                .await
                .unwrap()
                .into_row()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                claims.exists("jose").await.unwrap(),
                row.get::<bool, _>(0).unwrap()
            );
        }
        assert_eq!(claims.reap(now, 1).await.unwrap(), 0);
        assert!(claims.exists("José").await.unwrap());
        assert!(claims.release("José", Some(winner)).await.unwrap());
        assert!(claims.reserve("mode-witness", None, later).await.unwrap());
        if mode == Mode::String {
            assert!(
                Claims::new(connect, &schema, Mode::Hash, WAIT)
                    .unwrap()
                    .exists("mode-witness")
                    .await
                    .unwrap()
            );
        }
    }
    client.simple_query(format!(
        "DROP TABLE [{schema}].[raddle_logical_deduplication], [{schema}].[raddle_logical_deduplication_hashed]; DROP SCHEMA [{schema}];"
    )).await.unwrap().into_results().await.unwrap();
}
