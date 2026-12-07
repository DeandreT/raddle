//! Real filesystem and PostgreSQL expiry through application-owned host services.
#![cfg(all(feature = "hosted-expiry", feature = "postgres"))]
#![allow(clippy::unwrap_used)]

use std::{path::PathBuf, time::Duration};

use chrono::{TimeDelta, Utc};
use raddle_claim_check::{Authority, Error, Filesystem, Postgres, Put, Store, Tenant, expiry};
use raddle_host::Host;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated PostgreSQL Unix-socket fixture"]
async fn host_drains_independent_bounded_expiry_services_and_joins_them() {
    let socket = PathBuf::from(std::env::var_os("RADDLE_CLAIM_PG_SOCKET").unwrap());
    assert!(socket.is_absolute());
    let port = std::env::var("RADDLE_CLAIM_PG_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .port(port)
                .username("raddle")
                .database("postgres"),
        )
        .await
        .unwrap();
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT inet_server_addr() IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    let schema = format!("hosted_expiry_{}", Uuid::new_v4().simple());
    let auth = || Authority::new(Uuid::new_v4(), [4; 32], 4096).unwrap();
    let postgres = Postgres::new(
        pool.clone(),
        auth(),
        &schema,
        "claims",
        Duration::from_secs(5),
    )
    .unwrap();
    postgres.provision().await.unwrap();
    let folder = tempfile::tempdir().unwrap();
    let files = Filesystem::open(folder.path(), auth()).unwrap();
    let north = Tenant::new("north").unwrap();
    let south = Tenant::new("south").unwrap();
    let old = || Put {
        id: Uuid::new_v4(),
        bytes: b"expired",
        content_type: "application/octet-stream",
        retain_until: Utc::now() - TimeDelta::hours(1),
    };
    let live = Put {
        retain_until: Utc::now() + TimeDelta::hours(1),
        ..old()
    };
    let file_live = files.put(&north, live).await.unwrap();
    let database_live = postgres.put(&north, live).await.unwrap();
    let file_neighbor = files.put(&south, old()).await.unwrap();
    let database_neighbor = postgres.put(&south, old()).await.unwrap();
    let mut expired = Vec::new();
    for _ in 0..4 {
        expired.push((
            files.put(&north, old()).await.unwrap(),
            postgres.put(&north, old()).await.unwrap(),
        ));
    }

    let mut host = Host::new(Duration::from_secs(10)).unwrap();
    let cadence = Duration::from_millis(20);
    expiry::register(
        &mut host,
        "files-expiry",
        expiry::Source::Filesystem(files.clone()),
        north.clone(),
        cadence,
        2,
    )
    .unwrap();
    expiry::register(
        &mut host,
        "db-expiry",
        expiry::Source::Postgres(postgres.clone()),
        north.clone(),
        cadence,
        2,
    )
    .unwrap();
    expiry::register(
        &mut host,
        "managed-expiry",
        expiry::Source::ProviderLifecycle,
        north.clone(),
        cadence,
        2,
    )
    .unwrap();
    let lifecycle = host.handle();
    assert_eq!(lifecycle.snapshot().services.len(), 2);
    let task = tokio::spawn(host.run());
    tokio::time::sleep(Duration::from_secs(1)).await;
    lifecycle.shutdown();
    task.await.unwrap().unwrap();
    assert!(!lifecycle.snapshot().running);
    for (file, row) in expired {
        assert!(matches!(
            files.load(&north, &file).await,
            Err(Error::Expired)
        ));
        assert!(matches!(
            postgres.load(&north, &row).await,
            Err(Error::Expired)
        ));
    }
    assert_eq!(
        files.load(&north, &file_live).await.unwrap().bytes,
        b"expired"
    );
    assert_eq!(
        postgres.load(&north, &database_live).await.unwrap().bytes,
        b"expired"
    );
    assert_eq!(
        files.load(&south, &file_neighbor).await.unwrap().bytes,
        b"expired"
    );
    assert_eq!(
        postgres
            .load(&south, &database_neighbor)
            .await
            .unwrap()
            .bytes,
        b"expired"
    );
    sqlx::query(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

#[cfg(feature = "nats")]
#[tokio::test]
#[ignore = "requires an isolated loopback JetStream fixture"]
async fn host_resumes_the_jetstream_scan_between_bounded_ticks() {
    use async_nats::jetstream::{self, object_store::Config, stream::StorageType};
    use raddle_claim_check::Nats;

    let endpoint = url::Url::parse(&std::env::var("RADDLE_CLAIM_NATS_URL").unwrap()).unwrap();
    assert_eq!(
        (endpoint.scheme(), endpoint.host_str()),
        ("nats", Some("127.0.0.1"))
    );
    assert!(
        endpoint.port().is_some()
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
    );
    let timeout = Duration::from_secs(8);
    let client = tokio::time::timeout(timeout, async_nats::connect(endpoint.as_str()))
        .await
        .unwrap()
        .unwrap();
    let context = jetstream::new(client);
    let bucket = format!("host_expiry_{}", Uuid::new_v4().simple());
    let store = Nats::declare(
        &context,
        Config {
            bucket: bucket.clone(),
            storage: StorageType::File,
            max_bytes: 1_048_576,
            ..Config::default()
        },
        Authority::new(Uuid::new_v4(), [4; 32], 4096).unwrap(),
        timeout,
    )
    .await
    .unwrap();
    let north = Tenant::new("north").unwrap();
    let south = Tenant::new("south").unwrap();
    let old = || Put {
        id: Uuid::new_v4(),
        bytes: b"original",
        content_type: "application/octet-stream",
        retain_until: Utc::now() - TimeDelta::hours(1),
    };
    let live = store
        .put(
            &north,
            Put {
                retain_until: Utc::now() + TimeDelta::hours(1),
                ..old()
            },
        )
        .await
        .unwrap();
    let neighbor = store.put(&south, old()).await.unwrap();
    let mut expired = Vec::new();
    for _ in 0..4 {
        expired.push(store.put(&north, old()).await.unwrap());
    }
    let mut host = Host::new(Duration::from_secs(10)).unwrap();
    expiry::register(
        &mut host,
        "jetstream-expiry",
        expiry::Source::JetStream(std::sync::Arc::new(store.clone())),
        north.clone(),
        Duration::from_millis(25),
        1,
    )
    .unwrap();
    let control = host.handle();
    let task = tokio::spawn(host.run());
    tokio::time::sleep(Duration::from_secs(1)).await;
    control.shutdown();
    task.await.unwrap().unwrap();
    for token in expired {
        assert!(matches!(
            store.load(&north, &token).await,
            Err(Error::Expired)
        ));
    }
    assert_eq!(store.load(&north, &live).await.unwrap().bytes, b"original");
    assert_eq!(
        store.load(&south, &neighbor).await.unwrap().bytes,
        b"original"
    );
    context.delete_object_store(&bucket).await.unwrap();
}
