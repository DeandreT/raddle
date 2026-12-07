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

#[cfg(feature = "nats")]
#[tokio::test]
#[ignore = "requires an isolated loopback JetStream fixture"]
async fn reopened_jetstream_claims_honor_existing_bucket_age_and_native_metadata() {
    use async_nats::jetstream::{self, object_store::Config, stream::StorageType};
    use base64::{Engine, engine::general_purpose::URL_SAFE};
    use futures_util::StreamExt;
    use raddle_claim_check::Nats;
    use sha2::{Digest, Sha256};

    let endpoint = url::Url::parse(&std::env::var("RADDLE_CLAIM_NATS_URL").unwrap()).unwrap();
    assert_eq!(
        (endpoint.scheme(), endpoint.host_str()),
        ("nats", Some("127.0.0.1"))
    );
    let timeout = Duration::from_secs(8);
    let connect = || async {
        let client = tokio::time::timeout(timeout, async_nats::connect(endpoint.as_str()))
            .await
            .unwrap()
            .unwrap();
        jetstream::new(client)
    };
    let provisioner = connect().await;
    let bucket = format!("claim_age_{}", Uuid::new_v4().simple());
    let actual_age = Duration::from_secs(600);
    provisioner
        .create_object_store(Config {
            bucket: bucket.clone(),
            storage: StorageType::File,
            max_age: actual_age,
            ..Config::default()
        })
        .await
        .unwrap();
    let authority = Authority::new(Uuid::new_v4(), [5; 32], 4096).unwrap();
    let tenant = Tenant::new("replay-owner").unwrap();
    let first_context = connect().await;
    let store = Nats::open(&first_context, &bucket, authority.clone(), timeout)
        .await
        .unwrap();
    let now = Utc::now();
    let protected = Put {
        id: Uuid::new_v4(),
        bytes: b"\0native-object-metadata\xff",
        content_type: "application/octet-stream",
        retain_until: now + TimeDelta::minutes(5),
    };
    let declined = Put {
        id: Uuid::new_v4(),
        retain_until: now + TimeDelta::minutes(20),
        ..protected
    };
    assert!(matches!(
        store.put(&tenant, declined).await,
        Err(Error::Rejected)
    ));
    let live = store.put(&tenant, protected).await.unwrap();
    let expired = store
        .put(
            &tenant,
            Put {
                id: Uuid::new_v4(),
                bytes: b"old and eligible",
                retain_until: now - TimeDelta::seconds(1),
                ..protected
            },
        )
        .await
        .unwrap();
    drop(store);
    drop(first_context);

    let context = connect().await;
    let reopened = Nats::open(&context, &bucket, authority, timeout)
        .await
        .unwrap();
    let stream = context.get_stream(format!("OBJ_{bucket}")).await.unwrap();
    assert_eq!(stream.cached_info().config.max_age, actual_age);
    let native = context.get_object_store(&bucket).await.unwrap();
    let mut listing = native.list().await.unwrap();
    let digest = format!(
        "SHA-256={}",
        URL_SAFE.encode(Sha256::digest(protected.bytes))
    );
    let mut native_names = Vec::new();
    while let Some(record) = listing.next().await {
        let record = record.unwrap();
        assert!(!record.deleted);
        assert_eq!(
            record
                .metadata
                .get("raddle-content-type")
                .map(String::as_str),
            Some(protected.content_type)
        );
        if record.digest.as_deref() == Some(digest.as_str()) {
            assert_eq!(record.size, protected.bytes.len());
            assert_eq!(record.chunks, 1);
            native_names.push(record.name);
        }
    }
    assert_eq!(native_names.len(), 1);
    assert_eq!(reopened.put(&tenant, protected).await.unwrap(), live);
    assert_eq!(
        reopened.load(&tenant, &live).await.unwrap().bytes,
        protected.bytes
    );
    assert!(matches!(
        reopened.put(&tenant, declined).await,
        Err(Error::Rejected)
    ));
    let mut cursor = reopened.sweep(&tenant, Utc::now()).await.unwrap();
    let mut removed = 0;
    let mut complete = false;
    for _ in 0..8 {
        let step = cursor.step(1, 1).await.unwrap();
        assert!(step.scanned <= 1 && step.removed <= 1);
        removed += step.removed;
        if step.complete {
            complete = true;
            break;
        }
    }
    assert!(complete);
    assert_eq!(removed, 1);
    assert!(matches!(
        reopened.load(&tenant, &expired).await,
        Err(Error::Expired)
    ));
    assert_eq!(
        reopened.load(&tenant, &live).await.unwrap().bytes,
        protected.bytes
    );
    assert!(!native.info(&native_names[0]).await.unwrap().deleted);
    println!(
        "JetStream claim-check: external bucket maxAge, native MIME/digest, reopened identity, bounded sweep and protected replay token"
    );
    context.delete_object_store(&bucket).await.unwrap();
}
