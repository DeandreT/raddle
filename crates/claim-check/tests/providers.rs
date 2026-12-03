//! Real, explicitly selected PostgreSQL and JetStream claim-check stores.
#![cfg(any(feature = "postgres", feature = "nats"))]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle_claim_check::{Authority, Error, Put, Store, Tenant};
use uuid::Uuid;

const TIMEOUT: Duration = Duration::from_secs(12);

fn authority() -> Authority {
    Authority::new(Uuid::new_v4(), [91; 32], 1_048_576).unwrap()
}

fn put(bytes: &[u8]) -> Put<'_> {
    Put {
        id: Uuid::new_v4(),
        bytes,
        content_type: "application/pdf",
        retain_until: Utc::now() + TimeDelta::days(1),
    }
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL Unix-socket fixture"]
async fn postgres_immutable_round_trip_and_bounded_cleanup() {
    use raddle_claim_check::Postgres;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

    let socket = std::path::PathBuf::from(std::env::var_os("RADDLE_CLAIM_PG_SOCKET").unwrap());
    assert!(socket.is_absolute());
    let port = std::env::var("RADDLE_CLAIM_PG_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let options = PgConnectOptions::new()
        .socket(socket)
        .port(port)
        .username("raddle")
        .database("postgres");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .unwrap();
    assert!(
        sqlx::query_scalar::<_, Option<String>>("SELECT inet_server_addr()::text")
            .fetch_one(&pool)
            .await
            .unwrap()
            .is_none()
    );
    let auth = authority();
    let schema = format!("claims_{}", Uuid::new_v4().simple());
    let store = Postgres::new(pool.clone(), auth.clone(), &schema, "payloads", TIMEOUT).unwrap();
    let (first, second) = tokio::join!(store.provision(), store.provision());
    first.unwrap();
    second.unwrap();
    let a = Tenant::new("a").unwrap();
    let b = Tenant::new("b").unwrap();
    let bytes = [0, 255, 13, 10, 42];
    let live = put(&bytes);
    let (left, right) = tokio::join!(store.put(&a, live), store.put(&a, live));
    let live_token = left.unwrap();
    assert_eq!(right.unwrap(), live_token);
    let past = Put {
        retain_until: Utc::now() - TimeDelta::days(1),
        ..live
    };
    let old_a = store.put(&a, past).await.unwrap();
    let old_b = store.put(&b, past).await.unwrap();
    let old_extra = store
        .put(
            &a,
            Put {
                id: Uuid::new_v4(),
                ..past
            },
        )
        .await
        .unwrap();
    let reopened = Postgres::new(pool.clone(), auth, &schema, "payloads", TIMEOUT).unwrap();
    let payload = reopened.load(&a, &live_token).await.unwrap();
    assert_eq!(payload.bytes, bytes);
    assert_eq!(payload.content_type, "application/pdf");
    assert!(matches!(
        reopened.load(&b, &live_token).await,
        Err(Error::Token)
    ));
    let cutoff = Utc::now();
    let (left, right) = tokio::join!(store.sweep(&a, cutoff, 1), reopened.sweep(&a, cutoff, 1));
    assert_eq!((left.unwrap(), right.unwrap()), (1, 1));
    assert_eq!(reopened.sweep(&a, cutoff, 1).await.unwrap(), 0);
    assert!(matches!(
        reopened.load(&a, &old_a).await,
        Err(Error::Expired)
    ));
    assert!(matches!(
        reopened.load(&a, &old_extra).await,
        Err(Error::Expired)
    ));
    assert_eq!(reopened.load(&b, &old_b).await.unwrap().bytes, bytes);
    assert_eq!(reopened.load(&a, &live_token).await.unwrap().bytes, bytes);
    reopened.delete(&a, &live_token).await.unwrap();
    reopened.delete(&a, &live_token).await.unwrap();
    assert!(matches!(
        reopened.load(&a, &live_token).await,
        Err(Error::Missing)
    ));
    sqlx::query(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

#[cfg(feature = "nats")]
#[tokio::test]
#[ignore = "requires an isolated loopback JetStream server"]
async fn nats_real_object_store_and_retained_sweep_cursor() {
    use async_nats::jetstream::{self, object_store::Config, stream::StorageType};
    use raddle_claim_check::Nats;
    use tokio::io::AsyncReadExt;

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
    let client = tokio::time::timeout(TIMEOUT, async_nats::connect(endpoint.as_str()))
        .await
        .unwrap()
        .unwrap();
    let context = jetstream::new(client);
    let bucket = format!("claims_{}", Uuid::new_v4().simple());
    let auth = authority();
    let store = Nats::declare(
        &context,
        Config {
            bucket: bucket.clone(),
            storage: StorageType::File,
            max_bytes: 8 * 1024 * 1024,
            ..Default::default()
        },
        auth.clone(),
        TIMEOUT,
    )
    .await
    .unwrap();
    let reopened = Nats::open(&context, &bucket, auth, TIMEOUT).await.unwrap();
    let a = Tenant::new("a").unwrap();
    let b = Tenant::new("b").unwrap();
    let bytes: Vec<u8> = (0..=255).cycle().take(270_000).collect();
    let current = put(&bytes);
    let (left, right) = tokio::join!(store.put(&a, current), reopened.put(&a, current));
    let live_token = left.unwrap();
    assert_eq!(right.unwrap(), live_token);
    let native = context.get_object_store(&bucket).await.unwrap();
    let mut listing = native.list().await.unwrap();
    use futures_util::StreamExt;
    let entry = listing.next().await.unwrap().unwrap();
    assert_eq!(entry.chunks, 3);
    assert_eq!(entry.metadata["raddle-content-type"], "application/pdf");
    assert!(listing.next().await.is_none());
    let mut read = native.get(&entry.name).await.unwrap();
    let mut native_bytes = Vec::new();
    read.read_to_end(&mut native_bytes).await.unwrap();
    assert_eq!(native_bytes, bytes);
    assert_eq!(reopened.load(&a, &live_token).await.unwrap().bytes, bytes);
    assert!(matches!(
        reopened.load(&b, &live_token).await,
        Err(Error::Token)
    ));

    let past = Put {
        retain_until: Utc::now() - TimeDelta::days(1),
        ..put(b"expired bytes")
    };
    let other = store.put(&b, past).await.unwrap();
    let expired = store.put(&a, past).await.unwrap();
    let cutoff = Utc::now();
    let mut scan = reopened.sweep(&a, cutoff).await.unwrap();
    let prefix = scan.step(1, 1).await.unwrap();
    assert_eq!(
        (prefix.scanned, prefix.removed, prefix.complete),
        (1, 0, false)
    );
    let mut removed = 0;
    let mut complete = false;
    for _ in 0..4 {
        let step = scan.step(1, 1).await.unwrap();
        assert!(step.scanned <= 1);
        removed += step.removed;
        if step.complete {
            complete = true;
            break;
        }
    }
    assert_eq!((removed, complete), (1, true));
    assert!(matches!(
        reopened.load(&a, &expired).await,
        Err(Error::Expired)
    ));
    assert_eq!(reopened.load(&b, &other).await.unwrap().bytes, past.bytes);
    assert_eq!(reopened.load(&a, &live_token).await.unwrap().bytes, bytes);
    reopened.delete(&a, &live_token).await.unwrap();
    reopened.delete(&a, &live_token).await.unwrap();
    assert!(matches!(
        reopened.load(&a, &live_token).await,
        Err(Error::Missing)
    ));
    context.delete_object_store(&bucket).await.unwrap();

    let ttl_bucket = format!("ttl_{}", Uuid::new_v4().simple());
    let ttl_store = Nats::declare(
        &context,
        Config {
            bucket: ttl_bucket.clone(),
            storage: StorageType::Memory,
            max_age: Duration::from_secs(6),
            max_bytes: 1024 * 1024,
            ..Default::default()
        },
        authority(),
        TIMEOUT,
    )
    .await
    .unwrap();
    assert_eq!(
        ttl_store.put(&a, put(b"deadline exceeds broker TTL")).await,
        Err(Error::Rejected)
    );
    let short = Put {
        retain_until: Utc::now() + TimeDelta::seconds(3),
        ..put(b"broker TTL")
    };
    let token = ttl_store.put(&a, short).await.unwrap();
    assert_eq!(ttl_store.load(&a, &token).await.unwrap().bytes, short.bytes);
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert!(matches!(
        ttl_store.load(&a, &token).await,
        Err(Error::Expired)
    ));
    context.delete_object_store(&ttl_bucket).await.unwrap();
}
