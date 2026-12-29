//! Run seed and reopen in separate processes around a clean broker replacement.
//! The private handoff file lives outside the broker's retained data directory.
#![cfg(feature = "nats")]
#![allow(clippy::unwrap_used)]

use std::{fs::File, path::PathBuf, sync::Arc, time::Duration};

use async_nats::jetstream::{self, object_store::Config, stream::StorageType};
use chrono::{TimeDelta, Utc};
use futures_util::StreamExt;
use raddle_claim_check::{Authority, Error, Nats, NatsScan, Put, Store, Tenant, Token};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(8);
const AGE: Duration = Duration::from_secs(600);
const BODY: &[u8] = b"\0original restart claim\xff";
const MIME: &str = "application/octet-stream";

#[derive(Serialize, Deserialize)]
struct Handoff {
    server: String,
    scope: Uuid,
    deadline_ms: i64,
    live: Token,
    expired: Token,
}

#[tokio::test]
#[ignore = "requires a fresh private JetStream store"]
async fn seed_file_backed_claims() {
    tokio::time::timeout(WAIT * 6, run(true)).await.unwrap();
}

#[tokio::test]
#[ignore = "requires seed followed by broker replacement on the same store"]
async fn reopen_original_claim_after_broker_restart() {
    tokio::time::timeout(WAIT * 6, run(false)).await.unwrap();
}

async fn run(seed: bool) {
    let path = PathBuf::from(std::env::var_os("RADDLE_CLAIM_HANDOFF").unwrap());
    assert!(path.is_absolute());
    let previous: Option<Handoff> =
        (!seed).then(|| serde_json::from_reader(File::open(&path).unwrap()).unwrap());
    let scope = previous.as_ref().map_or_else(Uuid::new_v4, |h| h.scope);
    let bucket = format!("restart_{}", scope.simple());
    let authority = Authority::new(scope, [5; 32], 4096).unwrap();
    let tenant = Tenant::new("replay-owner").unwrap();
    let endpoint = url::Url::parse(&std::env::var("RADDLE_CLAIM_NATS_URL").unwrap()).unwrap();
    assert_eq!(endpoint.scheme(), "nats");
    assert_eq!(endpoint.host_str(), Some("127.0.0.1"));
    let closed = Arc::new(Notify::new());
    let signal = closed.clone();
    let options = async_nats::ConnectOptions::new().event_callback(move |event| {
        let signal = signal.clone();
        async move {
            if matches!(event, async_nats::Event::Closed) {
                signal.notify_one();
            }
        }
    });
    let client = tokio::time::timeout(WAIT, options.connect(endpoint.as_str()))
        .await
        .unwrap()
        .unwrap();
    let server = client.server_info().server_id;
    assert!(!server.is_empty());
    let context = jetstream::new(client.clone());
    if let Some(saved) = &previous {
        assert_ne!(server, saved.server);
    } else {
        context
            .create_object_store(Config {
                bucket: bucket.clone(),
                storage: StorageType::File,
                max_age: AGE,
                ..Config::default()
            })
            .await
            .unwrap();
    }
    let store = Nats::open(&context, &bucket, authority, WAIT)
        .await
        .unwrap();
    let stream = context.get_stream(format!("OBJ_{bucket}")).await.unwrap();
    assert_eq!(stream.cached_info().config.storage, StorageType::File);
    assert_eq!(stream.cached_info().config.max_age, AGE);
    let saved = if let Some(saved) = previous {
        saved
    } else {
        let now = Utc::now();
        let live = Put {
            id: Uuid::new_v4(),
            bytes: BODY,
            content_type: MIME,
            retain_until: now + TimeDelta::minutes(5),
        };
        let expired = Put {
            id: Uuid::new_v4(),
            bytes: b"eligible for cleanup",
            content_type: "text/plain",
            retain_until: now - TimeDelta::seconds(1),
        };
        Handoff {
            server: server.clone(),
            scope,
            deadline_ms: live.retain_until.timestamp_millis(),
            live: store.put(&tenant, live).await.unwrap(),
            expired: store.put(&tenant, expired).await.unwrap(),
        }
    };
    check_live(&store, &tenant, &saved).await;
    // Retention is a minimum: even the eligible object must survive until swept.
    assert_eq!(
        store.load(&tenant, &saved.expired).await.unwrap().bytes,
        b"eligible for cleanup"
    );
    let native = context.get_object_store(&bucket).await.unwrap();
    let mut entries = native.list().await.unwrap();
    // The adapter uses the first component of each claim name as its sweep deadline.
    let mut deadlines = Vec::new();
    while let Some(entry) = entries.next().await {
        let entry = entry.unwrap();
        if entry.metadata["raddle-content-type"] == MIME {
            let (_, name) = entry.name.split_once('/').unwrap();
            deadlines.push(name.split_once('.').unwrap().0.parse::<i64>().unwrap());
        }
    }
    assert_eq!(deadlines, [saved.deadline_ms]);
    if !seed {
        let cutoff = Utc::now();
        let a = store.sweep(&tenant, cutoff).await.unwrap();
        let b = store.sweep(&tenant, cutoff).await.unwrap();
        // Both snapshots may count the same idempotent deletion.
        tokio::join!(finish(a), finish(b));
        assert!(matches!(
            store.load(&tenant, &saved.expired).await,
            Err(Error::Expired)
        ));
        check_live(&store, &tenant, &saved).await;
    }
    assert_eq!(client.server_info().server_id, server);
    client.drain().await.unwrap();
    tokio::time::timeout(WAIT, closed.notified()).await.unwrap();
    if seed {
        let file = File::create_new(path).unwrap();
        serde_json::to_writer(&file, &saved).unwrap();
        file.sync_all().unwrap();
    }
}

async fn check_live(store: &Nats, tenant: &Tenant, saved: &Handoff) {
    let payload = store.load(tenant, &saved.live).await.unwrap();
    assert_eq!(payload.bytes, BODY);
    assert_eq!(payload.content_type, MIME);
    assert!(Utc::now().timestamp_millis() < saved.deadline_ms);
}

async fn finish(mut cursor: NatsScan) {
    for _ in 0..4 {
        let step = cursor.step(1, 1).await.unwrap();
        assert!(step.scanned <= 1 && step.removed <= 1);
        if step.complete {
            return;
        }
    }
    panic!("bounded claim sweep did not finish");
}
