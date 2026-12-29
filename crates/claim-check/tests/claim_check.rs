//! Claim-check storage and the explicit native TCP routing boundary.
#![allow(clippy::unwrap_used)]

use chrono::{TimeDelta, Utc};
use raddle_claim_check::{Authority, Error, Filesystem, Put, Store, Tenant, Token};
use uuid::Uuid;

fn authority(id: Uuid) -> Authority {
    Authority::new(id, [91; 32], 1_048_576).unwrap()
}

#[tokio::test]
async fn filesystem_reopens_and_sweeps_bounded_tenant_scoped_objects() {
    let root = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let tenant = Tenant::new("production/a").unwrap();
    let other = Tenant::new("production/b").unwrap();
    let store = Filesystem::open(root.path(), authority(id)).unwrap();
    let now = Utc::now();
    let binary = [0, 255, 19, 0, 42, 213];
    let current = Put {
        id: Uuid::new_v4(),
        bytes: &binary,
        content_type: "application/pdf",
        retain_until: now + TimeDelta::days(2),
    };
    let (first, duplicate) = tokio::join!(store.put(&tenant, current), store.put(&tenant, current));
    let first = first.unwrap();
    assert_eq!(first, duplicate.unwrap());
    let old = Put {
        retain_until: now - TimeDelta::days(1),
        ..current
    };
    let old_a = store.put(&tenant, old).await.unwrap();
    let old_b = store.put(&other, old).await.unwrap();
    drop(store);

    let store = Filesystem::open(root.path(), authority(id)).unwrap();
    let stored = store.load(&tenant, &first).await.unwrap();
    assert_eq!(stored.bytes, binary);
    assert_eq!(stored.content_type, "application/pdf");
    assert!(matches!(
        store.load(&other, &first).await,
        Err(Error::Token)
    ));
    let wrong_store = Filesystem::open(root.path(), authority(Uuid::new_v4())).unwrap();
    assert!(matches!(
        wrong_store.load(&tenant, &first).await,
        Err(Error::Token)
    ));
    let forged: Token = serde_json::from_str("\"../../private-data\"").unwrap();
    assert_eq!(store.delete(&tenant, &forged).await, Err(Error::Token));
    assert!(matches!(
        store
            .put(
                &tenant,
                Put {
                    content_type: "application/pdf\r\nX-Inject: value",
                    ..current
                }
            )
            .await,
        Err(Error::Invalid)
    ));

    let mut scan = store.sweep(&tenant, now).unwrap();
    let mut deleted = 0;
    let mut complete = false;
    for _ in 0..5 {
        let step = scan.step(1).unwrap();
        assert!(step.scanned <= 1);
        deleted += step.removed;
        if step.complete {
            complete = true;
            break;
        }
    }
    assert!(complete);
    assert_eq!(deleted, 1);
    assert!(matches!(
        store.load(&tenant, &old_a).await,
        Err(Error::Expired)
    ));
    assert_eq!(store.load(&other, &old_b).await.unwrap().bytes, binary);
    assert_eq!(store.load(&tenant, &first).await.unwrap().bytes, binary);
    store.delete(&tenant, &first).await.unwrap();
    store.delete(&tenant, &first).await.unwrap();
    assert!(matches!(
        store.load(&tenant, &first).await,
        Err(Error::Missing)
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn concurrent_filesystem_sweeps_count_each_expired_claim_once() {
    use std::{sync::Barrier, thread};

    let root = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let tenant = Tenant::new("production/a").unwrap();
    let other = Tenant::new("production/b").unwrap();
    let cutoff = Utc::now();
    let mut expired = Vec::new();
    let mut retained = Vec::new();
    for (store, bytes, content_type) in [
        (
            Filesystem::open(root.path(), authority(id)).unwrap(),
            b"frame",
            "application/octet-stream",
        ),
        (
            Filesystem::open_with_mime_sidecar(root.path(), authority(id)).unwrap(),
            b"image",
            "image/png",
        ),
    ] {
        let old = Put {
            id: Uuid::new_v4(),
            bytes,
            content_type,
            retain_until: cutoff - TimeDelta::days(1),
        };
        let live = Put {
            id: Uuid::new_v4(),
            retain_until: cutoff + TimeDelta::days(1),
            ..old
        };
        expired.push(store.put(&tenant, old).await.unwrap());
        retained.push((&tenant, store.put(&tenant, live).await.unwrap(), live));
        retained.push((&other, store.put(&other, old).await.unwrap(), old));
    }

    let reader = Filesystem::open(root.path(), authority(id)).unwrap();
    let peer = Filesystem::open_with_mime_sidecar(root.path(), authority(id)).unwrap();
    let mut left = reader.sweep(&tenant, cutoff).unwrap();
    let mut right = peer.sweep(&tenant, cutoff).unwrap();
    let start = Barrier::new(2);
    let mut visits = [0, 0];
    let mut removed = 0;
    for _ in 0..16 {
        let steps = thread::scope(|scope| {
            let worker = scope.spawn(|| {
                start.wait();
                left.step(1).unwrap()
            });
            start.wait();
            let step = right.step(1).unwrap();
            [worker.join().unwrap(), step]
        });
        for (visited, step) in visits.iter_mut().zip(steps) {
            assert!(step.removed <= step.scanned && step.scanned <= 1);
            assert!(step.complete || step.scanned == 1);
            *visited += step.scanned;
            removed += step.removed;
        }
        // A sidecar directory counts once, regardless of cursor order or winner.
        let mut missing = 0;
        for token in &expired {
            match reader.load(&tenant, token).await {
                Ok(_) => {}
                Err(Error::Expired) => missing += 1,
                Err(error) => panic!("unexpected claim read: {error}"),
            }
        }
        assert_eq!(removed, missing);
        if steps.iter().all(|step| step.complete) {
            break;
        }
    }
    // Both cursors must at least visit the two live claims.
    assert!(visits.into_iter().all(|count| count >= 2));
    assert_eq!(removed, expired.len());
    for scan in [&mut left, &mut right] {
        let end = scan.step(1).unwrap();
        assert!(end.complete && end.scanned == 0 && end.removed == 0);
    }
    for (owner, token, original) in retained {
        let payload = reader.load(owner, &token).await.unwrap();
        assert_eq!(payload.bytes, original.bytes);
        assert_eq!(payload.content_type, original.content_type);
    }
    for namespace in std::fs::read_dir(root.path()).unwrap() {
        for entry in std::fs::read_dir(namespace.unwrap().path()).unwrap() {
            assert!(
                !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".part-")
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn filesystem_mime_sidecar_survives_reopen_and_preserves_legacy_claims() {
    let root = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let tenant = Tenant::new("production/a").unwrap();
    let other = Tenant::new("production/b").unwrap();
    let legacy = Filesystem::open(root.path(), authority(id)).unwrap();
    let sidecar = Filesystem::open_with_mime_sidecar(root.path(), authority(id)).unwrap();
    let now = Utc::now();
    let current = Put {
        id: Uuid::new_v4(),
        bytes: &[0, 255, 19, 0, 42, 213],
        content_type: "application/pdf",
        retain_until: now + TimeDelta::days(2),
    };
    let old = Put {
        id: Uuid::new_v4(),
        retain_until: now - TimeDelta::days(1),
        ..current
    };
    let legacy_claim = Put {
        id: Uuid::new_v4(),
        ..current
    };
    let legacy_token = legacy.put(&tenant, legacy_claim).await.unwrap();
    assert_eq!(
        sidecar.put(&tenant, legacy_claim).await.unwrap(),
        legacy_token
    );
    let (first, retry) = tokio::join!(sidecar.put(&tenant, current), sidecar.put(&tenant, current));
    let first = first.unwrap();
    assert_eq!(retry.unwrap(), first);
    assert_eq!(legacy.put(&tenant, current).await.unwrap(), first);

    let namespace = std::fs::read_dir(root.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let object = std::fs::read_dir(&namespace)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir() && path.extension().is_some_and(|ext| ext == "claim"))
        .unwrap();
    assert_eq!(
        std::fs::read(object.join("payload")).unwrap(),
        current.bytes
    );
    assert_eq!(
        std::fs::read(object.join("content-type")).unwrap(),
        current.content_type.as_bytes()
    );

    let expired = sidecar.put(&tenant, old).await.unwrap();
    let neighboring = sidecar.put(&other, old).await.unwrap();
    drop((legacy, sidecar));
    let reader = Filesystem::open(root.path(), authority(id)).unwrap();
    let reopened = Filesystem::open_with_mime_sidecar(root.path(), authority(id)).unwrap();
    let stored = reader.load(&tenant, &first).await.unwrap();
    assert_eq!(stored.bytes, current.bytes);
    assert_eq!(stored.content_type, current.content_type);
    assert_eq!(
        reopened.load(&tenant, &legacy_token).await.unwrap().bytes,
        current.bytes
    );
    assert!(matches!(
        reopened.load(&other, &first).await,
        Err(Error::Token)
    ));

    let new = Put {
        id: Uuid::new_v4(),
        ..current
    };
    let mut scan = reader.sweep(&tenant, now).unwrap();
    let (complete, removed) = tokio::join!(reopened.put(&tenant, new), async {
        let mut removed = 0;
        for _ in 0..16 {
            let step = scan.step(1).unwrap();
            assert!(step.scanned <= 1);
            removed += step.removed;
            if step.complete {
                return removed;
            }
            tokio::task::yield_now().await;
        }
        panic!("bounded directory scan did not finish");
    });
    assert_eq!(removed, 1);
    assert_eq!(
        reader
            .load(&tenant, &complete.unwrap())
            .await
            .unwrap()
            .bytes,
        current.bytes
    );
    assert!(matches!(
        reader.load(&tenant, &expired).await,
        Err(Error::Expired)
    ));
    assert_eq!(
        reader.load(&other, &neighboring).await.unwrap().bytes,
        current.bytes
    );

    let outside = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(outside.path(), current.content_type).unwrap();
    let mime = object.join("content-type");
    std::fs::remove_file(&mime).unwrap();
    std::os::unix::fs::symlink(outside.path(), &mime).unwrap();
    assert!(reader.load(&tenant, &first).await.is_err());
    reader.delete(&tenant, &first).await.unwrap();
    reader.delete(&tenant, &first).await.unwrap();
    assert!(!object.exists());
    assert_eq!(
        std::fs::read(outside.path()).unwrap(),
        current.content_type.as_bytes()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn filesystem_refuses_symlink_redirect_on_reopen() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let tenant = Tenant::new("local").unwrap();
    let store = Filesystem::open(root.path(), authority(id)).unwrap();
    let write = Put {
        id: Uuid::new_v4(),
        bytes: b"valid",
        content_type: "application/octet-stream",
        retain_until: Utc::now() + TimeDelta::days(1),
    };
    let token = store.put(&tenant, write).await.unwrap();
    let namespace = std::fs::read_dir(root.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let payload = std::fs::read_dir(&namespace)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "claim"))
        .unwrap();
    let original = std::fs::read(&payload).unwrap();
    let outside_file = outside.path().join(payload.file_name().unwrap());
    std::fs::rename(&payload, &outside_file).unwrap();
    std::os::unix::fs::symlink(&outside_file, &payload).unwrap();
    assert!(store.load(&tenant, &token).await.is_err());
    assert!(store.put(&tenant, write).await.is_err());
    assert!(!std::fs::read_dir(&namespace).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".part-")
    }));
    store.delete(&tenant, &token).await.unwrap();
    assert_eq!(std::fs::read(outside_file).unwrap(), original);
}

#[tokio::test]
async fn staging_cleanup_refuses_to_unlink_a_live_writer() {
    let root = tempfile::tempdir().unwrap();
    let authority = authority(Uuid::new_v4());
    let tenant = Tenant::new("local").unwrap();
    let writer = Filesystem::open(root.path(), authority.clone()).unwrap();
    writer
        .put(
            &tenant,
            Put {
                id: Uuid::new_v4(),
                bytes: b"live",
                content_type: "application/octet-stream",
                retain_until: Utc::now() + TimeDelta::days(1),
            },
        )
        .await
        .unwrap();
    let namespace = std::fs::read_dir(root.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let gate = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(namespace.join(".staging-lock"))
        .unwrap();
    gate.lock_shared().unwrap();
    let part = namespace.join(format!(".part-{}", Uuid::new_v4().simple()));
    std::fs::write(&part, "interrupted upload").unwrap();
    let reopened = Filesystem::open(root.path(), authority).unwrap();
    let cutoff = Utc::now();
    let mut sweep = reopened.sweep(&tenant, cutoff).unwrap();
    assert_eq!(sweep.step(8).unwrap().removed, 0);
    assert!(part.exists());
    drop(gate);
    let mut sweep = reopened.sweep(&tenant, cutoff).unwrap();
    assert_eq!(sweep.step(8).unwrap().removed, 1);
    assert!(!part.exists());
}

#[cfg(feature = "tcp")]
mod native {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use chrono::{DateTime, TimeDelta, Utc};
    use raddle::transport::{Transport, TransportError};
    use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
    use raddle_claim_check::tcp::{Field, FieldFormat, Properties, Publisher, Rehydrate, Settings};
    use raddle_claim_check::{Error, Filesystem, Payload, Put, Store, Tenant, Token};
    use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Receiver};
    use serde::{Deserialize, Serialize};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    #[derive(Serialize, Deserialize)]
    struct Document(String);

    impl WireMessage for Document {
        const NAME: &'static str = "test.claim-document";
        const VERSION: u32 = 1;
    }

    #[derive(Deserialize, Serialize)]
    struct Pointer {
        token: Token,
    }

    impl WireMessage for Pointer {
        const NAME: &'static str = "raddle.claim-check.tcp";
        const VERSION: u32 = 1;
    }

    fn route(address: std::net::SocketAddr, limits: Limits) -> raddle_tcp::Publisher {
        raddle_tcp::Publisher::try_new(
            BTreeMap::from([(
                "docs".into(),
                Endpoint::try_new("127.0.0.1", address.port()).unwrap(),
            )]),
            limits,
        )
        .unwrap()
    }

    struct Custody(mpsc::Sender<Envelope>);

    impl Consumer for Custody {
        async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
            if self.0.send(envelope).await.is_err() {
                return Delivery::Retry;
            }
            Delivery::Accepted
        }
    }

    struct TemporarilyUnavailable<S> {
        underlying: Arc<S>,
        fail_first_load: AtomicBool,
    }

    struct Capture<C> {
        received: mpsc::UnboundedSender<Envelope>,
        consumer: C,
    }

    impl<C: Consumer> Consumer for Capture<C> {
        async fn accept(&self, peer: Peer, envelope: Envelope) -> Delivery {
            self.received.send(envelope.clone()).unwrap();
            self.consumer.accept(peer, envelope).await
        }
    }

    impl<S: Store> Store for TemporarilyUnavailable<S> {
        async fn put(&self, tenant: &Tenant, put: Put<'_>) -> Result<Token, Error> {
            self.underlying.put(tenant, put).await
        }
        async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
            if self.fail_first_load.swap(false, Ordering::AcqRel) {
                return Err(Error::Uncertain);
            }
            self.underlying.load(tenant, token).await
        }
        async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
            self.underlying.delete(tenant, token).await
        }
    }

    pub(super) async fn tcp_roundtrip<S: Store + 'static>(
        store: Arc<S>,
        receiving_store: Arc<S>,
        count_objects: impl AsyncFn() -> Option<usize>,
    ) {
        let settings = Settings {
            threshold: 2048,
            retention: Duration::from_secs(86_400),
            original_limits: EnvelopeLimits::default(),
        };
        let tenant = Tenant::new("selected-tenant").unwrap();
        let other = Tenant::new("another-tenant").unwrap();
        let limits = Limits {
            deadline: Duration::from_secs(10),
            envelope: EnvelopeLimits {
                max_bytes: 4096,
                max_headers: 8,
            },
            ..Default::default()
        };
        let receiver = Receiver::bind("127.0.0.1:0".parse().unwrap(), limits)
            .await
            .unwrap();
        let address = receiver.local_addr().unwrap();
        let cancellation = CancellationToken::new();
        let (sender, mut inbox) = mpsc::channel(4);
        let receiver_store = Arc::new(TemporarilyUnavailable {
            underlying: receiving_store,
            fail_first_load: AtomicBool::new(true),
        });
        let consumer = Rehydrate::new(
            receiver_store,
            tenant.clone(),
            settings.original_limits,
            Custody(sender),
        );
        let (received, mut wire) = mpsc::unbounded_channel();
        let task = tokio::spawn(receiver.run(
            Arc::new(Capture { received, consumer }),
            cancellation.clone(),
        ));
        let route = || route(address, limits);
        let document = Envelope::encode(&Document("example 🧾\0".repeat(8192)))
            .unwrap()
            .with_header("workflow".into(), "invoice".into())
            .unwrap()
            .with_header("tenant".into(), "selected-tenant".into())
            .unwrap()
            .correlated(Uuid::new_v4(), Uuid::new_v4())
            .unwrap();
        let original = document.to_vec().unwrap();
        assert!(original.len() > limits.envelope.max_bytes);
        let inline = Envelope::encode(&Document("small inline".into())).unwrap();
        assert_eq!(
            route().publish("docs", &document).await,
            Err(TransportError::Rejected)
        );

        let publisher =
            Publisher::new(route(), "docs", store.clone(), tenant.clone(), settings).unwrap();
        let initial_count = count_objects().await;
        assert_eq!(
            publisher.publish("docs", &document).await,
            Err(TransportError::Rejected)
        );
        assert_eq!(
            publisher.publish_scoped(&other, "docs", &document).await,
            Err(TransportError::Rejected)
        );
        assert_eq!(
            publisher.publish_scoped(&other, "docs", &inline).await,
            Err(TransportError::Rejected)
        );
        assert!(wire.try_recv().is_err());
        assert_eq!(count_objects().await, initial_count);
        publisher
            .publish_scoped(&tenant, "docs", &inline)
            .await
            .unwrap();
        assert_eq!(wire.try_recv().unwrap().id(), inline.id());
        assert_eq!(inbox.recv().await.unwrap().id(), inline.id());
        assert_eq!(count_objects().await, initial_count);
        assert_eq!(
            publisher.publish_scoped(&tenant, "docs", &document).await,
            Err(TransportError::Transient)
        );
        let first_carrier = wire.try_recv().unwrap().to_vec().unwrap();
        assert!(inbox.try_recv().is_err());
        assert_eq!(document.to_vec().unwrap(), original);
        assert_eq!(count_objects().await, initial_count.map(|count| count + 1));

        let carrier = Envelope::from_slice(&first_carrier, limits.envelope).unwrap();
        let token = carrier.decode::<Pointer>().unwrap().token;
        assert_eq!(store.load(&tenant, &token).await.unwrap().bytes, original);
        publisher
            .publish_scoped(&tenant, "docs", &document)
            .await
            .unwrap();
        assert_eq!(wire.try_recv().unwrap().to_vec().unwrap(), first_carrier);
        assert_eq!(count_objects().await, initial_count.map(|count| count + 1));
        assert_eq!(inbox.recv().await.unwrap().to_vec().unwrap(), original);
        assert_eq!(store.load(&tenant, &token).await.unwrap().bytes, original);

        // The raw carrier preserved by a dead-letter queue can be resent via TCP.
        route().publish("docs", &carrier).await.unwrap();
        wire.try_recv().unwrap();
        assert_eq!(inbox.recv().await.unwrap().to_vec().unwrap(), original);
        store.delete(&tenant, &token).await.unwrap();
        assert!(matches!(
            store.load(&tenant, &token).await,
            Err(Error::Missing)
        ));
        assert_eq!(
            route().publish("docs", &carrier).await,
            Err(TransportError::Transient)
        );
        wire.try_recv().unwrap();
        assert!(inbox.try_recv().is_err());
        cancellation.cancel();
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn filesystem_offload_rehydrates_over_normal_tcp_publication() {
        let root = tempfile::tempdir().unwrap();
        let store =
            Arc::new(Filesystem::open(root.path(), super::authority(Uuid::new_v4())).unwrap());
        tcp_roundtrip(store.clone(), store, async || {
            Some(
                std::fs::read_dir(root.path())
                    .unwrap()
                    .map(|entry| {
                        std::fs::read_dir(entry.unwrap().path())
                            .unwrap()
                            .filter(|entry| {
                                entry
                                    .as_ref()
                                    .unwrap()
                                    .path()
                                    .extension()
                                    .is_some_and(|ext| ext == "claim")
                            })
                            .count()
                    })
                    .sum(),
            )
        })
        .await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires an isolated PostgreSQL Unix-socket fixture"]
    async fn postgres_bytea_offload_rehydrates_over_normal_tcp_publication() {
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
        let schema = format!("claims_tcp_{}", Uuid::new_v4().simple());
        let store = Postgres::new(
            pool.clone(),
            super::authority(Uuid::new_v4()),
            &schema,
            "payloads",
            Duration::from_secs(5),
        )
        .unwrap();
        store.provision().await.unwrap();
        let count_sql = format!("SELECT count(*) FROM \"{schema}\".payloads");
        let store = Arc::new(store);
        tcp_roundtrip(store.clone(), store, async || {
            let count: i64 = sqlx::query_scalar(&count_sql)
                .fetch_one(&pool)
                .await
                .unwrap();
            Some(usize::try_from(count).unwrap())
        })
        .await;
        sqlx::query(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
    }

    #[cfg(feature = "azure-blob")]
    #[tokio::test]
    #[ignore = "requires task-owned loopback Azurite"]
    async fn azurite_independent_hosts_share_tcp_claim_custody() {
        use raddle_azure_blob::{Container, Credentials};
        use raddle_claim_check::AzureBlob;
        use std::net::SocketAddr;

        let address: SocketAddr = std::env::var("RADDLE_AZURITE_ADDR")
            .unwrap()
            .parse()
            .unwrap();
        assert!(address.ip().is_loopback());
        let key = std::env::var("RADDLE_AZURITE_TEST_KEY").unwrap();
        let scope = Uuid::new_v4();
        let container = format!("claim-{}", scope.simple());
        let client = || {
            Container::new(
                &format!("http://{address}/raddleblob"),
                &container,
                Credentials::shared_key("raddleblob", &key).unwrap(),
                Duration::from_secs(5),
                1_048_576,
            )
            .unwrap()
        };
        let first = Arc::new(AzureBlob::new(client(), super::authority(scope)));
        let second = Arc::new(AzureBlob::new(client(), super::authority(scope)));
        let tenant = Tenant::new("selected-tenant").unwrap();
        let upload = Put {
            id: Uuid::new_v4(),
            bytes: &[0, 255, 17, 0, 98],
            content_type: "application/pdf",
            retain_until: Utc::now() + TimeDelta::days(1),
        };
        assert_eq!(first.put(&tenant, upload).await, Err(Error::Rejected));
        client().create_container().await.unwrap();
        let token = first.put(&tenant, upload).await.unwrap();
        assert_eq!(second.put(&tenant, upload).await.unwrap(), token);
        let payload = second.load(&tenant, &token).await.unwrap();
        assert_eq!(payload.bytes, upload.bytes);
        assert_eq!(payload.content_type, upload.content_type);
        let other = Tenant::new("other-tenant").unwrap();
        assert!(matches!(
            second.load(&other, &token).await,
            Err(Error::Token)
        ));
        second.delete(&tenant, &token).await.unwrap();
        second.delete(&tenant, &token).await.unwrap();
        assert!(matches!(
            first.load(&tenant, &token).await,
            Err(Error::Missing)
        ));
        tcp_roundtrip(first, second, async || None).await;
    }

    #[cfg(feature = "gcs")]
    fn fake_gcs_endpoint() -> String {
        let address: std::net::SocketAddr = std::env::var("RADDLE_FAKE_GCS_ADDR")
            .unwrap()
            .parse()
            .unwrap();
        assert!(address.ip().is_loopback());
        format!("http://{address}")
    }

    #[cfg(feature = "gcs")]
    #[tokio::test]
    #[ignore = "requires task-owned loopback fake-gcs-server"]
    async fn fake_gcs_independent_hosts_share_tcp_claim_custody() {
        use raddle_claim_check::Gcs;
        let endpoint = fake_gcs_endpoint();
        let scope = Uuid::new_v4();
        let bucket = "raddle-claims";
        let new_store = || {
            Arc::new(
                Gcs::new(
                    &endpoint,
                    bucket,
                    None,
                    super::authority(scope),
                    Duration::from_secs(5),
                )
                .unwrap(),
            )
        };
        let first = new_store();
        let second = new_store();
        let tenant = Tenant::new("selected-tenant").unwrap();
        let upload = Put {
            id: Uuid::new_v4(),
            bytes: &[0, 255, 17, 0, 98],
            content_type: "application/pdf",
            retain_until: Utc::now() + TimeDelta::days(1),
        };
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let objects = async || {
            let response = client
                .get(format!("{endpoint}/storage/v1/b/{bucket}/o"))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let json: serde_json::Value =
                serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
            json["items"].as_array().cloned().unwrap_or_default()
        };
        let token = first.put(&tenant, upload).await.unwrap();
        let before = objects().await;
        assert_eq!(before.len(), 1);
        assert!(before[0]["generation"].as_str().is_some());
        assert_eq!(before[0]["contentType"], upload.content_type);
        assert_eq!(second.put(&tenant, upload).await.unwrap(), token);
        let after = objects().await;
        assert_eq!(after.len(), 1);
        assert_eq!(after[0]["generation"], before[0]["generation"]);
        let payload = second.load(&tenant, &token).await.unwrap();
        assert_eq!(payload.bytes, upload.bytes);
        assert_eq!(payload.content_type, upload.content_type);
        let other = Tenant::new("other-tenant").unwrap();
        assert!(matches!(
            second.load(&other, &token).await,
            Err(Error::Token)
        ));
        second.delete(&tenant, &token).await.unwrap();
        second.delete(&tenant, &token).await.unwrap();
        assert!(matches!(
            first.load(&tenant, &token).await,
            Err(Error::Missing)
        ));
        tcp_roundtrip(first, second, async || Some(objects().await.len())).await;
        assert!(objects().await.is_empty());
    }

    #[cfg(feature = "gcs")]
    #[tokio::test]
    #[ignore = "run after the task-owned fake-gcs-server has stopped"]
    async fn stopped_fake_gcs_does_not_claim_custody() {
        use raddle_claim_check::Gcs;
        let store = Gcs::new(
            &fake_gcs_endpoint(),
            "raddle-claims",
            None,
            super::authority(Uuid::new_v4()),
            Duration::from_secs(2),
        )
        .unwrap();
        let tenant = Tenant::new("selected-tenant").unwrap();
        assert_eq!(
            store
                .put(
                    &tenant,
                    Put {
                        id: Uuid::new_v4(),
                        bytes: b"still held by the publisher",
                        content_type: "application/octet-stream",
                        retain_until: Utc::now() + TimeDelta::hours(1),
                    }
                )
                .await,
            Err(Error::Uncertain)
        );
    }

    struct ReturnAfterExpiry(Arc<Filesystem>);

    impl Store for ReturnAfterExpiry {
        async fn put(&self, tenant: &Tenant, put: Put<'_>) -> Result<Token, Error> {
            let token = self.0.put(tenant, put).await?;
            let expiry =
                DateTime::from_timestamp_millis(put.retain_until.timestamp_millis()).unwrap();
            let past_expiry = expiry + TimeDelta::milliseconds(1);
            tokio::time::sleep((past_expiry - Utc::now()).to_std().unwrap_or_default()).await;
            assert!(Utc::now().timestamp_millis() > expiry.timestamp_millis());
            Ok(token)
        }

        async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
            self.0.load(tenant, token).await
        }

        async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
            self.0.delete(tenant, token).await
        }
    }

    #[tokio::test]
    async fn expired_upload_is_not_published_and_expired_pointer_cannot_replay() {
        let root = tempfile::tempdir().unwrap();
        let store =
            Arc::new(Filesystem::open(root.path(), super::authority(Uuid::new_v4())).unwrap());
        let tenant = Tenant::new("selected-tenant").unwrap();
        let settings = Settings {
            threshold: 512,
            retention: Duration::from_secs(20),
            original_limits: EnvelopeLimits::default(),
        };
        let limits = Limits::default();
        let receiver = Receiver::bind("127.0.0.1:0".parse().unwrap(), limits)
            .await
            .unwrap();
        let address = receiver.local_addr().unwrap();
        let raw = route(address, limits);
        let publisher = Publisher::new(
            route(address, limits),
            "docs",
            store.clone(),
            tenant.clone(),
            settings,
        )
        .unwrap();
        let delayed = Publisher::new(
            route(address, limits),
            "docs",
            Arc::new(ReturnAfterExpiry(store.clone())),
            tenant.clone(),
            settings,
        )
        .unwrap();
        let (received, mut wire) = mpsc::unbounded_channel();
        let (sender, mut inbox) = mpsc::channel(4);
        let consumer = Rehydrate::new(
            store.clone(),
            tenant.clone(),
            settings.original_limits,
            Custody(sender),
        );
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(receiver.run(
            Arc::new(Capture { received, consumer }),
            cancellation.clone(),
        ));

        let document = Document("kept by the application".repeat(500));
        let original = Envelope::encode(&document).unwrap();
        let original_bytes = original.to_vec().unwrap();
        let delayed_original =
            Envelope::with_identity(Uuid::new_v4(), original.created_at(), &document).unwrap();
        let delayed_bytes = delayed_original.to_vec().unwrap();
        publisher
            .publish_scoped(&tenant, "docs", &original)
            .await
            .unwrap();
        let carrier_bytes = wire.try_recv().unwrap().to_vec().unwrap();
        let replay = Envelope::from_slice(&carrier_bytes, limits.envelope).unwrap();
        assert_eq!(inbox.try_recv().unwrap().to_vec().unwrap(), original_bytes);
        raw.publish("docs", &replay).await.unwrap();
        wire.try_recv().unwrap();
        assert_eq!(inbox.try_recv().unwrap().to_vec().unwrap(), original_bytes);

        assert_eq!(
            delayed
                .publish_scoped(&tenant, "docs", &delayed_original)
                .await,
            Err(TransportError::Rejected)
        );
        assert!(wire.try_recv().is_err());
        assert_eq!(delayed_original.to_vec().unwrap(), delayed_bytes);
        let cutoff = Utc::now();
        let mut scan = store.sweep(&tenant, cutoff).unwrap();
        assert_eq!(scan.step(8).unwrap().removed, 2);
        assert_eq!(
            raw.publish("docs", &replay).await,
            Err(TransportError::Rejected)
        );
        wire.try_recv().unwrap();
        assert!(inbox.try_recv().is_err());
        assert_eq!(
            publisher.publish_scoped(&tenant, "docs", &original).await,
            Err(TransportError::Rejected)
        );
        assert!(wire.try_recv().is_err());
        assert_eq!(original.to_vec().unwrap(), original_bytes);

        // A deliberate new submission uses original bytes, a new identity and a new deadline.
        let resubmitted = Envelope::encode(&original.decode::<Document>().unwrap()).unwrap();
        publisher
            .publish_scoped(&tenant, "docs", &resubmitted)
            .await
            .unwrap();
        assert_ne!(
            wire.try_recv().unwrap().decode::<Pointer>().unwrap().token,
            replay.decode::<Pointer>().unwrap().token
        );
        assert_eq!(
            inbox.try_recv().unwrap().to_vec().unwrap(),
            resubmitted.to_vec().unwrap()
        );
        cancellation.cancel();
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[derive(Serialize, Deserialize)]
    struct Attachment {
        note: String,
        #[serde(rename = "fileBytes")]
        file: Vec<u8>,
        nullable: Option<String>,
        unchanged: String,
    }

    impl WireMessage for Attachment {
        const NAME: &'static str = "test.claim-attachment";
        const VERSION: u32 = 1;
    }

    #[derive(Deserialize, Serialize)]
    struct PropertyPointer {
        metadata: raddle::wire::EnvelopeMetadata,
        projected: serde_json::Value,
        claims: BTreeMap<String, Token>,
    }

    impl WireMessage for PropertyPointer {
        const NAME: &'static str = "raddle.claim-check.properties";
        const VERSION: u32 = 1;
    }

    #[tokio::test]
    async fn properties_project_only_selected_fields_and_replay_via_normal_tcp() {
        use raddle_crypto::{
            EncryptionCodec, EncryptionPolicy, KeyId, RotatingKeys, SecretKey, Selection,
        };

        let root = tempfile::tempdir().unwrap();
        let store =
            Arc::new(Filesystem::open(root.path(), super::authority(Uuid::new_v4())).unwrap());
        let tenant = Tenant::new("selected-tenant").unwrap();
        let other = Tenant::new("other-tenant").unwrap();
        let settings = Settings {
            threshold: 2048,
            retention: Duration::from_secs(86_400),
            original_limits: EnvelopeLimits::default(),
        };
        let mut properties = Properties::default();
        properties
            .register::<Attachment>(vec![
                Field::new("note", "text/plain; charset=utf-8", FieldFormat::Text).unwrap(),
                Field::new("fileBytes", "application/pdf", FieldFormat::Bytes).unwrap(),
                Field::new("nullable", "text/plain", FieldFormat::Text).unwrap(),
            ])
            .unwrap();
        let limits = Limits {
            envelope: EnvelopeLimits {
                max_bytes: 4096,
                max_headers: 8,
            },
            ..Default::default()
        };
        let receiver = Receiver::bind("127.0.0.1:0".parse().unwrap(), limits)
            .await
            .unwrap();
        let address = receiver.local_addr().unwrap();
        let configured_route = |settings| {
            Publisher::new(
                route(address, limits),
                "docs",
                store.clone(),
                tenant.clone(),
                settings,
            )
            .unwrap()
            .with_properties(properties.clone())
        };
        let publisher = configured_route(settings);
        let raw = route(address, limits);
        let (received, mut wire) = mpsc::unbounded_channel();
        let (sender, mut inbox) = mpsc::channel(4);
        let consumer = Rehydrate::new(
            store.clone(),
            tenant.clone(),
            settings.original_limits,
            Custody(sender),
        )
        .with_properties(properties.clone());
        let cancel = CancellationToken::new();
        let task =
            tokio::spawn(receiver.run(Arc::new(Capture { received, consumer }), cancel.clone()));

        let note = "multilingual \0 ñ 🧾".repeat(250);
        let file = [0, 13, 255, 10].repeat(1500);
        let attachment = Attachment {
            note: note.clone(),
            file: file.clone(),
            nullable: None,
            unchanged: "kept inline".into(),
        };
        let message = Envelope::encode(&attachment)
            .unwrap()
            .with_header("tenant".into(), "selected-tenant".into())
            .unwrap()
            .correlated(Uuid::new_v4(), Uuid::new_v4())
            .unwrap();
        let original = message.to_vec().unwrap();
        assert_eq!(
            publisher.publish_scoped(&other, "docs", &message).await,
            Err(TransportError::Rejected)
        );
        assert_eq!(
            publisher.publish("docs", &message).await,
            Err(TransportError::Rejected)
        );
        assert!(wire.try_recv().is_err());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        publisher
            .publish_scoped(&tenant, "docs", &message)
            .await
            .unwrap();
        let carrier = wire.try_recv().unwrap();
        let projected = carrier.decode::<PropertyPointer>().unwrap();
        assert_eq!(
            projected.projected,
            serde_json::json!({
                "note": null, "fileBytes": null, "nullable": null, "unchanged": "kept inline",
            })
        );
        assert_eq!(
            projected
                .claims
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["fileBytes", "note"]
        );
        let text = store
            .load(&tenant, &projected.claims["note"])
            .await
            .unwrap();
        assert_eq!(text.bytes, note.as_bytes());
        assert_eq!(text.content_type, "text/plain; charset=utf-8");
        let binary = store
            .load(&tenant, &projected.claims["fileBytes"])
            .await
            .unwrap();
        assert_eq!(binary.bytes, file);
        assert_eq!(binary.content_type, "application/pdf");
        assert!(matches!(
            store.load(&other, &projected.claims["note"]).await,
            Err(Error::Token)
        ));
        assert_eq!(inbox.try_recv().unwrap().to_vec().unwrap(), original);
        publisher
            .publish_scoped(&tenant, "docs", &message)
            .await
            .unwrap();
        assert_eq!(
            wire.try_recv().unwrap().to_vec().unwrap(),
            carrier.to_vec().unwrap()
        );
        assert_eq!(inbox.try_recv().unwrap().to_vec().unwrap(), original);

        let nested = configured_route(Settings {
            threshold: 512,
            ..settings
        });
        nested
            .publish_scoped(&tenant, "docs", &message)
            .await
            .unwrap();
        let outer = wire.try_recv().unwrap();
        let inner = store
            .load(&tenant, &outer.decode::<Pointer>().unwrap().token)
            .await
            .unwrap();
        assert_eq!(inner.bytes, carrier.to_vec().unwrap());
        assert_eq!(inbox.try_recv().unwrap().to_vec().unwrap(), original);
        raw.publish("docs", &outer).await.unwrap();
        wire.try_recv().unwrap();
        assert_eq!(inbox.try_recv().unwrap().to_vec().unwrap(), original);
        store
            .delete(&tenant, &projected.claims["fileBytes"])
            .await
            .unwrap();
        assert_eq!(
            raw.publish("docs", &outer).await,
            Err(TransportError::Transient)
        );
        wire.try_recv().unwrap();
        assert!(inbox.try_recv().is_err());
        assert_eq!(message.to_vec().unwrap(), original);

        let keys = RotatingKeys::new(2).unwrap();
        keys.insert(
            KeyId::new("fixture-key").unwrap(),
            SecretKey::new([31; 32]),
            true,
        )
        .unwrap();
        let crypto = EncryptionCodec::new(
            keys,
            EncryptionPolicy {
                send: Selection::All,
                receive_required: Selection::All,
            },
            settings.original_limits,
        );
        let encrypted = crypto.encode(&message).await.unwrap();
        assert_eq!(
            publisher.publish_scoped(&tenant, "docs", &encrypted).await,
            Err(TransportError::Rejected)
        );
        assert!(wire.try_recv().is_err());
        let opaque = Publisher::new(
            route(address, limits),
            "docs",
            store.clone(),
            tenant.clone(),
            settings,
        )
        .unwrap();
        opaque
            .publish_scoped(&tenant, "docs", &encrypted)
            .await
            .unwrap();
        let ciphertext = store
            .load(
                &tenant,
                &wire.try_recv().unwrap().decode::<Pointer>().unwrap().token,
            )
            .await
            .unwrap();
        assert_eq!(ciphertext.bytes, encrypted.to_vec().unwrap());
        let restored = inbox.try_recv().unwrap();
        assert_eq!(
            crypto.decode(&restored).await.unwrap().to_vec().unwrap(),
            original
        );

        // Reconstruct a retained DLQ carrier whose immutable field deadline
        // is already past. There is no need to wait out the retention window.
        let stale_message =
            Envelope::with_identity(Uuid::new_v4(), Utc::now() - TimeDelta::days(2), &attachment)
                .unwrap();
        let retain_until = stale_message.created_at() + TimeDelta::days(1);
        let mut stale = PropertyPointer {
            metadata: stale_message.metadata(),
            projected: projected.projected,
            claims: BTreeMap::new(),
        };
        for (name, body, content_type) in [
            ("fileBytes", file.as_slice(), "application/pdf"),
            ("note", note.as_bytes(), "text/plain; charset=utf-8"),
        ] {
            let token = store
                .put(
                    &tenant,
                    Put {
                        id: Uuid::new_v5(&stale_message.id(), name.as_bytes()),
                        bytes: body,
                        content_type,
                        retain_until,
                    },
                )
                .await
                .unwrap();
            stale.claims.insert(name.into(), token);
        }
        let replay =
            Envelope::with_identity(stale_message.id(), stale_message.created_at(), &stale)
                .unwrap();
        raw.publish("docs", &replay).await.unwrap();
        wire.try_recv().unwrap();
        assert_eq!(
            inbox.try_recv().unwrap().to_vec().unwrap(),
            stale_message.to_vec().unwrap()
        );
        let mut scan = store.sweep(&tenant, Utc::now()).unwrap();
        assert_eq!(scan.step(16).unwrap().removed, 2);
        assert_eq!(
            raw.publish("docs", &replay).await,
            Err(TransportError::Rejected)
        );
        wire.try_recv().unwrap();
        assert!(inbox.try_recv().is_err());
        assert_eq!(
            publisher
                .publish_scoped(&tenant, "docs", &stale_message)
                .await,
            Err(TransportError::Rejected)
        );
        assert!(wire.try_recv().is_err());

        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[cfg(all(feature = "s3", feature = "tcp"))]
#[tokio::test]
#[ignore = "requires isolated Floci fixture; see docs/claim-check.md"]
async fn s3_claim_check_and_binary_mime_round_trip_on_floci() {
    use std::sync::Arc;
    use std::time::Duration;

    let endpoint = std::env::var("RADDLE_FLOCI_ENDPOINT").unwrap();
    let url = url::Url::parse(&endpoint).unwrap();
    assert_eq!((url.scheme(), url.host_str()), ("http", Some("127.0.0.1")));
    assert!(
        url.port().is_some()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.username().is_empty()
            && url.password().is_none()
    );
    let client = aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .force_path_style(true)
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "000000000000",
                "fixture",
                None,
                None,
                "raddle-floci",
            ))
            .endpoint_url(endpoint)
            .build(),
    );
    let bucket = format!("raddle-{}", Uuid::new_v4().simple());
    client.create_bucket().bucket(&bucket).send().await.unwrap();
    let id = Uuid::new_v4();
    let first = raddle_claim_check::S3::new(
        client.clone(),
        &bucket,
        authority(id),
        Duration::from_secs(10),
    )
    .unwrap();
    let tenant = Tenant::new("local").unwrap();
    let other = Tenant::new("different").unwrap();
    let now = Utc::now();
    let binary = [0, 255, 19, 0, 42, 213];
    let write = Put {
        id: Uuid::new_v4(),
        bytes: &binary,
        content_type: "application/pdf",
        retain_until: now + TimeDelta::days(1),
    };
    let live = first.put(&tenant, write).await.unwrap();
    let expired = first
        .put(
            &tenant,
            Put {
                retain_until: now - TimeDelta::days(1),
                ..write
            },
        )
        .await
        .unwrap();
    let other_live = first.put(&other, write).await.unwrap();
    assert_eq!(first.put(&tenant, write).await.unwrap(), live);
    drop(first);
    let store = Arc::new(
        raddle_claim_check::S3::new(
            client.clone(),
            &bucket,
            authority(id),
            Duration::from_secs(10),
        )
        .unwrap(),
    );
    let result = store.load(&tenant, &live).await.unwrap();
    assert_eq!(result.bytes, binary);
    assert_eq!(result.content_type, "application/pdf");
    assert!(matches!(store.load(&other, &live).await, Err(Error::Token)));
    let batch = store.sweep(&tenant, now, 1, None).await.unwrap();
    assert_eq!(batch.scanned, 1);
    assert_eq!(batch.removed, 1);
    assert!(matches!(
        store.load(&tenant, &expired).await,
        Err(Error::Expired)
    ));
    assert_eq!(store.load(&other, &other_live).await.unwrap().bytes, binary);
    native::tcp_roundtrip(store.clone(), async || {
        client
            .list_objects_v2()
            .bucket(&bucket)
            .send()
            .await
            .unwrap()
            .contents()
            .len()
    })
    .await;
    store.delete(&tenant, &live).await.unwrap();
    store.delete(&tenant, &live).await.unwrap();
    store.delete(&other, &other_live).await.unwrap();
    client.delete_bucket().bucket(bucket).send().await.unwrap();
}
