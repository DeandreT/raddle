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
        Err(Error::Missing)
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
        .next()
        .unwrap()
        .unwrap()
        .path();
    let original = std::fs::read(&payload).unwrap();
    let outside_file = outside.path().join(payload.file_name().unwrap());
    std::fs::rename(&payload, &outside_file).unwrap();
    std::os::unix::fs::symlink(&outside_file, &payload).unwrap();
    assert!(store.load(&tenant, &token).await.is_err());
    assert!(store.put(&tenant, write).await.is_err());
    store.delete(&tenant, &token).await.unwrap();
    assert_eq!(std::fs::read(outside_file).unwrap(), original);
}

#[cfg(feature = "tcp")]
mod native {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use chrono::TimeDelta;
    use raddle::transport::{Transport, TransportError};
    use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
    use raddle_claim_check::tcp::{Publisher, Rehydrate, Settings};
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

    pub(super) async fn tcp_roundtrip<S: Store + 'static>(store: Arc<S>) {
        let settings = Settings {
            threshold: 2048,
            retention: Duration::from_secs(86_400),
            original_limits: EnvelopeLimits::default(),
        };
        let tenant = Tenant::new("selected-tenant").unwrap();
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
            underlying: store.clone(),
            fail_first_load: AtomicBool::new(true),
        });
        let consumer = Rehydrate::new(
            receiver_store,
            tenant.clone(),
            settings.original_limits,
            Custody(sender),
        );
        let task = tokio::spawn(receiver.run(Arc::new(consumer), cancellation.clone()));
        let route = || {
            raddle_tcp::Publisher::try_new(
                BTreeMap::from([(
                    "docs".into(),
                    Endpoint::try_new("127.0.0.1", address.port()).unwrap(),
                )]),
                limits,
            )
            .unwrap()
        };
        let document = Envelope::encode(&Document("example 🧾\0".repeat(8192)))
            .unwrap()
            .with_header("workflow".into(), "invoice".into())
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
        publisher.publish("docs", &inline).await.unwrap();
        assert_eq!(inbox.recv().await.unwrap().id(), inline.id());
        assert_eq!(
            publisher.publish("docs", &document).await,
            Err(TransportError::Transient)
        );
        assert!(inbox.try_recv().is_err());
        assert_eq!(document.to_vec().unwrap(), original);

        // Reconstruct the same immutable write to identify the retained object.
        let token = store
            .put(
                &tenant,
                Put {
                    id: document.id(),
                    bytes: &original,
                    content_type: "application/vnd.raddle.envelope+json",
                    retain_until: document.created_at() + TimeDelta::days(1),
                },
            )
            .await
            .unwrap();
        assert_eq!(store.load(&tenant, &token).await.unwrap().bytes, original);
        publisher.publish("docs", &document).await.unwrap();
        assert_eq!(inbox.recv().await.unwrap().to_vec().unwrap(), original);
        assert_eq!(store.load(&tenant, &token).await.unwrap().bytes, original);
        store.delete(&tenant, &token).await.unwrap();
        assert!(matches!(
            store.load(&tenant, &token).await,
            Err(Error::Missing)
        ));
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
        let store = Filesystem::open(root.path(), super::authority(Uuid::new_v4())).unwrap();
        tcp_roundtrip(Arc::new(store)).await;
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
        Err(Error::Missing)
    ));
    assert_eq!(store.load(&other, &other_live).await.unwrap().bytes, binary);
    native::tcp_roundtrip(store.clone()).await;
    store.delete(&tenant, &live).await.unwrap();
    store.delete(&tenant, &live).await.unwrap();
    store.delete(&other, &other_live).await.unwrap();
    client.delete_bucket().bucket(bucket).send().await.unwrap();
}
