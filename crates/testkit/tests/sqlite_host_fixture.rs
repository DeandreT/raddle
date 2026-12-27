//! Two independent SQLite callers exercise readiness and isolated custody.
#![allow(clippy::unwrap_used)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_sqlite::{Delivery, DeliveryKind, Error, Store};
use raddle_testkit::host_fixture::{wait_for_state, with_host};
use serde::{Deserialize, Serialize};
use tokio::sync::{Barrier, watch};
use tokio::time::Instant;

#[derive(Serialize, Deserialize)]
struct Memo;

impl WireMessage for Memo {
    const NAME: &'static str = "fixture.memo";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn independently_hosted_sqlite_fixtures_only_see_their_own_custody() {
    let root = tempfile::tempdir().unwrap();
    let overlap = Arc::new(Barrier::new(2));
    let message = Envelope::encode(&Memo).unwrap();
    let write = hosted_store(
        root.path().join("write.sqlite"),
        message.clone(),
        Arc::clone(&overlap),
        true,
    );
    let empty = hosted_store(root.path().join("empty.sqlite"), message, overlap, false);
    tokio::join!(write, empty);
}

async fn hosted_store(path: PathBuf, message: Envelope, overlap: Arc<Barrier>, writes: bool) {
    let budget = Duration::from_secs(12);
    let deadline = Instant::now() + budget;
    let (migrated, mut readiness) = watch::channel(None::<Store>);
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    let handle = host.handle();
    host.service(
        "sqlite-fixture",
        RestartPolicy::NEVER,
        move |mut context| {
            let path = path.clone();
            let migrated = migrated.clone();
            async move {
                let store = Store::open(path)
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                store
                    .migrate()
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                context.set_ready(true);
                migrated.send_replace(Some(store.clone()));
                context.cancelled().await;
                store.close().await;
                Ok(())
            }
        },
    )
    .unwrap();
    let running = &handle;
    with_host(
        host,
        budget,
        async {
            wait_for_state(&mut readiness, deadline, Option::is_some)
                .await
                .map_err(|_| Error::Invalid("SQLite fixture did not become ready"))?
                .ok_or(Error::Invalid("SQLite fixture did not supply its store"))
        },
        |store| async move {
            assert!(running.snapshot().ready);
            overlap.wait().await;
            let now = Utc::now();
            if writes {
                let mut scope = store.begin().await?;
                scope
                    .stage(
                        "fixture",
                        "test-tenant",
                        &message,
                        &[Delivery::new(DeliveryKind::Local, "memos", now)],
                    )
                    .await?;
                scope.commit(now).await?;
            }
            overlap.wait().await;
            let claims = store
                .claim_for(
                    DeliveryKind::Local,
                    "memos",
                    1,
                    Duration::from_secs(5),
                    Utc::now(),
                )
                .await?;
            assert_eq!(claims.len(), usize::from(writes));
            if let Some(claim) = claims.first() {
                assert_eq!(claim.envelope()?.id(), message.id());
            }
            Ok(())
        },
    )
    .await
    .unwrap();
    assert!(!handle.snapshot().running);
}
