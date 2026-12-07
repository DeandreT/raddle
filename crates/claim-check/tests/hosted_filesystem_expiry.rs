//! Hosted expiry for both persisted filesystem layouts.
#![cfg(feature = "hosted-expiry")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle_claim_check::{Authority, Filesystem, Put, Store, Tenant, expiry};
use raddle_host::Host;
use uuid::Uuid;

#[tokio::test]
async fn host_sweeps_expired_framed_and_sidecar_files_in_the_selected_tenant() {
    let directory = tempfile::tempdir().unwrap();
    let authority = Authority::new(Uuid::new_v4(), [4; 32], 4096).unwrap();
    let framed = Filesystem::open(directory.path(), authority.clone()).unwrap();
    let sidecar = Filesystem::open_with_mime_sidecar(directory.path(), authority).unwrap();
    let north = Tenant::new("north").unwrap();
    let south = Tenant::new("south").unwrap();
    let old = Put {
        id: Uuid::new_v4(),
        bytes: b"expired",
        content_type: "application/octet-stream",
        retain_until: Utc::now() - TimeDelta::hours(1),
    };
    sidecar.put(&north, old).await.unwrap();
    framed
        .put(
            &north,
            Put {
                id: Uuid::new_v4(),
                ..old
            },
        )
        .await
        .unwrap();
    let namespace = directory
        .path()
        .read_dir()
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let published: Vec<_> = namespace
        .read_dir()
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|suffix| suffix == "claim"))
        .collect();
    assert_eq!(published.len(), 2);
    assert!(published.iter().any(|path| path.is_file()));
    assert!(
        published
            .iter()
            .any(|path| { path.join("payload").is_file() && path.join("content-type").is_file() })
    );
    let live = sidecar
        .put(
            &north,
            Put {
                id: Uuid::new_v4(),
                bytes: b"live",
                retain_until: Utc::now() + TimeDelta::hours(1),
                ..old
            },
        )
        .await
        .unwrap();
    let neighbor = sidecar
        .put(
            &south,
            Put {
                id: Uuid::new_v4(),
                ..old
            },
        )
        .await
        .unwrap();

    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    expiry::register(
        &mut host,
        "files-expiry",
        expiry::Source::Filesystem(framed.clone()),
        north.clone(),
        Duration::from_millis(10),
        1,
    )
    .unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    let removed = tokio::time::timeout(Duration::from_secs(5), async {
        while published.iter().any(|path| path.exists()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    handle.shutdown();
    task.await.unwrap().unwrap();
    removed.unwrap();

    assert_eq!(framed.load(&north, &live).await.unwrap().bytes, b"live");
    assert_eq!(
        framed.load(&south, &neighbor).await.unwrap().bytes,
        b"expired"
    );
    assert!(!handle.snapshot().running);
}
