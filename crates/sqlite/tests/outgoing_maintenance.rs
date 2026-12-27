//! A real file-backed writer transaction maintains scoped outgoing custody.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_sqlite::{Delivery, DeliveryKind, Error, OutgoingMaintenance, Store};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Notice(u32);

impl WireMessage for Notice {
    const NAME: &'static str = "outgoing.maintenance";
    const VERSION: u32 = 1;
}

async fn stage(
    store: &Store,
    tenant: &str,
    envelope: &Envelope,
    kind: DeliveryKind,
    route: &str,
    at: DateTime<Utc>,
) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage("test", tenant, envelope, &[Delivery::new(kind, route, at)])
        .await
        .unwrap();
    scope.commit(at).await.unwrap();
    ids[0]
}

#[tokio::test]
async fn outgoing_maintenance_is_atomic_and_fences_the_old_lease() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("outgoing.sqlite");
    let store = Store::open(&path).await.unwrap();
    let observer = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let now = Utc::now();
    let before = now - TimeDelta::minutes(1);
    let remote = DeliveryKind::Remote;
    let live = stage(
        &store,
        "north",
        &Envelope::encode(&Notice(1)).unwrap(),
        remote,
        "send",
        now,
    )
    .await;
    let lease = Duration::from_secs(60);
    assert_eq!(
        store
            .claim_for(remote, "send", 1, lease, now)
            .await
            .unwrap()[0]
            .id()
            .unwrap(),
        live
    );
    let envelope = Envelope::encode(&Notice(2)).unwrap();
    let expired = stage(&store, "north", &envelope, remote, "send", before).await;
    let stale = store
        .claim_for(remote, "send", 1, Duration::from_secs(1), before)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(stale.id().unwrap(), expired);
    let future = now + TimeDelta::hours(1);
    let doomed = stage(
        &store,
        "north",
        &Envelope::encode(&Notice(3)).unwrap(),
        remote,
        "send",
        future,
    )
    .await;
    let neighbor = stage(&store, "south", &envelope, remote, "send", future).await;
    let route = stage(&store, "north", &envelope, remote, "other", future).await;
    let local = stage(
        &store,
        "north",
        &envelope,
        DeliveryKind::Local,
        "send",
        future,
    )
    .await;
    let discard = [doomed, live, neighbor, route, local];

    let mut setup = store.begin().await.unwrap();
    sqlx::query(
        "CREATE TRIGGER refuse_release BEFORE UPDATE ON raddle_jobs
                 WHEN OLD.status='active' AND NEW.status='ready'
                 BEGIN SELECT RAISE(ABORT,'fixture refuses release'); END",
    )
    .execute(setup.connection())
    .await
    .unwrap();
    setup.commit(now).await.unwrap();
    assert!(
        store
            .discard_and_release_outgoing("north", "send", &discard, &[expired])
            .await
            .is_err()
    );
    assert_eq!(
        observer
            .inspect("north", doomed)
            .await
            .unwrap()
            .unwrap()
            .status,
        "ready"
    );
    assert_eq!(
        observer
            .inspect("north", expired)
            .await
            .unwrap()
            .unwrap()
            .status,
        "active"
    );
    let mut setup = store.begin().await.unwrap();
    sqlx::query("DROP TRIGGER refuse_release")
        .execute(setup.connection())
        .await
        .unwrap();
    setup.commit(now).await.unwrap();
    assert_eq!(
        store
            .discard_and_release_outgoing("north", "send", &discard, &[expired])
            .await
            .unwrap(),
        OutgoingMaintenance {
            discarded: 1,
            released: 1
        }
    );
    assert_eq!(
        store
            .discard_and_release_outgoing("north", "send", &discard, &[expired])
            .await
            .unwrap(),
        OutgoingMaintenance::default()
    );
    let fresh = observer
        .claim_for(remote, "send", 1, lease, now)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(fresh.id().unwrap(), expired);
    assert_eq!(
        fresh.envelope().unwrap().to_vec().unwrap(),
        envelope.to_vec().unwrap()
    );
    assert!(matches!(
        store.complete(&stale, before).await,
        Err(Error::StaleClaim)
    ));
    assert_eq!(
        store
            .delete_outgoing("north", "send", &[live, expired])
            .await
            .unwrap(),
        0
    );
    observer.complete(&fresh, now).await.unwrap();
    assert_eq!(
        store
            .delete_outgoing("north", "send", &[expired])
            .await
            .unwrap(),
        1
    );
    let first = stage(
        &store,
        "north",
        &Envelope::encode(&Notice(4)).unwrap(),
        remote,
        "send",
        future,
    )
    .await;
    let second = stage(
        &store,
        "north",
        &Envelope::encode(&Notice(5)).unwrap(),
        remote,
        "send",
        future,
    )
    .await;
    let batch = [first, second, first, local, neighbor, route];
    assert_eq!(
        store
            .delete_outgoing("north", "send", &batch)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .delete_outgoing("north", "send", &batch)
            .await
            .unwrap(),
        0
    );
    for (tenant, id) in [("north", local), ("south", neighbor), ("north", route)] {
        assert!(observer.inspect(tenant, id).await.unwrap().is_some());
    }
    store.close().await;
    observer.close().await;
}
