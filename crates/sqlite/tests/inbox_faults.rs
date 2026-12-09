//! Real TCP custody into SQLite with selective refusal and an observable load.
#![allow(clippy::unwrap_used)]

use std::future::{Future, poll_fn};
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_sqlite::{Delivery, DeliveryKind, Store};
use raddle_tcp::{Consumer, Delivery as Disposition, Endpoint, Limits, Peer, Publisher, Receiver};
use raddle_testkit::inbox::{InboxControl, inbox_control};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Change(u32);

impl WireMessage for Change {
    const NAME: &'static str = "fixture.change";
    const VERSION: u32 = 1;
}

struct Intake {
    store: Store,
    selected: Uuid,
    control: Arc<InboxControl<Uuid>>,
}

impl Consumer for Intake {
    async fn accept(&self, _: Peer, message: Envelope) -> Disposition {
        let id = message.id();
        let route = if id == self.selected {
            "selected"
        } else {
            "neighbor"
        };
        let result = self
            .control
            .access(&id, async {
                let now = Utc::now();
                let mut scope = self.store.begin().await?;
                scope
                    .stage_received(
                        "tcp-fixture",
                        "tenant",
                        &message,
                        &[Delivery::new(DeliveryKind::Local, route, now)],
                    )
                    .await?;
                scope.commit(now).await
            })
            .await;
        match result {
            Ok(()) => Disposition::Accepted,
            Err(_) => Disposition::Retry,
        }
    }
}

#[tokio::test]
async fn selected_inbox_outage_preserves_sender_custody_and_blocked_load_resumes() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("inbox.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let selected = Envelope::encode(&Change(1)).unwrap();
    let neighbor = Envelope::encode(&Change(2)).unwrap();
    let key = selected.id();
    let (control, mut held) = inbox_control(key);
    let control = Arc::new(control);
    let intake = Arc::new(Intake {
        store: store.clone(),
        selected: key,
        control: Arc::clone(&control),
    });
    let budget = Duration::from_secs(10);
    let limits = Limits {
        deadline: budget,
        ..Default::default()
    };
    let receiver = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), limits)
        .await
        .unwrap();
    let address = receiver.local_addr().unwrap();
    let endpoint = Endpoint::try_new("127.0.0.1", address.port()).unwrap();
    let publisher = Publisher::try_new([("inbox".to_owned(), endpoint)].into(), limits).unwrap();
    let stop = CancellationToken::new();
    let _cancel_on_drop = stop.clone().drop_guard();
    let listening = tokio::spawn(receiver.run(intake, stop.clone()));
    let lease = Duration::from_secs(5);

    control.set_available(false);
    assert_eq!(
        publisher.publish("inbox", &selected).await,
        Err(TransportError::Transient)
    );
    assert_eq!(
        held.try_recv().err(),
        Some(tokio::sync::mpsc::error::TryRecvError::Empty)
    );
    publisher.publish("inbox", &neighbor).await.unwrap();
    let neighbors = store
        .claim_for(DeliveryKind::Local, "neighbor", 1, lease, Utc::now())
        .await
        .unwrap();
    assert_eq!(neighbors.len(), 1);
    assert_eq!(neighbors[0].envelope().unwrap().id(), neighbor.id());
    assert!(
        store
            .claim_for(DeliveryKind::Local, "selected", 1, lease, Utc::now())
            .await
            .unwrap()
            .is_empty()
    );

    control.set_available(true);
    let republish = publisher.publish("inbox", &selected);
    let resume_ingress = async {
        let observation = held.recv().await.unwrap();
        assert_eq!(*observation.value(), key);
        assert!(
            store
                .claim_for(DeliveryKind::Local, "selected", 1, lease, Utc::now())
                .await
                .unwrap()
                .is_empty()
        );
        observation.release().unwrap();
    };
    let (ack, ()) = tokio::time::timeout(budget, async { tokio::join!(republish, resume_ingress) })
        .await
        .unwrap();
    ack.unwrap();

    // The single SQLite connection is held by a different real transaction.
    // After the gate is released, observe the actual claim future go pending
    // before returning the writer. No elapsed sleep stands in for the load.
    let lock = store.begin().await.unwrap();
    let contention = Notify::new();
    let mut claim =
        Box::pin(store.claim_for(DeliveryKind::Local, "selected", 1, lease, Utc::now()));
    let loading = control.access(
        &key,
        poll_fn(|cx| {
            let polled = claim.as_mut().poll(cx);
            if polled.is_pending() {
                contention.notify_one();
            }
            polled
        }),
    );
    let release = async {
        let observation = held.recv().await.unwrap();
        assert_eq!(*observation.value(), key);
        observation.release().unwrap();
        contention.notified().await;
        lock.rollback().await.unwrap();
    };
    let (loaded, ()) = tokio::time::timeout(budget, async { tokio::join!(loading, release) })
        .await
        .unwrap();
    let loaded = loaded.unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].envelope().unwrap().id(), key);
    let mut scope = store.begin().await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE message_id = ?")
        .bind(key.to_string())
        .fetch_one(scope.connection())
        .await
        .unwrap();
    assert_eq!(count, 1);
    scope.rollback().await.unwrap();
    stop.cancel();
    tokio::time::timeout(budget, listening)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(Receiver::bind(address, limits).await.unwrap());
    store.close().await;
    directory.close().unwrap();
}
