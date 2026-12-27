//! Uses the same Testkit data and attempt controls in file-backed SQLite.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{Delivery, DeliveryKind, FailureDisposition, Store, Worker};
use raddle_testkit::fixture::child_message;
use raddle_testkit::{AttemptScript, AttemptScriptError, AttemptSummary};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Memo(u32);

impl WireMessage for Memo {
    const NAME: &'static str = "fixture.memo";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn scripted_identity_scopes_rejection_to_one_durable_sqlite_delivery() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("fixtures.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let root = Envelope::encode(&Memo(11)).unwrap();
    let message = child_message(&root, &Memo(12)).unwrap();
    let refused = ("refused".to_owned(), message.id());
    let healthy = ("healthy".to_owned(), message.id());
    let script = Arc::new(
        AttemptScript::new([
            (refused.clone(), [Err(FailureDisposition::Reject)]),
            (healthy.clone(), [Ok(())]),
        ])
        .unwrap(),
    );
    assert_eq!(
        script.attempt(&("neighbor".to_owned(), message.id())),
        Err(AttemptScriptError::Unknown)
    );
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let route = [Delivery::new(DeliveryKind::Local, "memos", now)];
    let refused_job = scope
        .stage("fixture", &refused.0, &message, &route)
        .await
        .unwrap()[0];
    let healthy_job = scope
        .stage("fixture", &healthy.0, &message, &route)
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    assert_ne!(refused_job, healthy_job);

    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(5)).unwrap();
    worker
        .handle::<Memo, _>("memos", Codecs::default(), {
            let script = Arc::clone(&script);
            let parent = root.id();
            move |memo, scope| {
                let script = Arc::clone(&script);
                Box::pin(async move {
                    let original = scope.envelope().unwrap().unwrap();
                    assert_eq!(memo.0, 12);
                    assert_eq!(original.correlation_id(), Some(parent));
                    assert_eq!(original.causation_id(), Some(parent));
                    script
                        .attempt(&(scope.tenant().unwrap().to_owned(), original.id()))
                        .unwrap()
                })
            }
        })
        .unwrap();
    assert!(worker.run_once().await.unwrap());
    assert!(worker.run_once().await.unwrap());
    assert!(!worker.run_once().await.unwrap());
    let dead = store
        .inspect(&refused.0, refused_job)
        .await
        .unwrap()
        .unwrap();
    let completed = store
        .inspect(&healthy.0, healthy_job)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((dead.status.as_str(), dead.attempts), ("dead", 1));
    assert_eq!(
        (completed.status.as_str(), completed.attempts),
        ("completed", 1)
    );
    for key in [refused, healthy] {
        assert_eq!(
            script.summary(&key).unwrap(),
            AttemptSummary {
                attempted: 1,
                remaining: 0
            }
        );
    }
    store.close().await;
    directory.close().unwrap();
}
