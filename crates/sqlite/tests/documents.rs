//! Typed document actions run in the real SQLite worker's borrowed scope.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{
    SubscriptionName,
    storage::StorageAction,
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_sqlite::{Delivery, DeliveryKind, Documents, Error, FailureDisposition, Store, Worker};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Document {
    reference: String,
    value: u32,
}

#[derive(Deserialize, Serialize)]
struct Change {
    id: String,
    value: u32,
    attempted_tenant: Option<String>,
    fail_after_previous_write: bool,
}

impl WireMessage for Change {
    const NAME: &'static str = "document.adjust";
    const VERSION: u32 = 1;
}

fn document(id: &str, value: u32) -> Document {
    Document {
        reference: id.into(),
        value,
    }
}

#[tokio::test]
async fn returned_document_decisions_follow_scope_tenant_and_rollback_across_file_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("documents.db");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let docs = Arc::new(Documents::new(
        SubscriptionName::try_new("orders").unwrap(),
        |doc: &Document| &doc.reference,
    ));
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    assert!(
        docs.load(&mut scope, "north", "shared")
            .await
            .unwrap()
            .is_none()
    );
    docs.apply(
        &mut scope,
        "north",
        &[StorageAction::Insert(document("shared", 10))],
    )
    .await
    .unwrap();
    docs.apply(
        &mut scope,
        "south",
        &[StorageAction::Upsert(document("shared", 90))],
    )
    .await
    .unwrap();
    let inputs = [
        Change {
            id: "shared".into(),
            value: 40,
            attempted_tenant: None,
            fail_after_previous_write: false,
        },
        Change {
            id: "shared".into(),
            value: 60,
            attempted_tenant: None,
            fail_after_previous_write: true,
        },
        Change {
            id: "shared".into(),
            value: 100,
            attempted_tenant: Some("south".into()),
            fail_after_previous_write: false,
        },
        Change {
            id: "missing".into(),
            value: 90,
            attempted_tenant: None,
            fail_after_previous_write: false,
        },
    ];
    for request in &inputs {
        scope
            .stage(
                "api",
                "north",
                &Envelope::encode(request).unwrap(),
                &[Delivery::new(DeliveryKind::Local, "adjust", now)],
            )
            .await
            .unwrap();
    }
    scope.commit(now).await.unwrap();
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(3)).unwrap();
    let implementation = Arc::clone(&docs);
    worker
        .handle::<Change, _>("adjust", Codecs::default(), move |request, scope| {
            let implementation = Arc::clone(&implementation);
            Box::pin(async move {
                let trusted = scope.tenant().ok_or(FailureDisposition::Reject)?.to_owned();
                let tenant = request.attempted_tenant.as_deref().unwrap_or(&trusted);
                let current = implementation
                    .require(scope, tenant, &request.id)
                    .await
                    .map_err(|error| {
                        assert!(matches!(
                            error,
                            Error::MissingDocument | Error::Invalid("invalid document tenant")
                        ));
                        FailureDisposition::Reject
                    })?;
                let output = Envelope::encode(&request).unwrap();
                scope
                    .stage(
                        "document",
                        &trusted,
                        &output,
                        &[Delivery::new(DeliveryKind::Remote, "notices", Utc::now())],
                    )
                    .await
                    .map_err(|_| FailureDisposition::Retry)?;
                let mut actions = vec![
                    StorageAction::Nothing,
                    StorageAction::Update(document(&current.reference, request.value)),
                ];
                if request.fail_after_previous_write {
                    actions.push(StorageAction::Store(document("absent", 0)));
                }
                implementation
                    .apply(scope, &trusted, &actions)
                    .await
                    .map_err(|error| {
                        assert!(matches!(error, Error::MissingDocument));
                        FailureDisposition::Reject
                    })
            })
        })
        .unwrap();
    for _ in &inputs {
        assert!(worker.run_once().await.unwrap());
    }
    assert!(!worker.run_once().await.unwrap());
    store.close().await;
    let reopened = Store::open(&path).await.unwrap();
    let mut scope = reopened.begin().await.unwrap();
    assert_eq!(
        docs.require(&mut scope, "north", "shared")
            .await
            .unwrap()
            .value,
        40
    );
    assert_eq!(
        docs.require(&mut scope, "south", "shared")
            .await
            .unwrap()
            .value,
        90
    );
    docs.apply(
        &mut scope,
        "south",
        &[StorageAction::Delete(document("shared", 0))],
    )
    .await
    .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let mut scope = reopened.begin().await.unwrap();
    assert!(
        docs.load(&mut scope, "south", "shared")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        docs.require(&mut scope, "north", "shared")
            .await
            .unwrap()
            .value,
        40
    );
    scope.rollback().await.unwrap();
    assert_eq!(
        reopened
            .claim_for(
                DeliveryKind::Remote,
                "notices",
                9,
                Duration::from_secs(10),
                Utc::now()
            )
            .await
            .unwrap()
            .len(),
        1
    );
    reopened.close().await;
}
