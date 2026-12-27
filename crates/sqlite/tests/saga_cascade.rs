//! Saga context flowing through ordinary durable SQLite staging and dispatch.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{Delivery, DeliveryKind, FailureDisposition, SagaState, Scope, Store, Worker};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const SAGA_ID: &str = "order-7";
const A: &str = "tenant-a";
const B: &str = "tenant-b";

#[derive(Default, Deserialize, Serialize)]
struct State {
    first: bool,
    second: bool,
}

impl SagaState for State {
    const NAME: &'static str = "cascade.state";
}

#[derive(Deserialize, Serialize)]
struct Start(String);

impl WireMessage for Start {
    const NAME: &'static str = "cascade.start";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct First {
    id: String,
    refuse: bool,
}

impl WireMessage for First {
    const NAME: &'static str = "cascade.first";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Second;

impl WireMessage for Second {
    const NAME: &'static str = "cascade.second";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Ordinary;

impl WireMessage for Ordinary {
    const NAME: &'static str = "cascade.ordinary";
    const VERSION: u32 = 1;
}

async fn enqueue(store: &Store, tenant: &str, destination: &str, envelope: Envelope) -> Uuid {
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage(
            "fixture",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, destination, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    ids[0]
}

async fn emit(scope: &mut Scope<'_>, envelope: Envelope, deliveries: &[Delivery]) {
    let tenant = scope.tenant().unwrap().to_owned();
    scope
        .stage("cascade", &tenant, &envelope, deliveries)
        .await
        .unwrap();
}

#[tokio::test]
async fn active_saga_identity_reaches_durable_cascade_and_rollback_discards_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("saga-cascade.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();

    let causal = Uuid::new_v4();
    let correlation = Uuid::new_v4();
    let emitted_id = Uuid::new_v4();
    let refused_id = Uuid::new_v4();
    let mut worker = Worker::try_new(store.clone(), WAIT).unwrap();
    worker
        .handle::<Start, _>("sagas", Codecs::default(), |start, scope| {
            Box::pin(async move {
                scope.insert_saga(&start.0, State::default()).await.unwrap();
                Ok(())
            })
        })
        .unwrap();
    worker
        .handle_existing_saga::<First, State, _, _>(
            "sagas",
            Codecs::default(),
            |message| Some(message.id.as_str()),
            move |message, saga, scope| {
                Box::pin(async move {
                    assert_eq!((saga.tenant(), saga.id()), (A, SAGA_ID));
                    saga.state_mut().first = true;
                    let now = Utc::now();
                    let id = if message.refuse {
                        refused_id
                    } else {
                        emitted_id
                    };
                    let child = Envelope::with_identity(id, now, &Second)
                        .unwrap()
                        .correlated(correlation, causal)
                        .unwrap()
                        .with_header("tenant".into(), B.into())
                        .unwrap();
                    assert!(!child.headers().contains_key("saga-id"));
                    emit(
                        scope,
                        child,
                        &[
                            Delivery::new(DeliveryKind::Local, "follow-up", now),
                            Delivery::new(DeliveryKind::Remote, "audit", now),
                        ],
                    )
                    .await;
                    if message.refuse {
                        saga.state_mut().second = true;
                        // Save once before refusing so the test witnesses real state rollback too.
                        scope.save_saga(saga).await.unwrap();
                        return Err(FailureDisposition::Reject);
                    }
                    let override_id = Envelope::encode(&Ordinary)
                        .unwrap()
                        .with_header("saga-id".into(), "explicit-child".into())
                        .unwrap();
                    emit(
                        scope,
                        override_id,
                        &[Delivery::new(DeliveryKind::Remote, "explicit", now)],
                    )
                    .await;
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
        .handle::<Ordinary, _>("plain", Codecs::default(), |_, scope| {
            Box::pin(async move {
                let ordinary = Envelope::encode(&Ordinary).unwrap();
                emit(
                    scope,
                    ordinary,
                    &[Delivery::new(DeliveryKind::Remote, "ordinary", Utc::now())],
                )
                .await;
                Ok(())
            })
        })
        .unwrap();

    for tenant in [A, B] {
        enqueue(
            &store,
            tenant,
            "sagas",
            Envelope::encode(&Start(SAGA_ID.into())).unwrap(),
        )
        .await;
        assert!(worker.run_once().await.unwrap());
    }
    for refuse in [true, false] {
        let first = Envelope::encode(&First {
            id: SAGA_ID.into(),
            refuse,
        })
        .unwrap()
        .with_header("saga-id".into(), "wrong-incoming-key".into())
        .unwrap();
        let job = enqueue(&store, A, "sagas", first).await;
        assert!(worker.run_once().await.unwrap());
        let status = store.inspect(A, job).await.unwrap().unwrap().status;
        assert_eq!(status, if refuse { "dead" } else { "completed" });
    }
    let ordinary = Envelope::encode(&Ordinary)
        .unwrap()
        .with_header("saga-id".into(), "untrusted-ordinary-header".into())
        .unwrap();
    enqueue(&store, B, "plain", ordinary).await;
    assert!(worker.run_once().await.unwrap());
    assert!(!worker.run_once().await.unwrap());
    store.close().await;

    let reopened = Store::open(path).await.unwrap();
    let a = reopened
        .load_saga::<State>(A, SAGA_ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.revision(), 2);
    assert!(a.state().first);
    assert!(!a.state().second);

    let mut follow_up = Worker::try_new(reopened.clone(), WAIT).unwrap();
    follow_up
        .handle_existing_saga::<Second, State, _, _>(
            "follow-up",
            Codecs::default(),
            |_| None,
            move |_, saga, scope| {
                Box::pin(async move {
                    let child = scope.envelope().unwrap().unwrap();
                    assert_eq!(child.id(), emitted_id);
                    assert_eq!(child.correlation_id(), Some(correlation));
                    assert_eq!(child.causation_id(), Some(causal));
                    assert_eq!(child.headers()["saga-id"], SAGA_ID);
                    assert_eq!(child.headers()["tenant"], B);
                    assert_eq!(scope.tenant(), Some(A));
                    assert_eq!((saga.tenant(), saga.id()), (A, SAGA_ID));
                    assert!(saga.state().first);
                    saga.state_mut().second = true;
                    Ok(())
                })
            },
        )
        .unwrap();
    assert!(follow_up.run_once().await.unwrap());
    assert!(!follow_up.run_once().await.unwrap());
    let a = reopened
        .load_saga::<State>(A, SAGA_ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.revision(), 3);
    assert!(a.state().first && a.state().second);
    let b = reopened
        .load_saga::<State>(B, SAGA_ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.revision(), 1);
    assert!(!b.state().first && !b.state().second);

    let claimed = reopened
        .claim(DeliveryKind::Remote, 10, WAIT, Utc::now())
        .await
        .unwrap();
    assert_eq!(claimed.len(), 3);
    for (claim, destination, tenant, header) in [
        (&claimed[0], "audit", A, Some(SAGA_ID)),
        (&claimed[1], "explicit", A, Some("explicit-child")),
        (&claimed[2], "ordinary", B, None),
    ] {
        assert_eq!((claim.destination(), claim.tenant()), (destination, tenant));
        let envelope = claim.envelope().unwrap();
        assert_eq!(
            envelope.headers().get("saga-id").map(String::as_str),
            header
        );
        assert_ne!(envelope.id(), refused_id);
    }
    assert_eq!(claimed[0].envelope().unwrap().id(), emitted_id);
    reopened.close().await;
}
