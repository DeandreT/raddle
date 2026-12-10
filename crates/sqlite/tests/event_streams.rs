//! Event appends through the ordinary Worker on a migrated, file-backed store.
#![allow(clippy::unwrap_used)]

use std::{path::Path, time::Duration};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, EnvelopeLimits, WireError, WireMessage};
use raddle_sqlite::{
    Delivery, DeliveryKind, FailureDisposition, Store, Worker,
    events::{Aggregate, EventError, EventStream, ExpectedRevision},
};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, SqliteConnection, migrate::Migrate, sqlite::SqliteConnectOptions};
use uuid::Uuid;

const TENANT: &str = "orders-a";
const NEIGHBOR: &str = "orders-b";

#[derive(Clone, Copy, Serialize, Deserialize)]
enum Attempt {
    Commit,
    CatchStaleRevision,
    CatchOverLimit,
    RejectAfterAppend,
}

#[derive(Serialize, Deserialize)]
struct WriteOrder {
    id: Uuid,
    event_id: Uuid,
    expected: u64,
    amount: u32,
    attempt: Attempt,
}

impl WireMessage for WriteOrder {
    const NAME: &'static str = "test.write-order";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
struct OrderChanged(u32);

impl WireMessage for OrderChanged {
    const NAME: &'static str = "test.order-changed";
    const VERSION: u32 = 2;
}

fn stream(tenant: &str, id: Uuid) -> EventStream {
    EventStream::new(tenant, id, "test.order", 1).unwrap()
}

#[derive(Default)]
struct OrderTotal(u32);

impl Aggregate for OrderTotal {
    const NAME: &'static str = "test.order";
    const EPOCH: u32 = 1;
    type Event = OrderChanged;

    fn apply(&mut self, event: OrderChanged) -> Result<(), EventError> {
        self.0 = self
            .0
            .checked_add(event.0)
            .ok_or(EventError::Rejected("total overflow"))?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct LegacyOrderChanged {
    quantity: u32,
}

impl WireMessage for LegacyOrderChanged {
    const NAME: &'static str = OrderChanged::NAME;
    const VERSION: u32 = 1;
}

fn event_codecs() -> Codecs {
    let mut codecs = Codecs::default();
    codecs
        .upcast(OrderChanged::NAME, 1, |legacy| {
            Ok(legacy["quantity"].clone())
        })
        .unwrap();
    codecs
}

async fn seed_legacy_job(path: &Path, tenant: &str, message: &WriteOrder) -> Uuid {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true);
    let mut connection = SqliteConnection::connect_with(&options).await.unwrap();
    let migrations = sqlx::migrate!();
    let initial = migrations.iter().next().unwrap();
    assert_eq!(initial.version, 202610240001);
    connection.ensure_migrations_table().await.unwrap();
    connection.apply(initial).await.unwrap();
    let id = Uuid::new_v4();
    let envelope = Envelope::encode(message).unwrap();
    sqlx::query(
        "INSERT INTO raddle_jobs(id,source,tenant,destination,kind,message_id,envelope,
                                 fingerprint,available_at,max_attempts)
         VALUES(?,'application',?,'write-order','local',?,?,X'00',?,1)",
    )
    .bind(id.to_string())
    .bind(tenant)
    .bind(envelope.id().to_string())
    .bind(envelope.to_vec().unwrap())
    .bind(Utc::now().timestamp_millis())
    .execute(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
    id
}

async fn enqueue(store: &Store, tenant: &str, message: &WriteOrder) -> Uuid {
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let mut delivery = Delivery::new(DeliveryKind::Local, "write-order", now);
    delivery.max_attempts = 1;
    let ids = scope
        .stage(
            "application",
            tenant,
            &Envelope::encode(message).unwrap(),
            &[delivery],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    ids[0]
}

#[tokio::test]
async fn typed_decisions_fold_multiple_pages_and_share_worker_commit() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("decide.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let id = Uuid::new_v4();
    let stream = EventStream::for_aggregate::<OrderTotal>(TENANT, id).unwrap();
    let neighbor = EventStream::for_aggregate::<OrderTotal>(NEIGHBOR, id).unwrap();
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    assert!(
        scope
            .rehydrate::<OrderTotal>(&stream, &event_codecs(), 300)
            .await
            .unwrap()
            .is_none()
    );
    scope
        .append_messages(
            &stream,
            ExpectedRevision::NoStream,
            &[LegacyOrderChanged { quantity: 2 }],
        )
        .await
        .unwrap();
    let batch: Vec<_> = (0..256).map(|_| OrderChanged(1)).collect();
    scope
        .append_messages(&stream, ExpectedRevision::Exact(1), &batch)
        .await
        .unwrap();
    scope
        .decide::<OrderTotal>(&neighbor, &event_codecs(), 300, |prior| {
            assert!(prior.is_none());
            Ok(vec![OrderChanged(500)])
        })
        .await
        .unwrap();
    scope.commit(now).await.unwrap();

    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(10)).unwrap();
    worker
        .handle(
            "write-order",
            Codecs::default(),
            |message: WriteOrder, scope| {
                Box::pin(async move {
                    let tenant = scope.tenant().unwrap().to_owned();
                    let stream =
                        EventStream::for_aggregate::<OrderTotal>(&tenant, message.id).unwrap();
                    let revision = scope
                        .decide::<OrderTotal>(&stream, &event_codecs(), 300, |prior| {
                            assert_eq!(prior.unwrap().0, message.expected as u32);
                            Ok(if message.amount == 0 {
                                vec![]
                            } else {
                                vec![OrderChanged(message.amount)]
                            })
                        })
                        .await
                        .unwrap();
                    if message.amount > 0 {
                        scope
                            .stage(
                                "decider",
                                &tenant,
                                &Envelope::encode(&OrderChanged(revision as u32)).unwrap(),
                                &[Delivery::new(DeliveryKind::Remote, "decisions", Utc::now())],
                            )
                            .await
                            .unwrap();
                    }
                    match message.attempt {
                        Attempt::RejectAfterAppend => Err(FailureDisposition::Reject),
                        _ => Ok(()),
                    }
                })
            },
        )
        .unwrap();
    for (amount, expected, attempt) in [
        (4, 258, Attempt::Commit),
        (99, 262, Attempt::RejectAfterAppend),
        (0, 262, Attempt::Commit),
    ] {
        enqueue(
            &store,
            TENANT,
            &WriteOrder {
                id,
                event_id: Uuid::new_v4(),
                amount,
                expected,
                attempt,
            },
        )
        .await;
        assert!(worker.run_once().await.unwrap());
    }
    store.close().await;

    let reopened = Store::open(&path).await.unwrap();
    let mut scope = reopened.begin().await.unwrap();
    assert!(matches!(
        scope
            .rehydrate::<OrderTotal>(&stream, &event_codecs(), 257)
            .await,
        Err(EventError::FoldLimit)
    ));
    assert!(matches!(
        scope
            .rehydrate::<OrderTotal>(&stream, &Codecs::default(), 300)
            .await,
        Err(EventError::Wire(_))
    ));
    let value = scope
        .rehydrate::<OrderTotal>(&stream, &event_codecs(), 300)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((value.revision, value.state.0), (258, 262));
    let value = scope
        .rehydrate::<OrderTotal>(&neighbor, &event_codecs(), 300)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((value.revision, value.state.0), (1, 500));
    scope.rollback().await.unwrap();
    assert_eq!(
        reopened
            .claim_for(
                DeliveryKind::Remote,
                "decisions",
                3,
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

#[tokio::test]
async fn required_aggregate_uses_the_worker_tenant_and_refuses_absence() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("required.sqlite"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let id = Uuid::new_v4();
    let north = EventStream::for_aggregate::<OrderTotal>(TENANT, id).unwrap();
    let south = EventStream::for_aggregate::<OrderTotal>(NEIGHBOR, id).unwrap();
    let mut setup = store.begin().await.unwrap();
    sqlx::query("CREATE TABLE required_effects (tenant text NOT NULL)")
        .execute(setup.connection())
        .await
        .unwrap();
    setup
        .append_messages(&north, ExpectedRevision::NoStream, &[OrderChanged(10)])
        .await
        .unwrap();
    setup.commit(Utc::now()).await.unwrap();
    let message = WriteOrder {
        id,
        event_id: Uuid::new_v4(),
        expected: 0,
        amount: 3,
        attempt: Attempt::Commit,
    };
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(10)).unwrap();
    worker
        .handle(
            "write-order",
            Codecs::default(),
            |message: WriteOrder, scope| {
                Box::pin(async move {
                    let tenant = scope.tenant().unwrap().to_owned();
                    sqlx::query("INSERT INTO required_effects VALUES (?)")
                        .bind(&tenant)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    let stream =
                        EventStream::for_aggregate::<OrderTotal>(&tenant, message.id).unwrap();
                    match scope
                        .decide::<OrderTotal>(&stream, &event_codecs(), 32, |prior| {
                            prior.ok_or(EventError::Rejected("required aggregate is absent"))?;
                            Ok(vec![OrderChanged(message.amount)])
                        })
                        .await
                    {
                        Ok(2) => Ok(()),
                        Err(EventError::Rejected("required aggregate is absent")) => {
                            Err(FailureDisposition::Reject)
                        }
                        other => panic!("unexpected required aggregate outcome: {other:?}"),
                    }
                })
            },
        )
        .unwrap();
    let missing = enqueue(&store, NEIGHBOR, &message).await;
    assert!(worker.run_once().await.unwrap());
    assert_eq!(
        store
            .inspect(NEIGHBOR, missing)
            .await
            .unwrap()
            .unwrap()
            .status,
        "dead"
    );
    let mut scope = store.begin().await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM required_effects")
        .fetch_one(scope.connection())
        .await
        .unwrap();
    assert_eq!(count, 0);
    assert!(
        scope
            .rehydrate::<OrderTotal>(&south, &event_codecs(), 32)
            .await
            .unwrap()
            .is_none()
    );
    scope
        .append_messages(&south, ExpectedRevision::NoStream, &[OrderChanged(20)])
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    for tenant in [TENANT, NEIGHBOR] {
        let job = enqueue(&store, tenant, &message).await;
        assert!(worker.run_once().await.unwrap());
        assert_eq!(
            store.inspect(tenant, job).await.unwrap().unwrap().status,
            "completed"
        );
    }
    let mut scope = store.begin().await.unwrap();
    for (stream, total) in [(&north, 13), (&south, 23)] {
        let aggregate = scope
            .rehydrate::<OrderTotal>(stream, &event_codecs(), 32)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((aggregate.revision, aggregate.state.0), (2, total));
    }
    let tenants: Vec<String> =
        sqlx::query_scalar("SELECT tenant FROM required_effects ORDER BY tenant")
            .fetch_all(scope.connection())
            .await
            .unwrap();
    assert_eq!(tenants, [TENANT, NEIGHBOR]);
    scope.rollback().await.unwrap();
    store.close().await;
}

#[tokio::test]
async fn worker_commits_ordered_events_inbox_and_outbox_on_one_connection() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("orders.sqlite");
    let id = Uuid::new_v4();
    let first = WriteOrder {
        id,
        event_id: Uuid::new_v4(),
        expected: 0,
        amount: 10,
        attempt: Attempt::Commit,
    };
    let first_job = seed_legacy_job(&path, TENANT, &first).await;

    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    assert_eq!(
        store
            .inspect(TENANT, first_job)
            .await
            .unwrap()
            .unwrap()
            .status,
        "ready"
    );

    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(10)).unwrap();
    worker
        .handle(
            "write-order",
            Codecs::default(),
            |message: WriteOrder, scope| {
                Box::pin(async move {
                    let tenant = scope.tenant().unwrap().to_owned();
                    let now = Utc::now();
                    let body = OrderChanged(message.amount);
                    let mut metadata = Envelope::with_identity(message.event_id, now, &body)
                        .unwrap()
                        .metadata();
                    let mut limits = EnvelopeLimits::default();
                    for index in 0..limits.max_headers {
                        metadata
                            .headers
                            .insert(format!("header-{index}"), "value".into());
                    }
                    let event = Envelope::from_parts(
                        metadata,
                        serde_json::to_value(&body).unwrap(),
                        limits,
                    )
                    .unwrap();
                    // Stage before the append, so even a caught append error
                    // must roll back already-written outbox work.
                    scope
                        .stage(
                            "events-handler",
                            &tenant,
                            &event,
                            &[Delivery::new(DeliveryKind::Remote, "notify-orders", now)],
                        )
                        .await
                        .unwrap();
                    let expected = if message.expected == 0 {
                        ExpectedRevision::NoStream
                    } else {
                        ExpectedRevision::Exact(message.expected)
                    };
                    let stream = stream(&tenant, message.id);
                    let result = match message.attempt {
                        Attempt::RejectAfterAppend => {
                            scope.append_messages(&stream, expected, &[body]).await
                        }
                        Attempt::CatchOverLimit => {
                            let mut metadata = event.metadata();
                            metadata.id = Uuid::new_v4();
                            metadata.headers.insert("extra".into(), "value".into());
                            limits.max_headers += 1;
                            let over_limit = Envelope::from_parts(
                                metadata,
                                serde_json::to_value(&body).unwrap(),
                                limits,
                            )
                            .unwrap();
                            scope
                                .append_events(&stream, expected, &[event, over_limit])
                                .await
                        }
                        _ => scope.append_events(&stream, expected, &[event]).await,
                    };
                    match message.attempt {
                        Attempt::Commit => {
                            assert_eq!(result.unwrap(), message.expected + 1);
                            Ok(())
                        }
                        Attempt::CatchStaleRevision => {
                            assert!(matches!(
                                result,
                                Err(EventError::RevisionConflict {
                                    expected: ExpectedRevision::Exact(1),
                                    actual: 2,
                                })
                            ));
                            Ok(())
                        }
                        Attempt::CatchOverLimit => {
                            assert!(matches!(
                                result,
                                Err(EventError::Wire(WireError::Invalid("too many headers")))
                            ));
                            Ok(())
                        }
                        Attempt::RejectAfterAppend => {
                            assert_eq!(result.unwrap(), 3);
                            Err(FailureDisposition::Reject)
                        }
                    }
                })
            },
        )
        .unwrap();
    assert!(worker.run_once().await.unwrap());

    let second = WriteOrder {
        event_id: Uuid::new_v4(),
        expected: 1,
        amount: 20,
        ..first
    };
    let second_job = enqueue(&store, TENANT, &second).await;
    assert!(worker.run_once().await.unwrap());
    let stale = WriteOrder {
        event_id: Uuid::new_v4(),
        amount: 30,
        attempt: Attempt::CatchStaleRevision,
        ..second
    };
    let stale_job = enqueue(&store, TENANT, &stale).await;
    assert!(worker.run_once().await.unwrap());
    let rejected = WriteOrder {
        event_id: Uuid::new_v4(),
        expected: 2,
        amount: 40,
        attempt: Attempt::RejectAfterAppend,
        ..stale
    };
    let rejected_job = enqueue(&store, TENANT, &rejected).await;
    assert!(worker.run_once().await.unwrap());
    let over_limit = WriteOrder {
        event_id: Uuid::new_v4(),
        amount: 50,
        attempt: Attempt::CatchOverLimit,
        ..rejected
    };
    let over_limit_job = enqueue(&store, TENANT, &over_limit).await;
    assert!(worker.run_once().await.unwrap());

    // Same stream and event UUIDs are independent in another trusted tenant.
    let neighbor = WriteOrder {
        amount: 99,
        ..first
    };
    let neighbor_job = enqueue(&store, NEIGHBOR, &neighbor).await;
    assert!(worker.run_once().await.unwrap());
    assert!(!worker.run_once().await.unwrap());
    drop(worker);
    store.close().await;

    let reopened = Store::open(&path).await.unwrap();
    reopened.migrate().await.unwrap();
    for (tenant, job, status) in [
        (TENANT, first_job, "completed"),
        (TENANT, second_job, "completed"),
        (TENANT, stale_job, "dead"),
        (TENANT, rejected_job, "dead"),
        (TENANT, over_limit_job, "dead"),
        (NEIGHBOR, neighbor_job, "completed"),
    ] {
        let job = reopened.inspect(tenant, job).await.unwrap().unwrap();
        assert_eq!((job.status.as_str(), job.attempts), (status, 1));
    }

    let main = stream(TENANT, id);
    let page = reopened.load_events(&main, 0, 1).await.unwrap().unwrap();
    assert_eq!(page.revision, 2);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].revision, 1);
    assert_eq!(page.events[0].envelope.id(), first.event_id);
    assert_eq!(
        page.events[0].envelope.headers().len(),
        EnvelopeLimits::default().max_headers
    );
    assert_eq!(page.events[0].envelope.headers()["header-0"], "value");
    assert_eq!(
        page.events[0].envelope.decode::<OrderChanged>().unwrap(),
        OrderChanged(10)
    );
    let page = reopened.load_events(&main, 1, 8).await.unwrap().unwrap();
    assert_eq!(page.revision, 2);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].revision, 2);
    assert_eq!(page.events[0].envelope.id(), second.event_id);
    assert_eq!(page.events[0].envelope.version(), OrderChanged::VERSION);
    assert_eq!(
        page.events[0].envelope.decode::<OrderChanged>().unwrap(),
        OrderChanged(20)
    );
    let page = reopened
        .load_events(&stream(NEIGHBOR, id), 0, 8)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.revision, 1);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].envelope.id(), neighbor.event_id);
    assert_eq!(
        page.events[0].envelope.decode::<OrderChanged>().unwrap(),
        OrderChanged(99)
    );

    let outgoing = reopened
        .claim_for(
            DeliveryKind::Remote,
            "notify-orders",
            8,
            Duration::from_secs(60),
            Utc::now(),
        )
        .await
        .unwrap();
    let actual: Vec<_> = outgoing
        .iter()
        .map(|claim| {
            let event = claim.envelope().unwrap();
            (
                claim.tenant(),
                event.id(),
                event.decode::<OrderChanged>().unwrap(),
            )
        })
        .collect();
    // SQL UPDATE RETURNING need not return its rows in claim order.
    assert_eq!(actual.len(), 3);
    assert!(actual.contains(&(TENANT, first.event_id, OrderChanged(10))));
    assert!(actual.contains(&(TENANT, second.event_id, OrderChanged(20))));
    assert!(actual.contains(&(NEIGHBOR, neighbor.event_id, OrderChanged(99))));
    reopened.close().await;
    directory.close().unwrap();
}
