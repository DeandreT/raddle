//! Native SQLite workflows corresponding to Wolverine's UUID, int32 and int64 cases.
#![allow(clippy::unwrap_used)]

use std::{fmt::Display, str::FromStr, time::Duration};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{Delivery, DeliveryKind, FailureDisposition, SagaState, Scope, Store, Worker};
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const QUEUE: &str = "typed-orders";
const A: &str = "tenant-a";
const B: &str = "tenant-b";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Order<T> {
    id: T,
    name: String,
    changes: Vec<Step>,
}

impl<T: Serialize + DeserializeOwned + Send + Sync> SagaState for Order<T> {
    const NAME: &'static str = "typed.order";
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
enum Step {
    Body,
    Member,
    Initiated,
    FollowUp,
    Header,
}

// The application keeps the actual typed wire value and prepares a borrowed
// canonical key for SQLite's explicit selector. A default value opts into
// the existing saga-id header fallback; it is not a key on an update.
#[derive(Serialize)]
#[serde(transparent)]
struct Key<T> {
    value: T,
    #[serde(skip)]
    canonical: Option<String>,
}

impl<T: Default + Display + PartialEq> From<T> for Key<T> {
    fn from(value: T) -> Self {
        let canonical = (value != T::default()).then(|| value.to_string());
        Self { value, canonical }
    }
}

impl<'de, T: Default + Deserialize<'de> + Display + PartialEq> Deserialize<'de> for Key<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(Self::from)
    }
}

#[derive(Deserialize, Serialize)]
struct Start<T> {
    id: T,
    name: String,
}
impl<T: Serialize + DeserializeOwned + Send + Sync + 'static> WireMessage for Start<T> {
    const NAME: &'static str = "typed.start";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Import {
    external_id: String,
    name: String,
}
impl WireMessage for Import {
    const NAME: &'static str = "typed.import";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
#[serde(bound(deserialize = "Key<T>: Deserialize<'de>"))]
enum Update<T> {
    Body { saga_id: Key<T> },
    Member { external_key: Key<T> },
}
impl<T> WireMessage for Update<T>
where
    T: Serialize + DeserializeOwned + Default + Display + PartialEq + Send + Sync + 'static,
{
    const NAME: &'static str = "typed.update";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
enum Command {
    Initiate,
    FollowUp,
    HeaderUpdate,
    Finish,
}
impl WireMessage for Command {
    const NAME: &'static str = "typed.command";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct StartAndAdvance {
    id: i32,
    name: String,
}
impl WireMessage for StartAndAdvance {
    const NAME: &'static str = "typed.start-and-advance";
    const VERSION: u32 = 1;
}

fn worker<T>(store: &Store) -> Worker
where
    T: Serialize
        + DeserializeOwned
        + Default
        + Display
        + FromStr
        + PartialEq
        + Send
        + Sync
        + 'static,
{
    let mut worker = Worker::try_new(store.clone(), WAIT).unwrap();
    worker
        .handle_saga_start::<Start<T>, Order<T>, _, _>(
            QUEUE,
            Codecs::default(),
            |message| Ok(message.id.to_string()),
            |message, _, _| {
                Box::pin(async move {
                    Ok(Order {
                        id: message.id,
                        name: message.name,
                        changes: Vec::new(),
                    })
                })
            },
        )
        .unwrap();
    worker
        .handle_saga_start::<Import, Order<T>, _, _>(
            QUEUE,
            Codecs::default(),
            |message| {
                message
                    .external_id
                    .parse::<T>()
                    .map(|id| id.to_string())
                    .map_err(|_| FailureDisposition::Reject)
            },
            |message, canonical, _| {
                Box::pin(async move {
                    Ok(Order {
                        id: canonical.parse().map_err(|_| FailureDisposition::Reject)?,
                        name: message.name,
                        changes: Vec::new(),
                    })
                })
            },
        )
        .unwrap();
    worker
        .handle_existing_saga::<Update<T>, Order<T>, _, _>(
            QUEUE,
            Codecs::default(),
            |message| match message {
                Update::Body { saga_id } => saga_id.canonical.as_deref(),
                Update::Member { external_key } => external_key.canonical.as_deref(),
            },
            |message, saga, _| {
                Box::pin(async move {
                    saga.state_mut().changes.push(match message {
                        Update::Body { .. } => Step::Body,
                        Update::Member { .. } => Step::Member,
                    });
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
        .handle_existing_saga::<Command, Order<T>, _, _>(
            QUEUE,
            Codecs::default(),
            |_| None,
            |message, saga, scope| {
                Box::pin(async move {
                    match message {
                        Command::Initiate => {
                            saga.state_mut().changes.push(Step::Initiated);
                            emit(scope, &Command::FollowUp).await;
                        }
                        Command::FollowUp => {
                            saga.state_mut().changes.push(Step::FollowUp);
                        }
                        Command::HeaderUpdate => saga.state_mut().changes.push(Step::Header),
                        Command::Finish => saga.mark_completed(),
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
}

async fn emit(scope: &mut Scope<'_>, message: &Command) {
    let tenant = scope.tenant().unwrap().to_owned();
    scope
        .stage(
            "workflow",
            &tenant,
            &Envelope::encode(message).unwrap(),
            &[Delivery::new(DeliveryKind::Local, QUEUE, Utc::now())],
        )
        .await
        .unwrap();
}

async fn dispatch(
    store: &Store,
    worker: &Worker,
    tenant: &str,
    message: &impl WireMessage,
    saga_header: Option<&str>,
    expected: &str,
) {
    let mut envelope = Envelope::encode(message)
        .unwrap()
        .with_header("tenant".into(), if tenant == A { B } else { A }.into())
        .unwrap();
    if let Some(id) = saga_header {
        envelope = envelope.with_header("saga-id".into(), id.into()).unwrap();
    }
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let jobs = scope
        .stage(
            "fixture",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, QUEUE, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    assert!(worker.run_once().await.unwrap());
    let job = store.inspect(tenant, jobs[0]).await.unwrap().unwrap();
    assert_eq!(job.status, expected, "processing {}", envelope.contract());
}

async fn check<T>(store: &Store, tenant: &str, id: T, name: &str, changes: &[Step])
where
    T: Serialize + DeserializeOwned + Display + PartialEq + std::fmt::Debug + Send + Sync,
{
    let canonical = id.to_string();
    let saga = store
        .load_saga::<Order<T>>(tenant, &canonical)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((saga.tenant(), saga.id()), (tenant, canonical.as_str()));
    assert_eq!(saga.revision(), 1 + i64::try_from(changes.len()).unwrap());
    assert_eq!(saga.state().id, id);
    assert_eq!(saga.state().name, name);
    assert_eq!(saga.state().changes, changes);
}

async fn workflow<T>(id: T, alternate: &str, invalid: &str)
where
    T: Serialize
        + DeserializeOwned
        + Copy
        + Default
        + Display
        + FromStr
        + PartialEq
        + std::fmt::Debug
        + Send
        + Sync
        + 'static,
{
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("orders.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let dispatch_worker = worker::<T>(&store);
    let canonical = id.to_string();
    let header = Some(canonical.as_str());
    assert_ne!(alternate, canonical);
    dispatch(
        &store,
        &dispatch_worker,
        A,
        &Start {
            id,
            name: "new".into(),
        },
        Some("wrong"),
        "completed",
    )
    .await;
    for (external_id, expected) in [(invalid, "dead"), (alternate, "completed")] {
        dispatch(
            &store,
            &dispatch_worker,
            B,
            &Import {
                external_id: external_id.into(),
                name: "imported".into(),
            },
            None,
            expected,
        )
        .await;
    }

    for (value, saga_id, expected) in [
        (id, Some("wrong"), "completed"),
        (T::default(), None, "dead"),
        (T::default(), Some(invalid), "dead"),
        (T::default(), header, "completed"),
    ] {
        dispatch(
            &store,
            &dispatch_worker,
            A,
            &Update::<T>::Body {
                saga_id: value.into(),
            },
            saga_id,
            expected,
        )
        .await;
    }
    dispatch(
        &store,
        &dispatch_worker,
        A,
        &Update::Member {
            external_key: Key::from(id),
        },
        Some("wrong"),
        "completed",
    )
    .await;
    dispatch(
        &store,
        &dispatch_worker,
        A,
        &Command::HeaderUpdate,
        None,
        "dead",
    )
    .await;
    dispatch(
        &store,
        &dispatch_worker,
        A,
        &Command::HeaderUpdate,
        header,
        "completed",
    )
    .await;
    dispatch(
        &store,
        &dispatch_worker,
        A,
        &Command::Initiate,
        header,
        "completed",
    )
    .await;
    store.close().await;

    let store = Store::open(&path).await.unwrap();
    let dispatch_worker = worker::<T>(&store);
    let final_steps = [
        Step::Body,
        Step::Body,
        Step::Member,
        Step::Header,
        Step::Initiated,
        Step::FollowUp,
    ];
    check(&store, A, id, "new", &final_steps[..5]).await;
    check(&store, B, id, "imported", &[]).await;
    assert!(dispatch_worker.run_once().await.unwrap());
    assert!(!dispatch_worker.run_once().await.unwrap());
    check(&store, A, id, "new", &final_steps).await;
    dispatch(
        &store,
        &dispatch_worker,
        A,
        &Command::Finish,
        header,
        "completed",
    )
    .await;
    dispatch(
        &store,
        &dispatch_worker,
        A,
        &Command::HeaderUpdate,
        header,
        "dead",
    )
    .await;
    dispatch(
        &store,
        &dispatch_worker,
        B,
        &Command::HeaderUpdate,
        header,
        "completed",
    )
    .await;
    store.close().await;

    let store = Store::open(path).await.unwrap();
    assert!(
        store
            .load_saga::<Order<T>>(A, &canonical)
            .await
            .unwrap()
            .is_none()
    );
    check(&store, B, id, "imported", &[Step::Header]).await;
    store.close().await;
}

#[tokio::test]
async fn uuid_workflow() {
    let id = Uuid::from_u128(0x5dab1e);
    workflow(id, &id.simple().to_string(), "not-a-uuid").await;
}

#[tokio::test]
async fn int32_workflow() {
    workflow(i32::MIN, "-02147483648", "-2147483649").await;
}

#[tokio::test]
async fn int64_workflow() {
    workflow(i64::MAX, "+9223372036854775807", "9223372036854775808").await;
}

#[tokio::test]
async fn int32_start_can_emit_the_header_only_update() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("initial-cascade.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let mut dispatch_worker = worker::<i32>(&store);
    dispatch_worker
        .handle_saga_start::<StartAndAdvance, Order<i32>, _, _>(
            QUEUE,
            Codecs::default(),
            |message| Ok(message.id.to_string()),
            |message, _, scope| {
                Box::pin(async move {
                    emit(scope, &Command::HeaderUpdate).await;
                    Ok(Order {
                        id: message.id,
                        name: message.name,
                        changes: Vec::new(),
                    })
                })
            },
        )
        .unwrap();
    let id = i32::MAX;
    dispatch(
        &store,
        &dispatch_worker,
        A,
        &StartAndAdvance {
            id,
            name: "initial work".into(),
        },
        None,
        "completed",
    )
    .await;
    store.close().await;

    let store = Store::open(path).await.unwrap();
    check(&store, A, id, "initial work", &[]).await;
    let dispatch_worker = worker::<i32>(&store);
    assert!(dispatch_worker.run_once().await.unwrap());
    assert!(!dispatch_worker.run_once().await.unwrap());
    check(&store, A, id, "initial work", &[Step::Header]).await;
    store.close().await;
}
